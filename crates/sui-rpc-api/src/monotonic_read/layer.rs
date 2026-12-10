// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! The wait layer: admits or refuses each opted-in request before its handler runs, and stamps
//! each answer once the handler returns.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use http::HeaderMap;
use prometheus::Histogram;
use prometheus::HistogramVec;
use prometheus::IntCounterVec;
use prometheus::IntGauge;
use prometheus::Registry;
use prometheus::register_histogram_vec_with_registry;
use prometheus::register_histogram_with_registry;
use prometheus::register_int_counter_vec_with_registry;
use prometheus::register_int_gauge_with_registry;
use tower::Layer;
use tower::Service;

use super::AdmittedFloor;
use super::GroupHeight;
use super::GroupHeights;
use super::MethodEntry;
use super::MethodGroup;
use super::MonotonicReadWait;
use super::ResponseHeight;
use super::floor_not_reached;
use super::method_entry;
use super::min_checkpoint_from_headers;
use crate::RpcError;
use crate::reader::NotReadyCause;
use crate::reader::NotServedHereCause;
use crate::reader::indexes_disabled;
use crate::reader::not_ready;
use crate::reader::not_served_here;
use crate::response::insert_checkpoint_headers;

/// What the wait layer reads from the node's stores.
pub(crate) trait MonotonicReadStore: Send + Sync {
    /// The execution watermark (see
    /// [`sui_types::storage::RpcStateReader::get_execution_watermark`]), `None` when no
    /// checkpoint bounds this node's live state.
    fn execution_watermark(&self) -> Result<Option<u64>, String>;

    /// The epoch, timestamp and end-of-epoch flag of `checkpoint`, if this node holds its
    /// summary.
    fn checkpoint_summary(&self, checkpoint: u64) -> Option<StampSummary>;

    /// `group`'s height computed from the stores now, as the heights task would publish it.
    /// `None` for a group the stores do not give (Streams), or if the read fails.
    fn group_height_now(&self, group: MethodGroup) -> Option<GroupHeight>;
}

/// What the stamp headers need from a checkpoint's summary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct StampSummary {
    pub epoch: u64,
    pub timestamp_ms: u64,
    /// Whether the checkpoint is the last of its epoch.
    pub ends_epoch: bool,
}

/// Holds each opted-in request until the height of its method's group reaches the request's
/// floor, and refuses it when the group is not ready, the height is more than `max_lag` below
/// the floor, or the height does not reach the floor within the wait. Requests without the
/// header and methods outside the table, `ExecuteTransaction` included, pass straight through.
/// On a server without the rpc indexes (`has_rpc_indexes` false), methods that need them are
/// refused with `NOT_SERVED_HERE` (`no_rpc_indexes`). An opted-in request it admits reaches the
/// handler with its floor, the History height and its [`ResponseHeight`] in `AdmittedFloor`.
/// The response to a request it held carries how long in [`MonotonicReadWait`].
///
/// Once the handler returns, each answer to an admitted request (`OK`, `NOT_FOUND`, and
/// `RESOURCE_EXHAUSTED` from `NameService`) is stamped with its [`ResponseHeight`]'s checkpoint
/// in `x-sui-checkpoint-height`, and with that checkpoint's epoch and timestamps. The answer of a
/// method whose table entry reads live state (`MethodEntry::reads_live_state`) is marked as
/// reading it when the request is admitted. Subscriptions are not stamped: each frame carries its
/// own checkpoint. Refusals carry no height.
///
/// On a node that runs consensus, no checkpoint bounds live state, because the node executes
/// transactions before any checkpoint certifies them. An answer there that read live state is
/// replaced with `UNIMPLEMENTED` / `NOT_SERVED_HERE` (`uncertified_live_state`), unless the
/// request asks for `x-sui-finality-level: executed`, which accepts uncertified data and gets the
/// answer without a stamp. `SimulateTransaction` is outside finality levels and is answered
/// without a stamp at any level.
///
/// The wait does not look at the request's deadline: `GrpcTimeout` and the client enforce it, so a
/// client deadline that ends during the wait ends the request with `DEADLINE_EXCEEDED`.
/// `RpcConfig::validate` keeps the server's own timeout longer than the wait.
#[derive(Clone)]
pub struct MonotonicReadLayer {
    admission: Arc<Admission>,
}

struct Admission {
    heights: GroupHeights,
    store: Arc<dyn MonotonicReadStore>,
    has_rpc_indexes: bool,
    wait_timeout: Duration,
    max_lag: u64,
    metrics: Option<Arc<MonotonicReadMetrics>>,
}

impl MonotonicReadLayer {
    pub(crate) fn new(
        heights: GroupHeights,
        store: Arc<dyn MonotonicReadStore>,
        has_rpc_indexes: bool,
        wait_timeout: Duration,
        max_lag: u64,
        metrics: Option<Arc<MonotonicReadMetrics>>,
    ) -> Self {
        Self {
            admission: Arc::new(Admission {
                heights,
                store,
                has_rpc_indexes,
                wait_timeout,
                max_lag,
                metrics,
            }),
        }
    }
}

impl<S> Layer<S> for MonotonicReadLayer {
    type Service = MonotonicRead<S>;

    fn layer(&self, inner: S) -> Self::Service {
        MonotonicRead {
            inner,
            admission: self.admission.clone(),
        }
    }
}

/// See [`MonotonicReadLayer`].
#[derive(Clone)]
pub struct MonotonicRead<S> {
    inner: S,
    admission: Arc<Admission>,
}

impl<S, ReqBody, ResBody> Service<http::Request<ReqBody>> for MonotonicRead<S>
where
    S: Service<http::Request<ReqBody>, Response = http::Response<ResBody>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    ReqBody: Send + 'static,
    ResBody: Default,
{
    type Response = http::Response<ResBody>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: http::Request<ReqBody>) -> Self::Future {
        // Only the service `poll_ready` readied may be called, so move that one into the future
        // and leave a fresh clone behind to be readied for the next request. See
        // https://docs.rs/tower/latest/tower/trait.Service.html#be-careful-when-cloning-inner-services
        let not_ready_inner = self.inner.clone();
        let mut ready_inner = std::mem::replace(&mut self.inner, not_ready_inner);
        let admission = self.admission.clone();

        Box::pin(async move {
            let path = request.uri().path();
            let Some(entry) = method_entry(path) else {
                return ready_inner.call(request).await;
            };
            let mut waited = None;
            let mut response = match admission.admit(entry, request.headers(), &mut waited).await {
                Ok(None) => ready_inner.call(request).await?,
                Ok(Some(admitted)) => {
                    let name_service = path.starts_with(NAME_SERVICE_PREFIX);
                    let accepts_uncertified = entry.group == MethodGroup::Simulation
                        || crate::finality::asks_for_executed(request.headers());
                    let response_height = admitted.response.clone();
                    request.extensions_mut().insert(admitted);
                    let mut response = ready_inner.call(request).await?;
                    if entry.group != MethodGroup::Streams
                        && is_answer(response.status(), response.headers(), name_service)
                        && admission.stamp(entry.group, &response_height, response.headers_mut())
                            == Stamped::LiveStateUnbounded
                        && !accepts_uncertified
                    {
                        response = tonic::Status::from(
                            admission.refuse_uncertified_live_state(entry.group),
                        )
                        .into_http();
                    } else {
                        let outcome = match waited {
                            Some(_) => "served_after_wait",
                            None => "served_without_wait",
                        };
                        admission.count(entry.group, outcome, "");
                    }
                    response
                }
                Err(error) => tonic::Status::from(error).into_http(),
            };
            if let Some(waited) = waited {
                response.extensions_mut().insert(MonotonicReadWait(waited));
            }
            Ok(response)
        })
    }
}

/// The path prefix of `NameService` methods, whose `RESOURCE_EXHAUSTED` (an expired name) is an
/// answer.
const NAME_SERVICE_PREFIX: &str = "/sui.rpc.v2.NameService/";

/// What [`Admission::stamp`] wrote on an answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stamped {
    /// The answer carries a stamp, or no stamp because the execution watermark could not be
    /// read.
    Done,
    /// The answer read live state, and no checkpoint bounds this node's live state.
    LiveStateUnbounded,
}

/// Whether the response with HTTP `status` and `headers` is an answer, which is stamped, rather
/// than a refusal. Only a gRPC response, with HTTP status `200`, can be an answer: the router's
/// `404` and `405` and tonic's `415` are not. A gRPC response without `grpc-status` in its headers
/// is `OK` so far: its status follows its messages, in the trailers, and a stream's error there
/// does not change its stamp.
fn is_answer(status: http::StatusCode, headers: &HeaderMap, name_service: bool) -> bool {
    if status != http::StatusCode::OK {
        return false;
    }
    let Some(status) = headers.get("grpc-status") else {
        return true;
    };
    let code = status
        .to_str()
        .ok()
        .and_then(|code| code.parse::<i32>().ok())
        .map(tonic::Code::from_i32);
    match code {
        Some(tonic::Code::Ok | tonic::Code::NotFound) => true,
        Some(tonic::Code::ResourceExhausted) => name_service,
        _ => false,
    }
}

impl Admission {
    /// Admits the request for the method with `entry` and `headers`, or refuses it. Returns what
    /// it admitted the request at, `None` for a request without the header. Sets `waited` to how
    /// long it held the request, if it did. A refusal is counted here; a served request is
    /// counted once the layer knows its answer is not replaced by a refusal.
    async fn admit(
        &self,
        entry: MethodEntry,
        headers: &HeaderMap,
        waited: &mut Option<Duration>,
    ) -> Result<Option<AdmittedFloor>, RpcError> {
        let group = entry.group;
        let floor = match min_checkpoint_from_headers(headers) {
            Ok(None) => return Ok(None),
            Ok(Some(floor)) => floor,
            Err(error) => {
                self.count(group, "invalid_header", "");
                return Err(error);
            }
        };

        if entry.needs_rpc_indexes && !self.has_rpc_indexes {
            self.count(
                group,
                "not_served_here",
                NotServedHereCause::NoRpcIndexes.as_str(),
            );
            return Err(indexes_disabled());
        }

        let mut height = self.heights.get(group).clone();
        let current = match *height.borrow_and_update() {
            GroupHeight::Ready(current) => current,
            GroupHeight::NotReady(cause) => return Err(self.refuse_not_ready(group, cause)),
        };
        if current >= floor {
            return Ok(Some(self.admitted(entry, floor, current)));
        }
        if floor - current > self.max_lag && !self.stores_within_max_lag(group, floor, current) {
            return Err(self.refuse_floor(group, "behind_max_lag", floor, current));
        }

        // The wait ends when the group reaches the floor, stops being ready, or times out; the
        // height read after it decides the outcome either way.
        let start = tokio::time::Instant::now();
        let _ = tokio::time::timeout(
            self.wait_timeout,
            height.wait_for(|height| !matches!(height, GroupHeight::Ready(h) if *h < floor)),
        )
        .await;
        *waited = Some(start.elapsed());

        let after = *height.borrow();
        match after {
            GroupHeight::Ready(height) if height >= floor => {
                Ok(Some(self.admitted(entry, floor, height)))
            }
            GroupHeight::Ready(height) => Err(self.refuse_floor(group, "timed_out", floor, height)),
            GroupHeight::NotReady(cause) => Err(self.refuse_not_ready(group, cause)),
        }
    }

    /// Whether `group`'s height read from the stores now is within the maximum lag of `floor`,
    /// though its published height `published` is not. The heights task publishes each height
    /// after it reads the stores, so a published height can trail them for a moment; a request
    /// that only this delay puts out of reach waits for the next publish instead of being
    /// refused. A gap of more than twice the maximum lag is the replica being behind, and is not
    /// worth the reads.
    fn stores_within_max_lag(&self, group: MethodGroup, floor: u64, published: u64) -> bool {
        if floor - published > self.max_lag.saturating_mul(2) {
            return false;
        }
        let Some(GroupHeight::Ready(now)) = self.store.group_height_now(group) else {
            return false;
        };
        let within = floor.saturating_sub(now) <= self.max_lag;
        if within && let Some(metrics) = &self.metrics {
            metrics
                .stale_published_heights
                .with_label_values(&[group.as_str()])
                .inc();
        }
        within
    }

    /// A request to the method with `entry`, admitted at `floor` when its group's height was
    /// `height`, with the History height now. The answer of a method that always reads live state
    /// is marked as reading it.
    fn admitted(&self, entry: MethodEntry, floor: u64, height: u64) -> AdmittedFloor {
        let response = ResponseHeight::new(height);
        if entry.reads_live_state {
            response.read_live_state();
        }
        AdmittedFloor {
            floor,
            history: *self.heights.get(MethodGroup::History).borrow(),
            response,
        }
    }

    /// Stamps an answer to a request of `group` with `response_height`'s checkpoint and its
    /// epoch and timestamps: the checkpoint the answer was served at, or, for an answer that read
    /// live state, the execution watermark read now, after the answer. An answer that read live
    /// state on a node where no checkpoint bounds it, or whose watermark cannot be read, gets no
    /// stamp, which claims nothing.
    ///
    /// When the watermark is the last checkpoint X of epoch E, the change-epoch transaction in X
    /// may already have put live state in epoch E + 1, so the answer can report epoch E + 1 or
    /// its protocol version. A request that names that epoch or version is answered as of its
    /// stamp's epoch, which is E + 1 only from checkpoint X + 1 on, so the answer is stamped
    /// X + 1: a client that raises its floor from it waits for the node to start epoch E + 1. The
    /// node may not hold X + 1's summary yet, so the headers carry epoch E + 1 and X's timestamp.
    fn stamp(
        &self,
        group: MethodGroup,
        response_height: &ResponseHeight,
        headers: &mut HeaderMap,
    ) -> Stamped {
        if let Some(checkpoint) = response_height.checkpoint() {
            let summary = self.store.checkpoint_summary(checkpoint);
            insert_checkpoint_headers(
                headers,
                checkpoint,
                summary.map(|summary| (summary.epoch, summary.timestamp_ms)),
            );
            return Stamped::Done;
        }

        let watermark = match self.store.execution_watermark() {
            Ok(Some(watermark)) => watermark.max(response_height.served()),
            Ok(None) => return Stamped::LiveStateUnbounded,
            Err(e) => {
                tracing::warn!("failed to read the execution watermark to stamp an answer: {e}");
                return Stamped::Done;
            }
        };
        let (checkpoint, epoch_and_timestamp_ms) = match self.store.checkpoint_summary(watermark) {
            Some(summary) if summary.ends_epoch => (
                watermark + 1,
                Some((summary.epoch + 1, summary.timestamp_ms)),
            ),
            summary => (
                watermark,
                summary.map(|summary| (summary.epoch, summary.timestamp_ms)),
            ),
        };
        if let Some(metrics) = &self.metrics
            && let GroupHeight::Ready(history) = *self.heights.get(MethodGroup::History).borrow()
        {
            metrics
                .execution_watermark_lead_checkpoints
                .with_label_values(&[group.as_str()])
                .observe(checkpoint.saturating_sub(history) as f64);
        }
        insert_checkpoint_headers(headers, checkpoint, epoch_and_timestamp_ms);
        Stamped::Done
    }

    fn refuse_uncertified_live_state(&self, group: MethodGroup) -> RpcError {
        let cause = NotServedHereCause::UncertifiedLiveState;
        self.count(group, "not_served_here", cause.as_str());
        not_served_here(
            cause,
            format!(
                "this node runs consensus, so its live state includes data the network has not \
                 certified yet; send `{}: executed`, or use a node whose live state is certified",
                crate::finality::X_SUI_FINALITY_LEVEL,
            ),
        )
    }

    fn refuse_not_ready(&self, group: MethodGroup, cause: NotReadyCause) -> RpcError {
        self.count(group, "not_ready", cause.as_str());
        not_ready(
            cause,
            format!(
                "this replica cannot serve {} requests that carry {} yet ({}); retry, \
                 preferably on another replica",
                group.as_str(),
                super::X_SUI_MIN_CHECKPOINT,
                cause.as_str(),
            ),
        )
    }

    fn refuse_floor(&self, group: MethodGroup, outcome: &str, floor: u64, height: u64) -> RpcError {
        self.count(group, outcome, "");
        if let Some(metrics) = &self.metrics {
            metrics
                .refusal_gap_checkpoints
                .with_label_values(&[group.as_str()])
                .observe((floor - height).min(MAX_RECORDED_REFUSAL_GAP) as f64);
        }
        floor_not_reached(floor, Some(height))
    }

    fn count(&self, group: MethodGroup, outcome: &str, cause: &str) {
        if let Some(metrics) = &self.metrics {
            metrics
                .outcomes
                .with_label_values(&[group.as_str(), outcome, cause])
                .inc();
        }
    }
}

/// How many buckets the refusal-gap histogram has: powers of two from 1 to 2^15.
const REFUSAL_GAP_BUCKETS: usize = 16;

/// The largest gap the refusal-gap histogram records. The client chooses the floor, so a gap can
/// be as large as `u64::MAX`, and one such observation would dwarf the histogram's sum for the
/// life of the process. A larger gap is recorded as this value, which lands in the `+Inf` bucket
/// as the real gap would.
const MAX_RECORDED_REFUSAL_GAP: u64 = 1 << REFUSAL_GAP_BUCKETS;

/// Metrics of the wait layer and the heights it waits on, labeled by method group. How long
/// requests waited, per route, is in [`crate::RpcMetrics`].
pub struct MonotonicReadMetrics {
    outcomes: IntCounterVec,
    refusal_gap_checkpoints: HistogramVec,
    stale_published_heights: IntCounterVec,
    execution_watermark_lead_checkpoints: HistogramVec,
    execution_watermark_history_gap_checkpoints: Histogram,
    heights_refreshed_timestamp_ms: IntGauge,
}

impl MonotonicReadMetrics {
    pub fn new(registry: &Registry) -> Self {
        Self {
            outcomes: register_int_counter_vec_with_registry!(
                "rpc_monotonic_read_outcomes",
                "Requests carrying x-sui-min-checkpoint by method group and outcome: \
                 served_without_wait, served_after_wait, timed_out, behind_max_lag (refused at \
                 once, too far below the floor to wait), not_ready and not_served_here (with \
                 their cause), and invalid_header. A request whose deadline ends it while it is \
                 held is not counted.",
                &["group", "outcome", "cause"],
                registry,
            )
            .unwrap(),
            refusal_gap_checkpoints: register_histogram_vec_with_registry!(
                "rpc_monotonic_read_refusal_gap_checkpoints",
                format!(
                    "At each refusal for a floor not reached, how many checkpoints the method \
                     group's height was below the floor. Gaps above {MAX_RECORDED_REFUSAL_GAP} \
                     are recorded as {MAX_RECORDED_REFUSAL_GAP}."
                ),
                &["group"],
                prometheus::exponential_buckets(1.0, 2.0, REFUSAL_GAP_BUCKETS).unwrap(),
                registry,
            )
            .unwrap(),
            stale_published_heights: register_int_counter_vec_with_registry!(
                "rpc_monotonic_read_stale_published_heights",
                "Requests whose method group's published height was more than the maximum lag \
                 below their floor while the height read from the stores was within it. They \
                 wait instead of being refused, and are counted again by their outcome.",
                &["group"],
                registry,
            )
            .unwrap(),
            execution_watermark_lead_checkpoints: register_histogram_vec_with_registry!(
                "rpc_monotonic_read_execution_watermark_lead_checkpoints",
                "For each answer stamped with the execution watermark, how many checkpoints the \
                 stamp was above the published History height. A client that raises its floor to \
                 the stamp waits that long on its next History read on the same replica, or is \
                 refused when it exceeds the maximum lag.",
                &["group"],
                LEAD_BUCKETS.to_vec(),
                registry,
            )
            .unwrap(),
            execution_watermark_history_gap_checkpoints: register_histogram_with_registry!(
                "rpc_monotonic_read_execution_watermark_history_gap_checkpoints",
                "At each refresh of the published heights, how many checkpoints the execution \
                 watermark was above the History height, whether or not any answer was stamped \
                 with it. Answers that read live state are stamped with the watermark, so this is \
                 how far a floor they raise can run ahead of what History reads can be answered \
                 at.",
                LEAD_BUCKETS.to_vec(),
                registry,
            )
            .unwrap(),
            heights_refreshed_timestamp_ms: register_int_gauge_with_registry!(
                "rpc_monotonic_read_heights_refreshed_timestamp_ms",
                "Unix time, in milliseconds, of the last successful refresh of the heights \
                 opted-in requests wait on. A refresh follows every executed or indexed \
                 checkpoint, so while the chain advances its age is how stale those heights are.",
                registry,
            )
            .unwrap(),
        }
    }

    pub(crate) fn observe_refresh(&self) {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since_epoch| since_epoch.as_millis() as i64);
        self.heights_refreshed_timestamp_ms.set(now_ms);
    }

    pub(crate) fn observe_execution_watermark_history_gap(&self, gap: u64) {
        self.execution_watermark_history_gap_checkpoints
            .observe(gap as f64);
    }
}

/// Buckets, in checkpoints, of the histograms of how far the execution watermark leads the
/// History height.
const LEAD_BUCKETS: &[f64] = &[
    0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 8.0, 10.0, 15.0, 20.0, 50.0, 100.0, 1000.0,
];

/// A store whose execution watermark and group heights a test sets. Checkpoint N is in epoch
/// N / 10, at N * 1000 ms; it ends its epoch if it is `epoch_ends_at`, and the store holds its
/// summary unless it is above `summaries_through`. While `execution_watermark` is `None`, no
/// checkpoint bounds live state.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct TestStore {
    pub execution_watermark: std::sync::Mutex<Option<u64>>,
    pub group_height_now: std::sync::Mutex<Option<GroupHeight>>,
    pub epoch_ends_at: std::sync::Mutex<Option<u64>>,
    pub summaries_through: std::sync::Mutex<Option<u64>>,
}

#[cfg(test)]
impl MonotonicReadStore for TestStore {
    fn execution_watermark(&self) -> Result<Option<u64>, String> {
        Ok(*self.execution_watermark.lock().unwrap())
    }

    fn checkpoint_summary(&self, checkpoint: u64) -> Option<StampSummary> {
        if self
            .summaries_through
            .lock()
            .unwrap()
            .is_some_and(|through| checkpoint > through)
        {
            return None;
        }
        Some(StampSummary {
            epoch: checkpoint / 10,
            timestamp_ms: checkpoint * 1000,
            ends_epoch: *self.epoch_ends_at.lock().unwrap() == Some(checkpoint),
        })
    }

    fn group_height_now(&self, _group: MethodGroup) -> Option<GroupHeight> {
        *self.group_height_now.lock().unwrap()
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use prometheus::core::Metric as _;
    use sui_rpc::headers::X_SUI_CHECKPOINT_HEIGHT;
    use sui_rpc::headers::X_SUI_EPOCH;
    use sui_rpc::headers::X_SUI_TIMESTAMP_MS;
    use tower::ServiceExt;
    use tower::service_fn;

    use super::super::X_SUI_MIN_CHECKPOINT;
    use super::super::assert_floor_not_reached;
    use super::*;
    use crate::proto::google::rpc::Status;
    use crate::reader::assert_status_not_served_here;
    use crate::reader::assert_status_refusal;
    use tokio::sync::watch;

    const GET_CHECKPOINT: &str = "/sui.rpc.v2.LedgerService/GetCheckpoint";
    const LIST_TRANSACTIONS: &str = "/sui.rpc.v2.LedgerService/ListTransactions";
    const LOOKUP_NAME: &str = "/sui.rpc.v2.NameService/LookupName";
    const VERIFY_SIGNATURE: &str = "/sui.rpc.v2.SignatureVerificationService/VerifySignature";
    const SUBSCRIBE: &str = "/sui.rpc.v2.SubscriptionService/SubscribeCheckpoints";
    const EXECUTE: &str = "/sui.rpc.v2.TransactionExecutionService/ExecuteTransaction";
    const SIMULATE: &str = "/sui.rpc.v2.TransactionExecutionService/SimulateTransaction";
    const WAIT: Duration = Duration::from_millis(100);

    /// The publisher of the heights a test's wait layer reads, with every group at `height`, or
    /// not yet published.
    fn heights(height: Option<u64>) -> watch::Sender<GroupHeight> {
        watch::Sender::new(height.map_or(
            GroupHeight::NotReady(NotReadyCause::Starting),
            GroupHeight::Ready,
        ))
    }

    /// What the service behind a test's wait layer does with each request it gets.
    type Handler = fn(&AdmittedFloor) -> tonic::Code;

    /// Calls `path` with `headers` through a wait layer over a service that answers with the code
    /// `handler` returns for an admitted request (`OK` for any other), after letting it report
    /// what the answer read.
    async fn respond_with(
        heights: impl Into<GroupHeights>,
        store: Arc<TestStore>,
        has_rpc_indexes: bool,
        path: &str,
        headers: &[(&str, &str)],
        handler: impl Fn(&AdmittedFloor) -> tonic::Code + Clone + Send + 'static,
    ) -> http::Response<()> {
        let layer = MonotonicReadLayer::new(heights.into(), store, has_rpc_indexes, WAIT, 1, None);
        // The service echoes what the layer admitted the request at.
        let service = layer.layer(service_fn(move |request: http::Request<()>| {
            let handler = handler.clone();
            async move {
                let admitted = request.extensions().get::<AdmittedFloor>().cloned();
                let code = admitted.as_ref().map_or(tonic::Code::Ok, handler);
                let mut response = if code == tonic::Code::Ok {
                    http::Response::new(())
                } else {
                    let response = tonic::Status::new(code, "").into_http::<()>();
                    let (parts, _) = response.into_parts();
                    http::Response::from_parts(parts, ())
                };
                if let Some(admitted) = admitted {
                    response.extensions_mut().insert(admitted);
                }
                Ok::<_, Infallible>(response)
            }
        }));
        let mut request = http::Request::builder().uri(path);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        service.oneshot(request.body(()).unwrap()).await.unwrap()
    }

    /// [`respond_with`] over a service that answers `OK` and reads nothing.
    async fn respond(
        heights: impl Into<GroupHeights>,
        has_rpc_indexes: bool,
        path: &str,
        headers: &[(&str, &str)],
    ) -> http::Response<()> {
        respond_with(
            heights,
            Default::default(),
            has_rpc_indexes,
            path,
            headers,
            |_| tonic::Code::Ok,
        )
        .await
    }

    /// Calls `path` with `headers` as [`respond`] does, and returns the refusal's
    /// `google.rpc.Status`, if any.
    async fn call(
        heights: impl Into<GroupHeights>,
        has_rpc_indexes: bool,
        path: &str,
        headers: &[(&str, &str)],
    ) -> Result<(), Status> {
        use prost::Message;

        let response = respond(heights, has_rpc_indexes, path, headers).await;
        match tonic::Status::from_header_map(response.headers()) {
            Some(status) => Err(Status::decode(status.details()).unwrap()),
            None => Ok(()),
        }
    }

    /// The `x-sui-checkpoint-height` of `response`.
    fn stamp(response: &http::Response<()>) -> Option<u64> {
        response
            .headers()
            .get(X_SUI_CHECKPOINT_HEIGHT)
            .map(|value| value.to_str().unwrap().parse().unwrap())
    }

    /// What the wait layer admitted `response`'s request at: its floor, the History height and
    /// the height its answer started from.
    fn admitted(response: &http::Response<()>) -> Option<(u64, GroupHeight, u64)> {
        response
            .extensions()
            .get::<AdmittedFloor>()
            .map(|admitted| {
                (
                    admitted.floor,
                    admitted.history,
                    admitted.response.admitted(),
                )
            })
    }

    #[tokio::test(start_paused = true)]
    async fn response_records_how_long_the_request_was_held() {
        let heights = &heights(Some(4));
        let held = |floor: &'static str| async move {
            respond(
                heights,
                true,
                GET_CHECKPOINT,
                &[(X_SUI_MIN_CHECKPOINT, floor)],
            )
            .await
        };
        let waited = |response: http::Response<()>| {
            response.extensions().get::<MonotonicReadWait>().copied()
        };

        // Served without waiting, and refused at once for being more than `max_lag` behind.
        for floor in ["4", "7"] {
            assert_eq!(waited(held(floor).await), None, "floor {floor}");
        }
        // Refused once the wait ran out.
        assert_eq!(waited(held("5").await), Some(MonotonicReadWait(WAIT)));
        // Served once the height reached the floor, woken by the publish before the wait ran out.
        let mut response = Box::pin(held("5"));
        tokio::time::timeout(Duration::from_millis(50), &mut response)
            .await
            .expect_err("held while the height is below the floor");
        heights.send_replace(GroupHeight::Ready(5));
        let response = response.await;
        assert!(tonic::Status::from_header_map(response.headers()).is_none());
        assert_eq!(admitted(&response), Some((5, GroupHeight::Ready(5), 5)));
        assert_eq!(
            waited(response),
            Some(MonotonicReadWait(Duration::from_millis(50)))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn floor_not_reached_in_time_is_refused_as_retryable() {
        let heights = heights(Some(4));
        let start = tokio::time::Instant::now();
        let status = call(
            &heights,
            true,
            GET_CHECKPOINT,
            &[(X_SUI_MIN_CHECKPOINT, "5")],
        )
        .await
        .unwrap_err();
        assert_floor_not_reached(&status, 5, 5);
        assert_eq!(start.elapsed(), WAIT);
    }

    #[tokio::test(start_paused = true)]
    async fn height_more_than_max_lag_below_the_floor_is_refused_at_once() {
        let heights = heights(Some(4));
        let start = tokio::time::Instant::now();
        let status = call(
            &heights,
            true,
            GET_CHECKPOINT,
            &[(X_SUI_MIN_CHECKPOINT, "6")],
        )
        .await
        .unwrap_err();
        assert_floor_not_reached(&status, 6, 5);
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    /// A published height can trail the stores until the heights task's next publish. A request
    /// that only this delay puts more than the maximum lag below its floor waits for the publish.
    #[tokio::test(start_paused = true)]
    async fn published_height_behind_the_stores_waits_instead_of_refusing() {
        let heights = &heights(Some(4));
        let store = Arc::new(TestStore::default());
        let request = |store: &Arc<TestStore>| {
            respond_with(
                heights,
                store.clone(),
                true,
                GET_CHECKPOINT,
                &[(X_SUI_MIN_CHECKPOINT, "6")],
                |_| tonic::Code::Ok,
            )
        };

        // The stores are behind too: refused at once.
        *store.group_height_now.lock().unwrap() = Some(GroupHeight::Ready(4));
        let start = tokio::time::Instant::now();
        let response = request(&store).await;
        assert!(tonic::Status::from_header_map(response.headers()).is_some());
        assert_eq!(start.elapsed(), Duration::ZERO);

        // The stores are within the maximum lag: held, and served once the height is published.
        *store.group_height_now.lock().unwrap() = Some(GroupHeight::Ready(5));
        let mut response = Box::pin(request(&store));
        tokio::time::timeout(Duration::from_millis(50), &mut response)
            .await
            .expect_err("held until the height is published");
        heights.send_replace(GroupHeight::Ready(6));
        let response = response.await;
        assert!(tonic::Status::from_header_map(response.headers()).is_none());
        assert_eq!(stamp(&response), Some(6));
    }

    #[tokio::test(start_paused = true)]
    async fn floor_at_or_below_the_height_is_served_without_waiting() {
        let heights = heights(Some(4));
        for floor in [0, 4] {
            let response = respond(
                &heights,
                true,
                GET_CHECKPOINT,
                &[(X_SUI_MIN_CHECKPOINT, &floor.to_string())],
            )
            .await;
            assert!(tonic::Status::from_header_map(response.headers()).is_none());
            assert_eq!(admitted(&response), Some((floor, GroupHeight::Ready(4), 4)));
        }
        // The handler gets the History height, not the height the request was admitted at.
        for history in [
            GroupHeight::Ready(2),
            GroupHeight::NotReady(NotReadyCause::RestoreBackfill),
        ] {
            let publisher = watch::Sender::new(history);
            let history_behind = GroupHeights {
                history: publisher.subscribe(),
                ..GroupHeights::from(&heights)
            };
            let response = respond(
                history_behind,
                true,
                GET_CHECKPOINT,
                &[(X_SUI_MIN_CHECKPOINT, "4")],
            )
            .await;
            assert_eq!(admitted(&response), Some((4, history, 4)));
        }
        // A request without a floor reaches the service with none.
        let response = respond(&heights, true, GET_CHECKPOINT, &[]).await;
        assert_eq!(admitted(&response), None);
    }

    /// Each answer is stamped with the height the request was admitted at, raised to a checkpoint
    /// the answer served, or with the execution watermark when it read live state. Refusals and
    /// subscriptions carry no stamp, nor does a request without the header.
    #[tokio::test(start_paused = true)]
    async fn answers_are_stamped_and_refusals_are_not() {
        let heights = &heights(Some(4));
        let store = Arc::new(TestStore::default());
        *store.execution_watermark.lock().unwrap() = Some(9);
        let respond = |path: &'static str, handler: Handler| {
            respond_with(
                heights,
                store.clone(),
                true,
                path,
                &[(X_SUI_MIN_CHECKPOINT, "3")],
                handler,
            )
        };

        let response = respond(GET_CHECKPOINT, |_| tonic::Code::Ok).await;
        assert_eq!(stamp(&response), Some(4));
        assert_eq!(response.headers().get(X_SUI_EPOCH).unwrap(), "0");
        assert_eq!(response.headers().get(X_SUI_TIMESTAMP_MS).unwrap(), "4000");

        // `NOT_FOUND` is an answer.
        let response = respond(GET_CHECKPOINT, |_| tonic::Code::NotFound).await;
        assert_eq!(stamp(&response), Some(4));

        // A checkpoint the answer served raises the stamp; live state stamps the watermark.
        let response = respond(GET_CHECKPOINT, |admitted| {
            admitted.response.served_at(6);
            tonic::Code::Ok
        })
        .await;
        assert_eq!(stamp(&response), Some(6));
        let response = respond(GET_CHECKPOINT, |admitted| {
            admitted.response.read_live_state();
            tonic::Code::NotFound
        })
        .await;
        assert_eq!(stamp(&response), Some(9));
        assert_eq!(response.headers().get(X_SUI_EPOCH).unwrap(), "0");
        assert_eq!(response.headers().get(X_SUI_TIMESTAMP_MS).unwrap(), "9000");

        // Live state that no checkpoint bounds is refused, unless the request accepts executed
        // data, which is answered without a stamp.
        *store.execution_watermark.lock().unwrap() = None;
        let live_read = |admitted: &AdmittedFloor| {
            admitted.response.read_live_state();
            tonic::Code::Ok
        };
        let response = respond(GET_CHECKPOINT, live_read).await;
        let status = tonic::Status::from_header_map(response.headers()).expect("refused");
        assert_status_not_served_here(
            &<Status as prost::Message>::decode(status.details()).unwrap(),
            NotServedHereCause::UncertifiedLiveState,
        );
        assert_eq!(stamp(&response), None);
        let response = respond_with(
            heights,
            store.clone(),
            true,
            GET_CHECKPOINT,
            &[
                (X_SUI_MIN_CHECKPOINT, "3"),
                (crate::finality::X_SUI_FINALITY_LEVEL, "executed"),
            ],
            live_read,
        )
        .await;
        assert!(tonic::Status::from_header_map(response.headers()).is_none());
        assert_eq!(stamp(&response), None);
        let response = respond(SIMULATE, live_read).await;
        assert!(tonic::Status::from_header_map(response.headers()).is_none());
        assert_eq!(stamp(&response), None);
        // A read pinned to a checkpoint is stamped as on any node.
        let response = respond(GET_CHECKPOINT, |_| tonic::Code::Ok).await;
        assert_eq!(stamp(&response), Some(4));
        *store.execution_watermark.lock().unwrap() = Some(9);

        // An expired name is an answer only from `NameService`, which reads live state.
        let response = respond(LOOKUP_NAME, |_| tonic::Code::ResourceExhausted).await;
        assert_eq!(stamp(&response), Some(9));
        let response = respond(GET_CHECKPOINT, |_| tonic::Code::ResourceExhausted).await;
        assert_eq!(stamp(&response), None);

        // Refusals from the handler.
        for code in [
            tonic::Code::Unavailable,
            tonic::Code::OutOfRange,
            tonic::Code::InvalidArgument,
            tonic::Code::Internal,
        ] {
            let response = respond_with(
                heights,
                store.clone(),
                true,
                GET_CHECKPOINT,
                &[(X_SUI_MIN_CHECKPOINT, "3")],
                move |_| code,
            )
            .await;
            assert_eq!(stamp(&response), None, "{code:?}");
        }

        // The layer's own refusal, a subscription, and a request without the header.
        let response = respond_with(
            heights,
            store.clone(),
            true,
            GET_CHECKPOINT,
            &[(X_SUI_MIN_CHECKPOINT, "100")],
            |_| tonic::Code::Ok,
        )
        .await;
        assert!(tonic::Status::from_header_map(response.headers()).is_some());
        assert_eq!(stamp(&response), None);
        assert_eq!(stamp(&respond(SUBSCRIBE, |_| tonic::Code::Ok).await), None);
        let response = respond_with(heights, store.clone(), true, GET_CHECKPOINT, &[], |_| {
            tonic::Code::Ok
        })
        .await;
        assert_eq!(stamp(&response), None);
    }

    /// The layer marks the answer of a method whose table entry reads live state before the
    /// handler runs, so the handler reports nothing and its answers, `NOT_FOUND` included, are
    /// stamped with the execution watermark. While no checkpoint bounds live state, answers are
    /// refused.
    #[tokio::test(start_paused = true)]
    async fn answers_of_live_methods_are_stamped_with_the_execution_watermark() {
        let heights = &heights(Some(4));
        let store = Arc::new(TestStore::default());
        *store.execution_watermark.lock().unwrap() = Some(9);
        let respond = |floor: &'static str, handler: Handler| {
            let store = store.clone();
            async move {
                respond_with(
                    heights,
                    store,
                    true,
                    VERIFY_SIGNATURE,
                    &[(X_SUI_MIN_CHECKPOINT, floor)],
                    handler,
                )
                .await
            }
        };

        let response = respond("3", |admitted| {
            assert_eq!(admitted.response.checkpoint(), None);
            tonic::Code::Ok
        })
        .await;
        assert_eq!(stamp(&response), Some(9));
        assert_eq!(response.headers().get(X_SUI_TIMESTAMP_MS).unwrap(), "9000");
        let response = respond("3", |_| tonic::Code::NotFound).await;
        assert_eq!(stamp(&response), Some(9));

        *store.execution_watermark.lock().unwrap() = None;
        let response = respond("3", |_| tonic::Code::Ok).await;
        assert!(tonic::Status::from_header_map(response.headers()).is_some());
        assert_eq!(stamp(&response), None);
    }

    /// The execution watermark that stamps an answer that read live state is read after the
    /// handler returns, so it covers every live read the handler made.
    #[tokio::test(start_paused = true)]
    async fn live_answers_are_stamped_with_the_watermark_read_after_the_handler() {
        let store = Arc::new(TestStore::default());
        *store.execution_watermark.lock().unwrap() = Some(9);
        let handler = {
            let store = store.clone();
            move |admitted: &AdmittedFloor| {
                admitted.response.read_live_state();
                *store.execution_watermark.lock().unwrap() = Some(12);
                tonic::Code::Ok
            }
        };
        let response = respond_with(
            &heights(Some(4)),
            store,
            true,
            GET_CHECKPOINT,
            &[(X_SUI_MIN_CHECKPOINT, "3")],
            handler,
        )
        .await;
        assert_eq!(stamp(&response), Some(12));
    }

    /// On a node where no checkpoint bounds live state, an answer that read live state and is
    /// replaced by the `uncertified_live_state` refusal is counted as that refusal only.
    #[tokio::test(start_paused = true)]
    async fn refused_live_answer_is_counted_only_as_a_refusal() {
        let metrics = Arc::new(MonotonicReadMetrics::new(&Registry::new()));
        let heights = heights(Some(4));
        let layer = MonotonicReadLayer::new(
            (&heights).into(),
            Arc::new(TestStore::default()),
            true,
            WAIT,
            1,
            Some(metrics.clone()),
        );
        let service = layer.layer(service_fn(|_: http::Request<()>| async {
            Ok::<_, Infallible>(http::Response::new(()))
        }));
        for path in [VERIFY_SIGNATURE, GET_CHECKPOINT] {
            let request = http::Request::builder()
                .uri(path)
                .header(X_SUI_MIN_CHECKPOINT, "3")
                .body(())
                .unwrap();
            service.clone().oneshot(request).await.unwrap();
        }
        let count = |group: MethodGroup, outcome: &str, cause: &str| {
            metrics
                .outcomes
                .with_label_values(&[group.as_str(), outcome, cause])
                .get()
        };
        let uncertified = NotServedHereCause::UncertifiedLiveState.as_str();
        assert_eq!(
            count(MethodGroup::NonLedger, "not_served_here", uncertified),
            1
        );
        assert_eq!(count(MethodGroup::NonLedger, "served_without_wait", ""), 0);
        assert_eq!(count(MethodGroup::Tip, "served_without_wait", ""), 1);
    }

    /// While the watermark is the last checkpoint of epoch 0 (9) and the node holds no summary
    /// above it, an answer that read live state is stamped with epoch 1's first checkpoint (10),
    /// with epoch 1 and checkpoint 9's timestamp; an answer served at 9 keeps 9. A request whose
    /// floor was raised to 10 waits for the node to reach 10 instead of being answered at 9.
    #[tokio::test(start_paused = true)]
    async fn live_answers_at_an_epochs_last_checkpoint_are_stamped_with_the_next_epochs_first() {
        let heights = &heights(Some(9));
        let store = Arc::new(TestStore::default());
        *store.execution_watermark.lock().unwrap() = Some(9);
        *store.epoch_ends_at.lock().unwrap() = Some(9);
        *store.summaries_through.lock().unwrap() = Some(9);
        let request = |floor: &'static str, handler: Handler| {
            let store = store.clone();
            async move {
                respond_with(
                    heights,
                    store,
                    true,
                    GET_CHECKPOINT,
                    &[(X_SUI_MIN_CHECKPOINT, floor)],
                    handler,
                )
                .await
            }
        };

        let response = request("3", |admitted| {
            admitted.response.read_live_state();
            tonic::Code::Ok
        })
        .await;
        assert_eq!(stamp(&response), Some(10));
        let headers = response.headers();
        assert_eq!(headers.get(X_SUI_EPOCH).unwrap(), "1");
        assert_eq!(headers.get(X_SUI_TIMESTAMP_MS).unwrap(), "9000");
        assert!(headers.get(sui_rpc::headers::X_SUI_TIMESTAMP).is_some());

        let response = request("3", |_| tonic::Code::Ok).await;
        assert_eq!(stamp(&response), Some(9));
        assert_eq!(response.headers().get(X_SUI_EPOCH).unwrap(), "0");

        let mut response = Box::pin(request("10", |_| tonic::Code::Ok));
        tokio::time::timeout(Duration::from_millis(50), &mut response)
            .await
            .expect_err("held until the node reaches the next epoch's first checkpoint");
        *store.summaries_through.lock().unwrap() = Some(10);
        heights.send_replace(GroupHeight::Ready(10));
        let response = response.await;
        assert!(tonic::Status::from_header_map(response.headers()).is_none());
        assert_eq!(stamp(&response), Some(10));
        assert_eq!(response.headers().get(X_SUI_EPOCH).unwrap(), "1");
    }

    /// A response whose HTTP status is not `200` is not a gRPC answer, even without
    /// `grpc-status`: the router's `404` and `405`, tonic's `415`, and a proxy's `429` or `503`.
    #[tokio::test(start_paused = true)]
    async fn responses_that_are_not_http_ok_are_not_stamped() {
        let heights = heights(Some(4));
        for status in [200, 404, 405, 415, 429, 503] {
            let layer = MonotonicReadLayer::new(
                (&heights).into(),
                Arc::new(TestStore::default()),
                true,
                WAIT,
                1,
                None,
            );
            let service = layer.layer(service_fn(move |_: http::Request<()>| async move {
                Ok::<_, Infallible>(http::Response::builder().status(status).body(()).unwrap())
            }));
            let request = http::Request::builder()
                .uri(GET_CHECKPOINT)
                .header(X_SUI_MIN_CHECKPOINT, "3")
                .body(())
                .unwrap();
            let response = service.oneshot(request).await.unwrap();
            let expected = (status == 200).then_some(4);
            assert_eq!(stamp(&response), expected, "{status}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn group_that_is_not_ready_refuses_at_once() {
        // Nothing published yet.
        let heights = heights(None);
        let status = call(
            &heights,
            true,
            GET_CHECKPOINT,
            &[(X_SUI_MIN_CHECKPOINT, "0")],
        )
        .await
        .unwrap_err();
        assert_status_refusal(
            &status,
            tonic::Code::Unavailable,
            crate::ErrorReason::NotReady,
            "starting",
        );

        heights.send_replace(GroupHeight::Ready(10));
        let restoring = watch::Sender::new(GroupHeight::NotReady(NotReadyCause::RestoreBackfill));
        let history_restoring = GroupHeights {
            history: restoring.subscribe(),
            ..GroupHeights::from(&heights)
        };
        let status = call(
            history_restoring.clone(),
            true,
            LIST_TRANSACTIONS,
            &[(X_SUI_MIN_CHECKPOINT, "0")],
        )
        .await
        .unwrap_err();
        assert_status_refusal(
            &status,
            tonic::Code::Unavailable,
            crate::ErrorReason::NotReady,
            "restore_backfill",
        );
        call(
            history_restoring,
            true,
            GET_CHECKPOINT,
            &[(X_SUI_MIN_CHECKPOINT, "10")],
        )
        .await
        .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn node_without_indexes_refuses_index_backed_methods() {
        let heights = heights(Some(4));
        let status = call(
            &heights,
            false,
            LIST_TRANSACTIONS,
            &[(X_SUI_MIN_CHECKPOINT, "0")],
        )
        .await
        .unwrap_err();
        assert_status_not_served_here(&status, NotServedHereCause::NoRpcIndexes);
        call(
            &heights,
            false,
            GET_CHECKPOINT,
            &[(X_SUI_MIN_CHECKPOINT, "4")],
        )
        .await
        .unwrap();
        // Without the header, nothing changes.
        call(&heights, false, LIST_TRANSACTIONS, &[]).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn requests_that_do_not_wait_pass_through() {
        // Nothing published, so any request that waited would be refused.
        let heights = heights(None);
        // Without the header.
        call(&heights, true, GET_CHECKPOINT, &[]).await.unwrap();
        // Execution, even far behind the floor or with a malformed header, and unstamped.
        for floor in ["1000", "latest"] {
            let response = respond(&heights, true, EXECUTE, &[(X_SUI_MIN_CHECKPOINT, floor)]).await;
            assert!(tonic::Status::from_header_map(response.headers()).is_none());
            assert_eq!(stamp(&response), None);
        }
        // Methods outside the table, with a malformed or duplicate header too.
        for headers in [
            &[(X_SUI_MIN_CHECKPOINT, "1000")][..],
            &[(X_SUI_MIN_CHECKPOINT, "latest")],
            &[(X_SUI_MIN_CHECKPOINT, "1"), (X_SUI_MIN_CHECKPOINT, "2")],
        ] {
            call(&heights, true, "/grpc.health.v1.Health/Check", headers)
                .await
                .unwrap();
        }
    }

    /// A malformed, empty or repeated header on a method in the table is `INVALID_ARGUMENT`.
    #[tokio::test(start_paused = true)]
    async fn malformed_header_is_invalid_argument() {
        let heights = heights(Some(4));
        for headers in [
            &[(X_SUI_MIN_CHECKPOINT, "latest")][..],
            &[(X_SUI_MIN_CHECKPOINT, "")],
            &[(X_SUI_MIN_CHECKPOINT, "4"), (X_SUI_MIN_CHECKPOINT, "4")],
        ] {
            let status = call(&heights, true, GET_CHECKPOINT, headers)
                .await
                .unwrap_err();
            assert_eq!(
                status.code,
                tonic::Code::InvalidArgument as i32,
                "{headers:?}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn refusal_gap_metric_caps_a_client_chosen_floor() {
        let metrics = Arc::new(MonotonicReadMetrics::new(&Registry::new()));
        let heights = heights(Some(4));
        let layer = MonotonicReadLayer::new(
            (&heights).into(),
            Arc::new(TestStore::default()),
            true,
            WAIT,
            1,
            Some(metrics.clone()),
        );
        let service = layer.layer(service_fn(|_: http::Request<()>| async {
            Ok::<_, Infallible>(http::Response::new(()))
        }));
        for floor in [u64::MAX, 6] {
            let request = http::Request::builder()
                .uri(GET_CHECKPOINT)
                .header(X_SUI_MIN_CHECKPOINT, floor.to_string())
                .body(())
                .unwrap();
            let response = service.clone().oneshot(request).await.unwrap();
            assert!(tonic::Status::from_header_map(response.headers()).is_some());
        }
        let gaps = metrics
            .refusal_gap_checkpoints
            .with_label_values(&[MethodGroup::Tip.as_str()]);
        assert_eq!(gaps.get_sample_count(), 2);
        assert_eq!(gaps.get_sample_sum(), (MAX_RECORDED_REFUSAL_GAP + 2) as f64);
        // The capped gap stays out of every finite bucket, as the real gap would.
        let histogram = gaps.metric();
        let last_finite_bucket = histogram.get_histogram().get_bucket().last().unwrap();
        assert_eq!(last_finite_bucket.cumulative_count(), 1);
    }
}
