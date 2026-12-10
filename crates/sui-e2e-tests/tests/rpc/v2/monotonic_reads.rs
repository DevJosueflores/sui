// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! A fullnode honors `x-sui-min-checkpoint`: an opted-in request is answered only once the
//! height its method reads from reaches the client's floor, and is refused as retryable otherwise.

use std::time::Duration;

use sui_macros::sim_test;
use sui_rpc::field::FieldMask;
use sui_rpc::field::FieldMaskUtil;
use sui_rpc::headers::X_SUI_CHECKPOINT_HEIGHT;
use sui_rpc::proto::sui::rpc::v2::ErrorReason;
use sui_rpc::proto::sui::rpc::v2::GetCheckpointRequest;
use sui_rpc::proto::sui::rpc::v2::GetCheckpointResponse;
use sui_rpc::proto::sui::rpc::v2::GetObjectRequest;
use sui_rpc::proto::sui::rpc::v2::GetTransactionRequest;
use sui_rpc::proto::sui::rpc::v2::ListTransactionsRequest;
use sui_rpc::proto::sui::rpc::v2::QueryEndReason;
use sui_rpc::proto::sui::rpc::v2::ledger_service_client::LedgerServiceClient;
use sui_rpc_api::monotonic_read::X_SUI_MIN_CHECKPOINT;
use test_cluster::TestCluster;
use test_cluster::TestClusterBuilder;
use tokio::time::Instant;
use tonic::transport::Channel;

use crate::rpc::v2::RpcStatusExt;
use crate::rpc::v2::error_info;
use crate::rpc::v2::halt_chain;

async fn cluster(rpc_config: sui_config::RpcConfig) -> (TestCluster, LedgerServiceClient<Channel>) {
    let cluster = TestClusterBuilder::new()
        .with_num_validators(1)
        .with_rpc_config(rpc_config)
        .build()
        .await;
    let client = LedgerServiceClient::connect(cluster.rpc_url().to_owned())
        .await
        .unwrap();
    (cluster, client)
}

/// `message` with the floor `floor`.
fn at_floor<T>(message: T, floor: &str) -> tonic::Request<T> {
    let mut request = tonic::Request::new(message);
    request
        .metadata_mut()
        .insert(X_SUI_MIN_CHECKPOINT, floor.parse().unwrap());
    request
}

fn latest_checkpoint() -> GetCheckpointRequest {
    GetCheckpointRequest::latest().with_read_mask(FieldMask::from_paths(["sequence_number"]))
}

fn sequence_number(response: GetCheckpointResponse) -> u64 {
    response.checkpoint.unwrap().sequence_number.unwrap()
}

/// Asserts `status` is the refusal of a floor this replica did not reach: `UNAVAILABLE` with an
/// `ABOVE_LATEST_AVAILABLE` ErrorInfo whose `bound` is `min_checkpoint`. Returns its
/// `firstUnavailableCheckpoint`.
fn assert_floor_not_reached(status: &tonic::Status, floor: u64) -> u64 {
    let status = status.rpc_status();
    assert_eq!(status.code, tonic::Code::Unavailable as i32, "{status:?}");
    let error_info = error_info(&status);
    assert_eq!(
        error_info.reason,
        ErrorReason::AboveLatestAvailable.as_str_name()
    );
    assert_eq!(error_info.domain, ErrorReason::DOMAIN);
    let metadata = &error_info.metadata;
    assert_eq!(metadata.len(), 3, "{metadata:?}");
    assert_eq!(metadata["bound"], "min_checkpoint");
    assert_eq!(metadata["requestedCheckpoint"], floor.to_string());
    let first_unavailable: u64 = metadata["firstUnavailableCheckpoint"].parse().unwrap();
    assert!(first_unavailable <= floor, "{metadata:?}");
    first_unavailable
}

/// How many opted-in Tip requests the fullnode has served after holding them for their floor.
fn tip_requests_served_after_wait(cluster: &TestCluster) -> u64 {
    let families = cluster
        .fullnode_handle
        .sui_node
        .with(|node| node.prometheus_metrics_for_testing());
    families
        .iter()
        .filter(|family| family.name() == "rpc_monotonic_read_outcomes")
        .flat_map(|family| family.get_metric())
        .filter(|metric| {
            let label = |name: &str| {
                metric
                    .get_label()
                    .iter()
                    .find(|label| label.name() == name)
                    .map(|label| label.value())
            };
            label("group") == Some("tip") && label("outcome") == Some("served_after_wait")
        })
        .map(|metric| metric.get_counter().value() as u64)
        .sum()
}

/// Asserts that a `GetCheckpoint` whose floor is a few checkpoints above `latest` is held, woken
/// when the node reaches the floor, and served at or above it well before `wait` runs out. A
/// waiter that is never woken would sit out the whole wait before its final check admits it.
async fn assert_woken_at_floor(
    cluster: &TestCluster,
    client: &mut LedgerServiceClient<Channel>,
    latest: u64,
    wait: Duration,
) {
    // A few checkpoints ahead, so the node cannot reach the floor before the request arrives.
    let floor = latest + 3;
    let held_before = tip_requests_served_after_wait(cluster);
    let start = Instant::now();
    let served = client
        .get_checkpoint(at_floor(latest_checkpoint(), &floor.to_string()))
        .await
        .unwrap();
    assert!(sequence_number(served.into_inner()) >= floor);
    assert!(start.elapsed() < wait / 2, "{:?}", start.elapsed());
    assert_eq!(tip_requests_served_after_wait(cluster), held_before + 1);
}

/// The contract on an indexed fullnode, with the default maximum lag of three checkpoints and a
/// wait long enough that a request refused at once is told apart from one that waited.
#[sim_test]
async fn indexed_fullnode_honors_the_floor() {
    const WAIT: Duration = Duration::from_secs(30);
    let (_cluster, mut client) = cluster(sui_config::RpcConfig {
        enable_indexing: Some(true),
        monotonic_read_wait_timeout_ms: Some(WAIT.as_millis() as u64),
        ..Default::default()
    })
    .await;

    // A floor the node has reached is served.
    let latest = sequence_number(
        client
            .get_checkpoint(at_floor(latest_checkpoint(), "0"))
            .await
            .unwrap()
            .into_inner(),
    );

    // GraphQL raises its floor from the checkpoint `GetCheckpoint` returns. The same replica
    // serves its List calls at that floor.
    let mut transactions = client
        .list_transactions(at_floor(
            ListTransactionsRequest::default(),
            &latest.to_string(),
        ))
        .await
        .expect("a floor from GetCheckpoint is reachable by List calls")
        .into_inner();
    assert!(transactions.message().await.unwrap().is_some());

    // A floor far above the node (more than the maximum lag) is refused at once, as retryable,
    // by Tip and History methods alike, without waiting out the configured wait.
    let unreachable = latest + 1_000;
    let start = Instant::now();
    let status = client
        .get_checkpoint(at_floor(latest_checkpoint(), &unreachable.to_string()))
        .await
        .unwrap_err();
    assert_floor_not_reached(&status, unreachable);
    let status = client
        .list_transactions(at_floor(
            ListTransactionsRequest::default(),
            &unreachable.to_string(),
        ))
        .await
        .unwrap_err();
    assert_floor_not_reached(&status, unreachable);
    assert!(start.elapsed() < WAIT / 10, "{:?}", start.elapsed());

    // A malformed floor is a client bug.
    let status = client
        .get_checkpoint(at_floor(latest_checkpoint(), "latest"))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
}

/// A request whose floor is a few checkpoints above the node waits for it, is woken when the node
/// gets there, and is served at that height rather than at the one it had when it arrived.
#[sim_test]
async fn request_waits_for_its_floor() {
    const WAIT: Duration = Duration::from_secs(30);
    let (cluster, mut client) = cluster(sui_config::RpcConfig {
        enable_indexing: Some(true),
        monotonic_read_wait_timeout_ms: Some(WAIT.as_millis() as u64),
        // The checkpoint `GetCheckpoint` returns can be read a moment before the heights see it.
        monotonic_read_max_lag_checkpoints: Some(10),
        ..Default::default()
    })
    .await;
    let latest = sequence_number(
        client
            .get_checkpoint(latest_checkpoint())
            .await
            .unwrap()
            .into_inner(),
    );
    assert_woken_at_floor(&cluster, &mut client, latest, WAIT).await;
}

/// On a halted node, a floor one above it waits out the configured wait and is refused, naming the
/// first checkpoint the node lacks.
#[sim_test]
async fn floor_above_a_halted_node_is_refused_after_the_wait() {
    const WAIT: Duration = Duration::from_secs(2);
    let (cluster, mut client) = cluster(sui_config::RpcConfig {
        enable_indexing: Some(true),
        monotonic_read_wait_timeout_ms: Some(WAIT.as_millis() as u64),
        ..Default::default()
    })
    .await;
    let halted = halt_chain(&cluster).await;
    let floor = halted + 1;

    let start = Instant::now();
    let status = client
        .get_checkpoint(at_floor(latest_checkpoint(), &floor.to_string()))
        .await
        .unwrap_err();
    let waited = start.elapsed();
    assert_eq!(assert_floor_not_reached(&status, floor), floor);
    assert!(waited >= WAIT && waited < WAIT * 2, "{waited:?}");
}

/// A fullnode without the rpc indexes still honors the floor: point reads wait on its executed
/// checkpoint, and methods that need the indexes refuse opted-in requests as not served here.
#[sim_test]
async fn fullnode_without_indexes_honors_the_floor() {
    const WAIT: Duration = Duration::from_secs(30);
    let (cluster, mut client) = cluster(sui_config::RpcConfig {
        enable_indexing: Some(false),
        monotonic_read_wait_timeout_ms: Some(WAIT.as_millis() as u64),
        // The checkpoint `GetCheckpoint` returns can be read a moment before the heights see it.
        monotonic_read_max_lag_checkpoints: Some(10),
        ..Default::default()
    })
    .await;

    let latest = sequence_number(
        client
            .get_checkpoint(at_floor(latest_checkpoint(), "0"))
            .await
            .unwrap()
            .into_inner(),
    );

    // The executed checkpoint is this node's only height, so its advance must wake the waiter.
    assert_woken_at_floor(&cluster, &mut client, latest, WAIT).await;

    let unreachable = latest + 1_000;
    let status = client
        .get_checkpoint(at_floor(latest_checkpoint(), &unreachable.to_string()))
        .await
        .unwrap_err();
    assert_floor_not_reached(&status, unreachable);

    // A floor the node cannot reach is refused as not served here, not as a floor not reached:
    // the wait layer refuses the method before it looks at a height.
    let status = client
        .list_transactions(at_floor(
            ListTransactionsRequest::default(),
            &unreachable.to_string(),
        ))
        .await
        .unwrap_err();
    let status = status.rpc_status();
    assert_eq!(status.code, tonic::Code::Unimplemented as i32, "{status:?}");
    let error_info = error_info(&status);
    assert_eq!(error_info.reason, ErrorReason::NotServedHere.as_str_name());
    assert_eq!(error_info.metadata["cause"], "no_rpc_indexes");
}

/// The `x-sui-checkpoint-height` of a response or refusal, if it carries one.
fn stamp(metadata: &tonic::metadata::MetadataMap) -> Option<u64> {
    metadata
        .get(X_SUI_CHECKPOINT_HEIGHT)
        .map(|height| height.to_str().unwrap().parse().unwrap())
}

/// An opted-in answer carries the checkpoint it is bounded by: `GetCheckpoint` for the latest
/// checkpoint returns exactly the checkpoint it is stamped with, and its epoch and timestamp
/// headers are those of that checkpoint. A listing lists nothing above its stamp and ends there
/// with `LEDGER_TIP`. A refusal carries no stamp.
#[sim_test]
async fn opted_in_answers_are_stamped_with_their_bound() {
    const WAIT: Duration = Duration::from_secs(30);
    let (_cluster, mut client) = cluster(sui_config::RpcConfig {
        enable_indexing: Some(true),
        monotonic_read_wait_timeout_ms: Some(WAIT.as_millis() as u64),
        // The Tip height a listing's floor comes from can run ahead of the history indexes by
        // more than the default lag while they catch up.
        monotonic_read_max_lag_checkpoints: Some(10),
        ..Default::default()
    })
    .await;

    // Each iteration's floor is above the previous listing's stamp, so every iteration reads a
    // newer checkpoint.
    let mut floor = 0;
    let mut height = 0;
    for _ in 0..10 {
        let (metadata, response, _) = client
            .get_checkpoint(at_floor(
                GetCheckpointRequest::latest().with_read_mask(FieldMask::from_paths([
                    "sequence_number",
                    "summary.epoch",
                    "summary.timestamp",
                ])),
                &floor.to_string(),
            ))
            .await
            .unwrap()
            .into_parts();
        height = stamp(&metadata).expect("an answer is stamped");
        assert!(height >= floor, "stamped {height} below the floor {floor}");
        let checkpoint = response.checkpoint.unwrap();
        assert_eq!(checkpoint.sequence_number.unwrap(), height);
        let summary = checkpoint.summary.unwrap();
        assert_eq!(
            metadata.get("x-sui-epoch").unwrap().to_str().unwrap(),
            summary.epoch.unwrap().to_string()
        );
        assert_eq!(
            metadata.get("x-sui-timestamp").unwrap().to_str().unwrap(),
            summary.timestamp.unwrap().to_string()
        );

        let mut request = ListTransactionsRequest::default();
        request.start_checkpoint = Some(height);
        request.read_mask = Some(FieldMask::from_paths(["checkpoint"]));
        let response = client
            .list_transactions(at_floor(request, &height.to_string()))
            .await
            .unwrap();
        let listing_stamp = stamp(response.metadata()).expect("a listing is stamped");
        let mut stream = response.into_inner();
        let mut end_reason = None;
        let mut highest_listed = None;
        while let Some(frame) = stream.message().await.unwrap() {
            if let Some(transaction) = frame.transaction {
                let listed_at = transaction.checkpoint.unwrap();
                assert!(
                    listed_at <= listing_stamp,
                    "listed at {listed_at}, stamped {listing_stamp}"
                );
                highest_listed = highest_listed.max(Some(listed_at));
            }
            if let Some(end) = frame.end {
                end_reason = Some(end.reason());
            }
        }
        assert_eq!(end_reason, Some(QueryEndReason::LedgerTip));
        // Every checkpoint holds at least one transaction, so a listing that covers every
        // checkpoint up to its stamp lists a transaction of the stamped checkpoint.
        assert_eq!(highest_listed, Some(listing_stamp));
        floor = listing_stamp + 1;
    }

    let status = client
        .get_checkpoint(at_floor(latest_checkpoint(), &(height + 1_000).to_string()))
        .await
        .unwrap_err();
    assert_eq!(stamp(status.metadata()), None);
    assert_eq!(status.metadata().get("x-sui-epoch"), None);

    // A request without the header keeps the informational checkpoint headers.
    let response = client.get_checkpoint(latest_checkpoint()).await.unwrap();
    assert!(stamp(response.metadata()).is_some());
    assert!(response.metadata().get("x-sui-epoch").is_some());
}

/// A latest object read reads live state, so it is stamped with the execution watermark, read
/// after the object: the transaction that wrote the version it returns is in a checkpoint at or
/// below its stamp. A client that raises its floor to that stamp is then answered by a History
/// read on the same replica, after a wait if the history indexes trail it, not refused.
#[sim_test]
async fn live_read_stamp_covers_the_object_and_history_reads_follow_it() {
    const WAIT: Duration = Duration::from_secs(30);
    let (_cluster, mut client) = cluster(sui_config::RpcConfig {
        enable_indexing: Some(true),
        monotonic_read_wait_timeout_ms: Some(WAIT.as_millis() as u64),
        // The execution watermark that stamps a live read can run ahead of the history indexes
        // by more than the default lag while they catch up.
        monotonic_read_max_lag_checkpoints: Some(10),
        ..Default::default()
    })
    .await;

    let mut floor = 0;
    for _ in 0..10 {
        // The consensus commit prologue writes the clock, so its newest version is recent.
        let response = client
            .get_object(at_floor(
                GetObjectRequest::new(&"0x6".parse().unwrap()).with_read_mask(
                    FieldMask::from_paths(["previous_transaction", "version", "display"]),
                ),
                &floor.to_string(),
            ))
            .await
            .unwrap();
        let height = stamp(response.metadata()).expect("an answer is stamped");
        assert!(height >= floor, "stamped {height} below the floor {floor}");
        let previous_transaction = response
            .into_inner()
            .object
            .unwrap()
            .previous_transaction
            .unwrap();

        // The floor holds the read until the node has executed the checkpoint that holds the
        // object's previous transaction, which may still be executing when the object is read.
        let written_at = client
            .get_transaction(at_floor(
                GetTransactionRequest::new(&previous_transaction.parse().unwrap())
                    .with_read_mask(FieldMask::from_paths(["checkpoint"])),
                &height.to_string(),
            ))
            .await
            .unwrap()
            .into_inner()
            .transaction
            .unwrap()
            .checkpoint
            .unwrap();
        assert!(
            written_at <= height,
            "written at {written_at}, stamped {height}"
        );

        let transactions = client
            .list_transactions(at_floor(
                ListTransactionsRequest::default(),
                &height.to_string(),
            ))
            .await
            .expect("a History read at a floor raised by a live read waits instead of refusing");
        let history_stamp = stamp(transactions.metadata()).unwrap();
        assert!(history_stamp >= height);
        // The next iteration reads a newer checkpoint.
        floor = history_stamp + 1;
    }
}
