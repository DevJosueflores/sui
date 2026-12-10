// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use axum::{
    extract::{FromRequestParts, State},
    http::{HeaderMap, request::Parts},
    response::{IntoResponse, Response},
};
use sui_sdk_types::Digest;

use crate::RpcService;
use crate::monotonic_read::{X_SUI_MIN_CHECKPOINT, method_entry};
use sui_rpc::headers::{
    X_SUI_CHAIN, X_SUI_CHAIN_ID, X_SUI_CHECKPOINT_HEIGHT, X_SUI_EPOCH,
    X_SUI_LOWEST_AVAILABLE_CHECKPOINT, X_SUI_LOWEST_AVAILABLE_CHECKPOINT_OBJECTS, X_SUI_TIMESTAMP,
    X_SUI_TIMESTAMP_MS,
};

/// Whether the monotonic-read wait layer owns the checkpoint headers of the response to a
/// request: on a server that honors `x-sui-min-checkpoint`, a request that carries it to a method
/// in the method table. The wait layer stamps the answers among those responses that it can
/// bound, and leaves the others without checkpoint headers.
pub struct StampedByWaitLayer(bool);

impl FromRequestParts<RpcService> for StampedByWaitLayer {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &RpcService,
    ) -> Result<Self, Self::Rejection> {
        Ok(Self(
            state.honors_min_checkpoint
                && parts.headers.contains_key(X_SUI_MIN_CHECKPOINT)
                && method_entry(parts.uri.path()).is_some(),
        ))
    }
}

/// Adds the chain, server and retention headers to every response, and the height, epoch and
/// timestamps of the latest checkpoint (min(executed checkpoint, live indexes)) to every response
/// but those whose checkpoint headers the monotonic-read wait layer owns
/// ([`StampedByWaitLayer`]).
pub async fn append_info_headers(
    State(state): State<RpcService>,
    StampedByWaitLayer(stamped_by_wait_layer): StampedByWaitLayer,
    response: Response,
) -> impl IntoResponse {
    let mut headers = HeaderMap::new();

    if let Ok(chain_id) = Digest::new(state.chain_id().as_bytes().to_owned())
        .to_string()
        .try_into()
    {
        headers.insert(X_SUI_CHAIN_ID, chain_id);
    }

    if let Ok(chain) = state.chain_id().chain().as_str().try_into() {
        headers.insert(X_SUI_CHAIN, chain);
    }

    if !stamped_by_wait_layer
        && let Ok(latest_checkpoint) = state.reader.inner().get_latest_checkpoint()
    {
        insert_checkpoint_headers(
            &mut headers,
            latest_checkpoint.sequence_number,
            Some((latest_checkpoint.epoch(), latest_checkpoint.timestamp_ms)),
        );
    }

    if let Ok(lowest_available_checkpoint) = state.reader.get_lowest_available_checkpoint() {
        headers.insert(
            X_SUI_LOWEST_AVAILABLE_CHECKPOINT,
            lowest_available_checkpoint.into(),
        );

        // Still set the deprecated header
        headers.insert(
            X_SUI_LOWEST_AVAILABLE_CHECKPOINT_OBJECTS,
            lowest_available_checkpoint.into(),
        );
    }

    if let Some(server_version) = state
        .server_version()
        .and_then(|version| version.to_string().try_into().ok())
    {
        headers.insert(axum::http::header::SERVER, server_version);
    }

    (headers, response)
}

/// Writes `checkpoint` to `x-sui-checkpoint-height` in `headers`, and, when known, its epoch and
/// timestamp in milliseconds (`epoch_and_timestamp_ms`) to `x-sui-epoch`, `x-sui-timestamp-ms` and
/// `x-sui-timestamp`.
pub(crate) fn insert_checkpoint_headers(
    headers: &mut HeaderMap,
    checkpoint: u64,
    epoch_and_timestamp_ms: Option<(u64, u64)>,
) {
    headers.insert(X_SUI_CHECKPOINT_HEIGHT, checkpoint.into());
    let Some((epoch, timestamp_ms)) = epoch_and_timestamp_ms else {
        return;
    };
    headers.insert(X_SUI_EPOCH, epoch.into());
    headers.insert(X_SUI_TIMESTAMP_MS, timestamp_ms.into());
    if let Ok(timestamp) = crate::proto::timestamp_ms_to_proto(timestamp_ms)
        .to_string()
        .try_into()
    {
        headers.insert(X_SUI_TIMESTAMP, timestamp);
    }
}
