// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use axum::{
    extract::State,
    http::{HeaderMap, Uri},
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

/// Adds the chain, server and retention headers to every response, and the height, epoch and
/// timestamps of the latest checkpoint (min(executed checkpoint, live indexes)) to every response
/// but those the monotonic-read wait layer stamps. On a server that honors
/// `x-sui-min-checkpoint`, a request that carries it to a method in the method table gets those
/// headers only from the wait layer, which stamps answers and leaves refusals and subscriptions
/// without them.
pub async fn append_info_headers(
    State(state): State<RpcService>,
    uri: Uri,
    request_headers: HeaderMap,
    response: Response,
) -> impl IntoResponse {
    let mut headers = HeaderMap::new();
    let stamped_by_wait_layer = state.honors_min_checkpoint
        && request_headers.contains_key(X_SUI_MIN_CHECKPOINT)
        && method_entry(uri.path()).is_some();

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
        headers.insert(X_SUI_EPOCH, latest_checkpoint.epoch().into());
        headers.insert(
            X_SUI_CHECKPOINT_HEIGHT,
            latest_checkpoint.sequence_number.into(),
        );
        headers.insert(X_SUI_TIMESTAMP_MS, latest_checkpoint.timestamp_ms.into());

        headers.insert(
            X_SUI_TIMESTAMP,
            crate::proto::timestamp_ms_to_proto(latest_checkpoint.timestamp_ms)
                .to_string()
                .try_into()
                .expect("timestamp is a valid HeaderValue"),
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
