// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use crate::RpcError;
use crate::RpcService;
use crate::error::CheckpointNotFoundError;
use crate::monotonic_read::AdmittedFloor;
use sui_rpc::proto::sui::rpc::v2::GetServiceInfoResponse;
use sui_rpc::proto::timestamp_ms_to_proto;
use sui_sdk_types::Digest;

/// The latest checkpoint, and its epoch and timestamp, is the node's latest executed checkpoint,
/// or the height the wait layer admitted the request at, if it did.
#[tracing::instrument(skip(service))]
pub fn get_service_info(
    service: &RpcService,
    admitted: Option<AdmittedFloor>,
) -> Result<GetServiceInfoResponse, RpcError> {
    let latest_checkpoint = match &admitted {
        Some(admitted) => {
            let height = admitted.response.admitted();
            service
                .reader
                .inner()
                .get_checkpoint_by_sequence_number(height)
                .ok_or_else(|| CheckpointNotFoundError::sequence_number(height))?
        }
        None => service.reader.inner().get_latest_checkpoint()?,
    };
    let lowest_available_checkpoint = service.reader.get_lowest_available_checkpoint()?;

    let mut message = GetServiceInfoResponse::default();
    message.chain_id = Some(Digest::new(service.chain_id().as_bytes().to_owned()).to_string());
    message.chain = Some(service.chain_id().chain().as_str().into());
    message.epoch = Some(latest_checkpoint.epoch());
    message.checkpoint_height = Some(latest_checkpoint.sequence_number);
    message.timestamp = Some(timestamp_ms_to_proto(latest_checkpoint.timestamp_ms));
    message.set_lowest_available_checkpoint(lowest_available_checkpoint);
    // Set the old watermark for now, even though its deprecated
    message.set_lowest_available_checkpoint_objects(lowest_available_checkpoint);
    message.server = service.server_version().map(ToString::to_string);
    Ok(message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::monotonic_read::GroupHeight;
    use crate::monotonic_read::ResponseHeight;
    use crate::stub_store::StubStore;

    /// A request admitted at checkpoint 0 reports checkpoint 0 as the latest one while the node
    /// has executed checkpoint 1, and keeps the admitted stamp; a request without the header
    /// reports checkpoint 1.
    #[test]
    fn latest_checkpoint_is_the_admitted_height() {
        let service = StubStore::with_checkpoints(StubStore::two_checkpoints()).into_service();
        let admitted = AdmittedFloor {
            floor: 0,
            history: GroupHeight::Ready(0),
            response: ResponseHeight::new(0),
        };

        let info = get_service_info(&service, Some(admitted.clone())).unwrap();
        assert_eq!(info.checkpoint_height, Some(0));
        assert_eq!(info.epoch, Some(0));
        assert_eq!(admitted.response.checkpoint(), Some(0));

        let info = get_service_info(&service, None).unwrap();
        assert_eq!(info.checkpoint_height, Some(1));
    }
}
