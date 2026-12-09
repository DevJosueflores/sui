// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use super::get_epoch::ProtocolVersionNotFoundError;
use super::get_epoch::protocol_config_for_version;
use crate::Result;
use crate::RpcService;
use crate::monotonic_read::AdmittedFloor;
use crate::read_mask_defaults::validate_read_mask;
use sui_rpc::merge::Merge;
use sui_rpc::proto::sui::rpc::v2::GetProtocolConfigRequest;
use sui_rpc::proto::sui::rpc::v2::GetProtocolConfigResponse;
use sui_rpc::proto::sui::rpc::v2::ProtocolConfig;
use sui_types::base_types::EpochId;
use sui_types::sui_system_state::SuiSystemStateTrait;

pub const READ_MASK_DEFAULT: &str = crate::read_mask_defaults::PROTOCOL_CONFIG;

#[tracing::instrument(skip(service))]
pub fn get_protocol_config(
    service: &RpcService,
    request: GetProtocolConfigRequest,
    admitted: Option<AdmittedFloor>,
) -> Result<GetProtocolConfigResponse> {
    let read_mask = validate_read_mask::<ProtocolConfig>(request.read_mask, READ_MASK_DEFAULT)?;

    // The current protocol version comes from the system state, the same "latest" `GetEpoch`
    // uses. Versions above it have not run on the chain yet.
    let system_state = service.reader.get_system_state()?;
    let current_version = system_state.protocol_version();
    let version = request.version.unwrap_or(current_version);

    // Without `version`, the answer is the live system state's version, so it reads live state.
    // With `version`, the live state only decides whether the version has run yet. The current
    // version changes only when an epoch changes, so while the live state is in the epoch that
    // follows the admitted checkpoint H, the current version is the one at H and the answer is
    // the same at H. Once a later epoch has started, a version that became current after H would
    // be served, so the answer reads live state.
    if let Some(admitted) = &admitted
        && (request.version.is_none()
            || epoch_after_checkpoint(service, admitted.response.admitted())
                != Some(system_state.epoch()))
    {
        admitted.response.read_live_state();
    }

    if version > current_version {
        return Err(ProtocolVersionNotFoundError::new(version).into());
    }

    // The binary computes the config of any version it supports, including versions the chain
    // skipped.
    let chain = service.reader.inner().get_chain_identifier()?.chain();
    let config = protocol_config_for_version(version, chain)?;

    Ok(GetProtocolConfigResponse::default()
        .with_protocol_config(ProtocolConfig::merge_from(config, &read_mask)))
}

/// The epoch the system state is in once `checkpoint` has executed: the checkpoint's epoch, or
/// the next one if the checkpoint ends its epoch, since its change-epoch transaction starts the
/// next epoch. `None` if this node does not hold the checkpoint's summary.
fn epoch_after_checkpoint(service: &RpcService, checkpoint: u64) -> Option<EpochId> {
    let summary = service
        .reader
        .inner()
        .get_checkpoint_by_sequence_number(checkpoint)?;
    Some(summary.epoch() + u64::from(summary.end_of_epoch_data.is_some()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::grpc::v2::ledger_service::get_epoch::stub_store_with_system_state;
    use crate::monotonic_read::GroupHeight;
    use crate::monotonic_read::ResponseHeight;
    use crate::stub_store::StubStore;
    use sui_protocol_config::ProtocolVersion;

    fn admitted_at(height: u64) -> AdmittedFloor {
        AdmittedFloor {
            floor: height,
            history: GroupHeight::Ready(height),
            response: ResponseHeight::new(height),
        }
    }

    fn request(version: Option<u64>) -> GetProtocolConfigRequest {
        let mut request = GetProtocolConfigRequest::default();
        request.version = version;
        request
    }

    /// The current version reads live state. An explicit version keeps the admitted stamp
    /// while the live system state is in the epoch the admitted checkpoint ends in, and reads
    /// live state once a later epoch has started.
    #[test]
    fn current_version_reads_live_state() {
        let current = ProtocolVersion::MAX.as_u64();
        let service = |live_epoch| {
            stub_store_with_system_state(StubStore::two_checkpoints(), live_epoch, current)
                .into_service()
        };
        let stamp = |service: &RpcService, version| {
            let admitted = admitted_at(1);
            let response =
                get_protocol_config(service, request(version), Some(admitted.clone())).unwrap();
            assert_eq!(
                response.protocol_config.unwrap().protocol_version,
                Some(version.unwrap_or(current))
            );
            admitted.response.checkpoint()
        };

        let same_epoch = service(0);
        assert_eq!(stamp(&same_epoch, None), None);
        assert_eq!(stamp(&same_epoch, Some(current)), Some(1));
        assert_eq!(stamp(&same_epoch, Some(current - 1)), Some(1));
        assert_eq!(stamp(&service(1), Some(current)), None);

        let response = get_protocol_config(&same_epoch, request(None), None).unwrap();
        assert_eq!(
            response.protocol_config.unwrap().protocol_version,
            Some(current)
        );
    }
}
