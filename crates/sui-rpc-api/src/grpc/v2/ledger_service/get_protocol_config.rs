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
use sui_types::sui_system_state::SuiSystemState;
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
    // uses. Versions above it have not run on the chain yet. Without `version`, the answer is the
    // live system state's version, so it reads live state. With `version`, a request the wait
    // layer admitted at H is answered as of H, where the current version is the one in force at
    // H ([`protocol_version_at`]). If this node cannot tell that version, the answer reads live
    // state.
    let system_state = service.reader.get_system_state()?;
    let in_force_at_admitted = match (&admitted, request.version) {
        (Some(admitted), Some(_)) => {
            protocol_version_at(service, admitted.response.admitted(), &system_state)?
        }
        _ => None,
    };
    let current_version = in_force_at_admitted.unwrap_or_else(|| {
        if let Some(admitted) = &admitted {
            admitted.response.read_live_state();
        }
        system_state.protocol_version()
    });
    let version = request.version.unwrap_or(current_version);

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

/// The protocol version in force at `checkpoint`: the version of the checkpoint's epoch. When the
/// checkpoint ends its epoch, its change-epoch transaction has already set the next epoch's
/// version in the system state, so the live system state gives the version only while it is in
/// the checkpoint's epoch. For an earlier epoch, the version comes from the epoch's row in the
/// rpc indexes. `None` if this node does not hold the checkpoint's summary, or the version of an
/// earlier epoch.
fn protocol_version_at(
    service: &RpcService,
    checkpoint: u64,
    live: &SuiSystemState,
) -> Result<Option<u64>> {
    let Some(summary) = service
        .reader
        .inner()
        .get_checkpoint_by_sequence_number(checkpoint)
    else {
        return Ok(None);
    };
    let epoch = summary.epoch();
    if epoch == live.epoch() {
        return Ok(Some(live.protocol_version()));
    }
    let Some(indexes) = service.reader.inner().indexes() else {
        return Ok(None);
    };
    Ok(indexes
        .get_epoch_info(epoch)?
        .and_then(|row| row.protocol_version))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::grpc::v2::ledger_service::get_epoch::stub_store_with_system_state;
    use crate::ledger_history::query_options::admitted_at;
    use crate::stub_store::StubStore;
    use std::sync::Arc;
    use sui_protocol_config::ProtocolVersion;
    use sui_types::base_types::EpochId;
    use sui_types::full_checkpoint_content::Checkpoint;
    use sui_types::messages_checkpoint::EndOfEpochData;

    fn request(version: Option<u64>) -> GetProtocolConfigRequest {
        let mut request = GetProtocolConfigRequest::default();
        request.version = version;
        request
    }

    /// The current version reads live state. An explicit version keeps the admitted stamp
    /// while the live system state is in the admitted checkpoint's epoch, and on a node without
    /// rpc indexes reads live state once a later epoch has started.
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

    /// `StubStore::two_checkpoints`, with checkpoint 1 ending epoch 0 and starting
    /// `next_epoch_protocol_version` in epoch 1.
    fn checkpoints_ending_epoch_0(next_epoch_protocol_version: u64) -> Vec<Checkpoint> {
        let mut checkpoints = StubStore::two_checkpoints();
        checkpoints[1].summary.end_of_epoch_data = Some(EndOfEpochData {
            next_epoch_committee: Vec::new(),
            next_epoch_protocol_version: next_epoch_protocol_version.into(),
            epoch_commitments: Vec::new(),
        });
        checkpoints
    }

    /// A service over an rpc-store holding the summaries of `checkpoints`, a live system state in
    /// `live_epoch` at `live_version`, and an `epochs` row with the protocol version of each
    /// `(epoch, protocol_version)` in `epoch_rows`. The returned directory holds the store.
    fn rpc_store_service(
        checkpoints: &[Checkpoint],
        live_epoch: EpochId,
        live_version: u64,
        epoch_rows: &[(EpochId, u64)],
    ) -> (tempfile::TempDir, RpcService) {
        use sui_consistent_store::{ChainId, Db, DbOptions, FrameworkSchema, PipelineTaskKey};
        use sui_rpc_store::RpcStoreSchema;
        use sui_rpc_store::schema::primitives::U64Be;
        use sui_rpc_store::schema::{checkpoint_summary, epochs, objects};
        use sui_types::sui_system_state::mock;

        let dir = tempfile::tempdir().unwrap();
        let (db, schema) = Db::open::<RpcStoreSchema>(dir.path(), DbOptions::default()).unwrap();
        let mut batch = db.batch();
        for checkpoint in checkpoints {
            let row =
                checkpoint_summary::store(checkpoint.summary.data(), checkpoint.summary.auth_sig());
            batch
                .put(
                    &schema.checkpoint_summary,
                    &U64Be(checkpoint.summary.sequence_number),
                    &row,
                )
                .unwrap();
        }
        let mut system_state = mock::sui_system_state_inner_v1();
        system_state.epoch = live_epoch;
        system_state.protocol_version = live_version;
        for object in mock::system_state_output_objects(SuiSystemState::V1(system_state)) {
            let key = objects::Key {
                id: object.id(),
                version: object.version(),
            };
            batch
                .put(&schema.objects, &key, &objects::store(&object))
                .unwrap();
        }
        for &(epoch, protocol_version) in epoch_rows {
            let row = epochs::start(protocol_version, 1000, 0, Some(0), None);
            batch.put(&schema.epochs, &U64Be(epoch), &row).unwrap();
        }
        batch
            .put(
                &FrameworkSchema::new(db.clone()).chain_ids,
                &PipelineTaskKey::new("test"),
                &ChainId([1; 32]),
            )
            .unwrap();
        batch.commit().unwrap();
        let reader = sui_rpc_store::RpcStoreReader::new(db, Arc::new(schema));
        (dir, RpcService::new(Arc::new(reader)))
    }

    /// Checkpoint 1 ends epoch 0, so once it has executed the live system state is in epoch 1
    /// at epoch 1's version. A request admitted at 1 is answered as of epoch 0: epoch 1's version
    /// is `NotFound` and epoch 0's is served, both with the admitted stamp. A live answer at
    /// checkpoint 1 is stamped 2 (see `Admission::stamp`), and a request admitted at 2, epoch 1's
    /// first checkpoint, is served epoch 1's version. A request without the header is served
    /// epoch 1's version.
    #[test]
    fn next_epoch_version_is_not_found_at_an_end_of_epoch_checkpoint() {
        let current = ProtocolVersion::MAX.as_u64();
        let previous = current - 1;
        let mut checkpoints = checkpoints_ending_epoch_0(current);
        let mut first_of_epoch_1 = checkpoints[1].clone();
        first_of_epoch_1.summary.sequence_number = 2;
        first_of_epoch_1.summary.epoch = 1;
        first_of_epoch_1.summary.auth_sig_mut_for_testing().epoch = 1;
        first_of_epoch_1.summary.end_of_epoch_data = None;
        checkpoints.push(first_of_epoch_1);
        let (_dir, service) = rpc_store_service(&checkpoints, 1, current, &[(0, previous)]);

        let admitted = admitted_at(1);
        let error = get_protocol_config(&service, request(Some(current)), Some(admitted.clone()))
            .unwrap_err();
        assert_eq!(error.into_status_proto().code, tonic::Code::NotFound as i32);
        assert_eq!(admitted.response.checkpoint(), Some(1));

        let admitted = admitted_at(1);
        let response =
            get_protocol_config(&service, request(Some(previous)), Some(admitted.clone())).unwrap();
        assert_eq!(
            response.protocol_config.unwrap().protocol_version,
            Some(previous)
        );
        assert_eq!(admitted.response.checkpoint(), Some(1));

        let admitted = admitted_at(2);
        let response =
            get_protocol_config(&service, request(Some(current)), Some(admitted.clone())).unwrap();
        assert_eq!(
            response.protocol_config.unwrap().protocol_version,
            Some(current)
        );
        assert_eq!(admitted.response.checkpoint(), Some(2));

        let response = get_protocol_config(&service, request(Some(current)), None).unwrap();
        assert_eq!(
            response.protocol_config.unwrap().protocol_version,
            Some(current)
        );
    }

    /// On a node without rpc indexes, the version in force at an end-of-epoch checkpoint is
    /// unknown once the live system state is in the next epoch, so an explicit version is
    /// answered from the live system state and the answer reads live state.
    #[test]
    fn without_indexes_a_version_after_an_end_of_epoch_checkpoint_reads_live_state() {
        let current = ProtocolVersion::MAX.as_u64();
        let service = stub_store_with_system_state(checkpoints_ending_epoch_0(current), 1, current)
            .into_service();

        let admitted = admitted_at(1);
        let response =
            get_protocol_config(&service, request(Some(current)), Some(admitted.clone())).unwrap();
        assert_eq!(
            response.protocol_config.unwrap().protocol_version,
            Some(current)
        );
        assert_eq!(admitted.response.checkpoint(), None);
    }
}
