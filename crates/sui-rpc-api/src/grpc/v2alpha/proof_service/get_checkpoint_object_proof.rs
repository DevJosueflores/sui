// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::str::FromStr;

use sui_rpc::proto::sui::rpc::v2alpha::GetCheckpointObjectProofRequest;
use sui_rpc::proto::sui::rpc::v2alpha::GetCheckpointObjectProofResponse;
use sui_rpc::proto::sui::rpc::v2alpha::OcsInclusionProof as ProtoOcsInclusionProof;
use sui_rpc::proto::sui::rpc::v2alpha::OcsNonInclusionProof as ProtoOcsNonInclusionProof;
use sui_rpc::proto::sui::rpc::v2alpha::get_checkpoint_object_proof_response;
use sui_sdk_types::ObjectReference as SdkObjectReference;
use sui_sdk_types::merkle::MerkleTree;
use sui_sdk_types::proof::OcsInclusionProof as SdkOcsInclusionProof;
use sui_sdk_types::proof::OcsNonInclusionProof as SdkOcsNonInclusionProof;
use sui_types::base_types::ObjectID;
use sui_types::base_types::ObjectRef;
use sui_types::effects::TransactionEffects;
use sui_types::full_checkpoint_content::Checkpoint as FullCheckpoint;
use sui_types::messages_checkpoint::CheckpointArtifacts;

use crate::RpcError;
use crate::RpcService;
use crate::ledger_history::query_options::above_latest_available;
use crate::ledger_history::query_options::below_serving_floor;
use crate::monotonic_read::AdmittedFloor;
use crate::reader::index_empty;
use crate::reader::indexes_disabled;

/// For a request the wait layer admitted, a `checkpoint` above the height it was admitted at is
/// refused, so the answer keeps the admitted stamp.
#[tracing::instrument(skip(service, admitted))]
pub(super) fn get_checkpoint_object_proof(
    service: &RpcService,
    request: GetCheckpointObjectProofRequest,
    admitted: Option<AdmittedFloor>,
) -> Result<GetCheckpointObjectProofResponse, RpcError> {
    let object_id = parse_object_id(&request)?;
    let checkpoint_seq = request.checkpoint.ok_or_else(|| {
        RpcError::new(
            tonic::Code::InvalidArgument,
            "missing checkpoint".to_string(),
        )
    })?;
    check_checkpoint_indexed(service, checkpoint_seq, admitted.as_ref())?;
    if let Some(admitted) = &admitted {
        admitted.response.served_at(checkpoint_seq);
    }

    let response = prove_object_at_checkpoint(service, object_id, checkpoint_seq);

    // The floor is the higher of the checkpoint and object floors, since a proof reads both the
    // checkpoint and the object versions it wrote. It is read after the reads because pruning can
    // delete either while they run, making a read fail with `NotFound` or `Internal`: a
    // checkpoint below the floor is reported as pruned whatever the reads returned.
    let lowest_available = service.reader.get_lowest_available_checkpoint()?;
    if checkpoint_seq < lowest_available {
        return Err(below_serving_floor(lowest_available));
    }
    response
}

fn prove_object_at_checkpoint(
    service: &RpcService,
    object_id: ObjectID,
    checkpoint_seq: u64,
) -> Result<GetCheckpointObjectProofResponse, RpcError> {
    let checkpoint_data = load_checkpoint(service, checkpoint_seq)?;
    let ocs_leaves = build_ocs_leaves(&checkpoint_data, checkpoint_seq)?;

    let checkpoint_summary = bcs::to_bytes(&checkpoint_data.summary)
        .map_err(|e| RpcError::new(tonic::Code::Internal, e.to_string()))?;

    let proof = match ocs_leaves.binary_search_by_key(&object_id, |r| r.0) {
        Ok(leaf_index) => build_inclusion_proof(service, &ocs_leaves, leaf_index)?,
        Err(_) => build_non_inclusion_proof(&ocs_leaves, object_id)?,
    };

    let mut response = GetCheckpointObjectProofResponse::default();
    response.checkpoint_summary = Some(checkpoint_summary.into());
    response.proof = Some(proof);
    Ok(response)
}

fn parse_object_id(request: &GetCheckpointObjectProofRequest) -> Result<ObjectID, RpcError> {
    let object_id_str = request.object_id.as_ref().ok_or_else(|| {
        RpcError::new(
            tonic::Code::InvalidArgument,
            "missing object_id".to_string(),
        )
    })?;
    if object_id_str.trim().is_empty() {
        return Err(RpcError::new(
            tonic::Code::InvalidArgument,
            "object_id cannot be empty".to_string(),
        ));
    }
    ObjectID::from_str(object_id_str).map_err(|e| {
        RpcError::new(
            tonic::Code::InvalidArgument,
            format!("invalid object_id: {e}"),
        )
    })
}

/// `OutOfRange` (`ABOVE_LATEST_AVAILABLE`) if the rpc index has not covered `checkpoint_seq` yet,
/// or if it is above the height the wait layer admitted the request at. The index only grows, so
/// this holds for reads made after it. `Unimplemented` if the rpc indexes are disabled, and
/// `Unavailable` if they have not covered any checkpoint yet.
fn check_checkpoint_indexed(
    service: &RpcService,
    checkpoint_seq: u64,
    admitted: Option<&AdmittedFloor>,
) -> Result<(), RpcError> {
    let indexes = service
        .reader
        .inner()
        .indexes()
        .ok_or_else(indexes_disabled)?;
    let highest_indexed = indexes
        .get_highest_indexed_checkpoint_seq_number()
        .map_err(|e| RpcError::new(tonic::Code::Internal, e.to_string()))?
        .ok_or_else(index_empty)?;
    let highest_indexed = match admitted {
        Some(admitted) => highest_indexed.min(admitted.response.admitted()),
        None => highest_indexed,
    };
    if checkpoint_seq > highest_indexed {
        return Err(above_latest_available(
            "checkpoint",
            checkpoint_seq,
            highest_indexed.saturating_add(1),
        ));
    }
    Ok(())
}

fn load_checkpoint(service: &RpcService, checkpoint_seq: u64) -> Result<FullCheckpoint, RpcError> {
    let reader = service.reader.inner();
    let checkpoint = reader
        .get_checkpoint_by_sequence_number(checkpoint_seq)
        .ok_or_else(|| {
            RpcError::new(
                tonic::Code::NotFound,
                format!("checkpoint {checkpoint_seq} not found"),
            )
        })?;
    let checkpoint_contents = reader
        .get_checkpoint_contents_by_sequence_number(checkpoint_seq)
        .ok_or_else(|| {
            RpcError::new(
                tonic::Code::NotFound,
                format!("checkpoint contents for {checkpoint_seq} not found"),
            )
        })?;
    reader
        .get_checkpoint_data(checkpoint, checkpoint_contents)
        .map_err(|e| RpcError::new(tonic::Code::Internal, e.to_string()))
}

/// Build the OCS Merkle leaves for `checkpoint`. Leaves are
/// `(ObjectID, SequenceNumber, ObjectDigest)` tuples from the checkpoint's
/// modified-object set, sorted by ObjectID (the order
/// [`CheckpointArtifacts::object_states`] already returns them in, since the
/// underlying map is a `BTreeMap` keyed by `ObjectID`).
fn build_ocs_leaves(
    checkpoint: &FullCheckpoint,
    checkpoint_seq: u64,
) -> Result<Vec<ObjectRef>, RpcError> {
    let effects_refs: Vec<&TransactionEffects> = checkpoint
        .transactions
        .iter()
        .map(|tx| &tx.effects)
        .collect();

    // V1 effects predate the OCS commitment, so checkpoints that contain any
    // V1 effects cannot be authenticated against a checkpoint-artifacts
    // digest. Reject up front rather than producing a proof that wouldn't
    // verify.
    if effects_refs
        .iter()
        .any(|effects| matches!(effects, TransactionEffects::V1(_)))
    {
        return Err(RpcError::new(
            tonic::Code::FailedPrecondition,
            format!(
                "object proofs are not supported for checkpoint {checkpoint_seq} because it \
                 contains TransactionEffectsV1",
            ),
        ));
    }

    let artifacts = CheckpointArtifacts::from(effects_refs.as_slice());
    let object_states = artifacts
        .object_states()
        .map_err(|e| RpcError::new(tonic::Code::Internal, e.to_string()))?;

    Ok(object_states
        .iter()
        .map(|(id, (version, digest))| (*id, *version, *digest))
        .collect())
}

fn build_inclusion_proof(
    service: &RpcService,
    ocs_leaves: &[ObjectRef],
    leaf_index: usize,
) -> Result<get_checkpoint_object_proof_response::Proof, RpcError> {
    let object_ref = ocs_leaves[leaf_index];
    let sdk_leaves = sdk_object_refs(ocs_leaves);
    let tree = MerkleTree::build_from_unserialized(&sdk_leaves)
        .map_err(|e| RpcError::new(tonic::Code::Internal, e.to_string()))?;
    let merkle_proof = tree
        .get_proof(leaf_index)
        .map_err(|e| RpcError::new(tonic::Code::Internal, e.to_string()))?;
    let tree_root = sui_sdk_types::Digest::new(tree.root().bytes());

    let sdk_proof = SdkOcsInclusionProof {
        merkle_proof,
        leaf_index: leaf_index as u64,
        tree_root,
    };

    let mut proto_proof: ProtoOcsInclusionProof = (&sdk_proof).into();
    proto_proof.object_ref = Some(sdk_leaves[leaf_index].clone().into());

    // Carry the live object's BCS-encoded `Object` next to the inclusion
    // proof so verifiers don't need a separate round-trip. Deletions and
    // wraps are signalled by the leaf digest sentinel and have no live
    // object to return.
    if object_ref.2.is_alive() {
        let reader = service.reader.inner();
        let object = reader
            .get_object_by_key(&object_ref.0, object_ref.1)
            .ok_or_else(|| {
                RpcError::new(
                    tonic::Code::NotFound,
                    format!(
                        "object {} not found at version {}",
                        object_ref.0, object_ref.1
                    ),
                )
            })?;
        debug_assert_eq!(
            object.compute_object_reference().2,
            object_ref.2,
            "object digest mismatch for object {} at version {}",
            object_ref.0,
            object_ref.1
        );
        let object_data = bcs::to_bytes(&object)
            .map_err(|e| RpcError::new(tonic::Code::Internal, e.to_string()))?;
        proto_proof.object_data = Some(object_data.into());
    }

    Ok(get_checkpoint_object_proof_response::Proof::Inclusion(
        proto_proof,
    ))
}

fn build_non_inclusion_proof(
    ocs_leaves: &[ObjectRef],
    object_id: ObjectID,
) -> Result<get_checkpoint_object_proof_response::Proof, RpcError> {
    let sdk_leaves = sdk_object_refs(ocs_leaves);
    let tree = MerkleTree::build_from_unserialized(&sdk_leaves)
        .map_err(|e| RpcError::new(tonic::Code::Internal, e.to_string()))?;
    // The target only needs the object id to be correct: the non-inclusion
    // search keys on the leaf's BCS sort key, and (object_id, _, _) sorts
    // exactly where any leaf with that id would sort regardless of the
    // version/digest bytes that follow.
    let target = SdkObjectReference::new(object_id.into(), 0, sui_sdk_types::Digest::new([0; 32]));
    let non_inclusion = tree
        .compute_non_inclusion_proof(&sdk_leaves, &target)
        .map_err(|e| RpcError::new(tonic::Code::Internal, e.to_string()))?;
    let tree_root = sui_sdk_types::Digest::new(tree.root().bytes());

    let sdk_proof = SdkOcsNonInclusionProof {
        non_inclusion_proof: non_inclusion,
        tree_root,
    };
    let proto_proof: ProtoOcsNonInclusionProof = (&sdk_proof).into();
    Ok(get_checkpoint_object_proof_response::Proof::NonInclusion(
        proto_proof,
    ))
}

fn sdk_object_refs(refs: &[ObjectRef]) -> Vec<SdkObjectReference> {
    refs.iter()
        .map(|(id, version, digest)| {
            SdkObjectReference::new((*id).into(), version.value(), (*digest).into())
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use sui_consistent_store::{ChainId, Db, DbOptions, FrameworkSchema, PipelineTaskKey};
    use sui_rpc_store::{RpcStoreReader, RpcStoreSchema};

    use super::*;
    use crate::ledger_history::query_options::{admitted_at, assert_above_latest_available_error};
    use crate::reader::tests::commit_every_pipeline;

    /// On a node whose indexes have committed checkpoint 10, a proof at checkpoint 7 for a
    /// request admitted at height 3 is refused as above the latest available checkpoint. The same
    /// request without the header goes on to read checkpoint 7, which this store does not hold.
    #[test]
    fn admitted_proof_above_admitted_height_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let (db, schema) = Db::open::<RpcStoreSchema>(dir.path(), DbOptions::default()).unwrap();
        // `RpcService::new` reads the chain id.
        let mut batch = db.batch();
        batch
            .put(
                &FrameworkSchema::new(db.clone()).chain_ids,
                &PipelineTaskKey::new("test"),
                &ChainId([1; 32]),
            )
            .unwrap();
        batch.commit().unwrap();
        commit_every_pipeline(&db, 10);
        let service = RpcService::new(Arc::new(RpcStoreReader::new(db, Arc::new(schema))));
        let mut request = GetCheckpointObjectProofRequest::default();
        request.object_id = Some(ObjectID::from_single_byte(7).to_string());
        request.checkpoint = Some(7);

        let error = get_checkpoint_object_proof(&service, request.clone(), Some(admitted_at(3)))
            .unwrap_err();
        assert_above_latest_available_error(error, "checkpoint", 7, 4);

        let status =
            tonic::Status::from(get_checkpoint_object_proof(&service, request, None).unwrap_err());
        assert_eq!(status.code(), tonic::Code::NotFound, "{status:?}");
    }
}
