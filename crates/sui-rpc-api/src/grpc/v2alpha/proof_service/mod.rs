// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use sui_rpc::proto::sui::rpc::v2alpha::GetCheckpointObjectProofRequest;
use sui_rpc::proto::sui::rpc::v2alpha::GetCheckpointObjectProofResponse;
use sui_rpc::proto::sui::rpc::v2alpha::proof_service_server::ProofService;

use crate::RpcService;
use crate::monotonic_read::admitted_floor;

mod get_checkpoint_object_proof;

#[tonic::async_trait]
impl ProofService for RpcService {
    async fn get_checkpoint_object_proof(
        &self,
        request: tonic::Request<GetCheckpointObjectProofRequest>,
    ) -> Result<tonic::Response<GetCheckpointObjectProofResponse>, tonic::Status> {
        let admitted = admitted_floor(&request);
        let response = get_checkpoint_object_proof::get_checkpoint_object_proof(
            self,
            request.into_inner(),
            admitted,
        )
        .map_err(tonic::Status::from)?;
        Ok(tonic::Response::new(response))
    }
}
