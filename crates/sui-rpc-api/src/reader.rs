// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use mysten_common::ZipDebugEqIteratorExt;
use sui_package_resolver::{SyncPackageStore, SyncResolver};
use sui_sdk_types::{EpochId, ValidatorCommittee};
use sui_types::base_types::ObjectID;
use sui_types::base_types::SequenceNumber;
use sui_types::base_types::TransactionDigest;
use sui_types::effects::TransactionEffectsAPI;
use sui_types::storage::ObjectKey;
use sui_types::storage::error::{Error as StorageError, Result};
use sui_types::storage::{ObjectOrTombstone, RpcIndexes, RpcStateReader};
use tap::Pipe;

use crate::ErrorDetails;
use crate::ErrorReason;
use crate::grpc::v2::render::PackageCache;
use crate::ledger_history::query_options::{
    above_latest_available, below_serving_floor, ledger_error_info,
};

#[derive(Clone)]
pub struct StateReader {
    inner: Arc<dyn RpcStateReader>,
    package_cache: PackageCache,
}

impl StateReader {
    pub fn new(inner: Arc<dyn RpcStateReader>) -> Self {
        Self {
            inner,
            package_cache: PackageCache::new(),
        }
    }

    pub fn inner(&self) -> &Arc<dyn RpcStateReader> {
        &self.inner
    }

    pub(crate) fn package_cache(&self) -> &PackageCache {
        &self.package_cache
    }

    #[tracing::instrument(skip(self))]
    pub fn get_committee(&self, epoch: EpochId) -> Option<ValidatorCommittee> {
        self.inner
            .get_committee(epoch)
            .map(|committee| (*committee).clone().into())
    }

    #[tracing::instrument(skip(self))]
    pub fn get_system_state(&self) -> Result<sui_types::sui_system_state::SuiSystemState> {
        sui_types::sui_system_state::get_sui_system_state(self.inner())
            .map_err(StorageError::custom)
            .map_err(StorageError::custom)
    }

    /// The Display object of `object_type`, read through `reads`. `Ok(None)` if the type has
    /// none; `Err` with the reason if `reads` cannot read it.
    #[tracing::instrument(skip(self, reads))]
    pub(crate) fn get_display_object_v2_by_type(
        &self,
        object_type: &move_core_types::language_storage::StructTag,
        reads: &DisplayReads,
    ) -> Result<Option<sui_types::display_registry::Display>, String> {
        let Ok(object_id) =
            sui_types::display_registry::display_object_id(object_type.clone().into())
        else {
            return Ok(None);
        };

        let Some(object) = reads.object(self, object_id)? else {
            return Ok(None);
        };

        Ok(object
            .data
            .try_as_move()
            .and_then(|move_object| bcs::from_bytes(move_object.contents()).ok()))
    }

    #[tracing::instrument(skip(self))]
    pub fn get_system_state_summary(
        &self,
    ) -> Result<sui_types::sui_system_state::sui_system_state_summary::SuiSystemStateSummary> {
        use sui_types::sui_system_state::SuiSystemStateTrait;

        let system_state = self.get_system_state()?;
        let summary = system_state.into_sui_system_state_summary();

        Ok(summary)
    }

    pub fn get_authenticator_state(
        &self,
    ) -> Result<Option<sui_types::authenticator_state::AuthenticatorStateInner>> {
        sui_types::authenticator_state::get_authenticator_state(self.inner())
            .map_err(StorageError::custom)
    }

    #[tracing::instrument(skip(self))]
    pub fn get_address_aliases(
        &self,
        address: sui_types::base_types::SuiAddress,
    ) -> Result<Option<sui_types::address_alias::AddressAliases>> {
        let object_id = sui_types::address_alias::address_aliases_object_id(address)
            .map_err(StorageError::custom)?;

        let Some(object) = self.inner.get_object(&object_id) else {
            return Ok(None);
        };

        let move_object = object
            .data
            .try_as_move()
            .ok_or_else(|| StorageError::custom("address aliases object is not a Move object"))?;

        bcs::from_bytes(move_object.contents())
            .map(Some)
            .map_err(StorageError::custom)
    }

    #[tracing::instrument(skip(self))]
    pub fn get_transaction(
        &self,
        digest: sui_sdk_types::Digest,
    ) -> crate::Result<(
        sui_types::transaction::TransactionData,
        Vec<sui_types::signature::GenericSignature>,
        sui_types::effects::TransactionEffects,
        Option<sui_types::effects::TransactionEvents>,
    )> {
        let transaction_digest = digest.into();

        let transaction = (*self
            .inner()
            .get_transaction(&transaction_digest)
            .ok_or(TransactionNotFoundError(digest))?)
        .clone()
        .into_inner();
        let effects = self
            .inner()
            .get_transaction_effects(&transaction_digest)
            .ok_or(TransactionNotFoundError(digest))?;
        let events = if effects.events_digest().is_some() {
            self.inner()
                .get_events(effects.transaction_digest())
                .ok_or(TransactionNotFoundError(digest))?
                .pipe(Some)
        } else {
            None
        };

        let transaction = transaction.into_data().into_inner();
        let signatures = transaction.tx_signatures;
        let transaction = transaction.intent_message.value;

        Ok((transaction, signatures, effects, events))
    }

    /// Fetch transaction reads using checkpoints supplied by the ledger index rows.
    pub fn multi_get_transaction_reads(
        &self,
        items: &[(sui_sdk_types::Digest, u64)],
    ) -> crate::Result<Vec<TransactionRead>> {
        let transaction_digests = items
            .iter()
            .map(|(digest, _)| (*digest).into())
            .collect::<Vec<TransactionDigest>>();
        let transactions = self.inner().multi_get_transactions(&transaction_digests);
        let effects = self
            .inner()
            .multi_get_transaction_effects(&transaction_digests);
        let events = self.inner().multi_get_events(&transaction_digests);
        let unchanged_loaded_runtime_objects = self
            .inner()
            .multi_get_unchanged_loaded_runtime_objects(&transaction_digests);
        let timestamps = dedup_checkpoint_timestamps(
            items.iter().map(|(_, checkpoint)| *checkpoint),
            |unique| {
                self.inner()
                    .multi_get_checkpoint_by_sequence_number(unique)
                    .into_iter()
                    .map(|checkpoint| checkpoint.map(|checkpoint| checkpoint.timestamp_ms))
                    .collect()
            },
        );

        let mut reads = Vec::with_capacity(items.len());
        for (
            ((((digest, checkpoint), _transaction_digest), transaction), (effects, events)),
            unchanged_loaded_runtime_objects,
        ) in items
            .iter()
            .copied()
            .zip_debug_eq(transaction_digests)
            .zip_debug_eq(transactions)
            .zip_debug_eq(effects.into_iter().zip_debug_eq(events))
            .zip_debug_eq(unchanged_loaded_runtime_objects)
        {
            let transaction = (*transaction.ok_or(TransactionNotFoundError(digest))?)
                .clone()
                .into_inner();
            let effects = effects.ok_or(TransactionNotFoundError(digest))?;
            let events = if effects.events_digest().is_some() {
                events.ok_or(TransactionNotFoundError(digest))?.pipe(Some)
            } else {
                None
            };

            let transaction = transaction.into_data().into_inner();
            let signatures = transaction.tx_signatures;
            let transaction = transaction.intent_message.value;
            let timestamp_ms = timestamps[&checkpoint];

            reads.push(TransactionRead {
                digest,
                transaction,
                signatures,
                effects,
                events,
                timestamp_ms,
                unchanged_loaded_runtime_objects,
            });
        }

        Ok(reads)
    }

    pub fn multi_get_events(
        &self,
        digests: &[TransactionDigest],
    ) -> Vec<Option<sui_types::effects::TransactionEvents>> {
        self.inner().multi_get_events(digests)
    }

    #[tracing::instrument(skip(self))]
    pub fn get_transaction_read(
        &self,
        digest: sui_sdk_types::Digest,
    ) -> crate::Result<TransactionRead> {
        let (transaction, signatures, effects, events) = self.get_transaction(digest)?;

        let checkpoint = self.inner().get_transaction_checkpoint(&(digest.into()));
        let timestamp_ms =
            checkpoint.and_then(|checkpoint| self.checkpoint_timestamp_ms(checkpoint));

        let unchanged_loaded_runtime_objects = self
            .inner()
            .get_unchanged_loaded_runtime_objects(&(digest.into()));

        Ok(TransactionRead {
            digest,
            transaction,
            signatures,
            effects,
            events,
            timestamp_ms,
            unchanged_loaded_runtime_objects,
        })
    }

    /// Timestamp of the checkpoint summary, if it is still in the store.
    fn checkpoint_timestamp_ms(&self, checkpoint: u64) -> Option<u64> {
        self.inner()
            .get_checkpoint_by_sequence_number(checkpoint)
            .map(|checkpoint| checkpoint.timestamp_ms)
    }

    pub fn lookup_address_balance(
        &self,
        owner: sui_types::base_types::SuiAddress,
        coin_type: move_core_types::language_storage::StructTag,
    ) -> Option<u64> {
        use sui_types::MoveTypeTagTraitGeneric;
        use sui_types::SUI_ACCUMULATOR_ROOT_OBJECT_ID;
        use sui_types::accumulator_root::AccumulatorKey;
        use sui_types::dynamic_field::DynamicFieldKey;

        let balance_type = sui_types::balance::Balance::type_tag(coin_type.into());

        let key = AccumulatorKey { owner };
        let key_type_tag = AccumulatorKey::get_type_tag(&[balance_type]);

        DynamicFieldKey(SUI_ACCUMULATOR_ROOT_OBJECT_ID, key, key_type_tag)
            .into_unbounded_id()
            .unwrap()
            .load_object(self.inner())
            .and_then(|o| o.load_value::<u128>().ok())
            .map(|balance| balance as u64)
    }

    // Return the lowest available checkpoint watermark for which the RPC service can return proper
    // responses for.
    pub fn get_lowest_available_checkpoint(&self) -> Result<u64, crate::RpcError> {
        // This is the lowest lowest_available_checkpoint from the checkpoint store
        let lowest_available_checkpoint = self.inner().get_lowest_available_checkpoint()?;
        // This is the lowest lowest_available_checkpoint from the perpetual store
        let lowest_available_checkpoint_objects =
            self.inner().get_lowest_available_checkpoint_objects()?;

        // Return the higher of the two for our lower watermark
        Ok(lowest_available_checkpoint.max(lowest_available_checkpoint_objects))
    }

    /// The upper bound for checkpoint-pinned reads ([`Self::get_object_version_at_checkpoint`]
    /// and `GetPackage`'s `at_checkpoint`): the highest checkpoint every rpc index has committed.
    ///
    /// Read it before the reads. It only grows, and the indexes only add data above it, so it
    /// stays valid for reads made after it was read. The lower bound is the opposite; see
    /// [`Self::at_checkpoint_lower_bound`].
    ///
    /// Fails as [`Self::require_rpc_index_history`] does, or with `UNAVAILABLE` (`NOT_READY`,
    /// cause `index_empty`) if the rpc indexes have not committed a checkpoint yet.
    pub fn at_checkpoint_upper_bound(&self) -> Result<AtCheckpointUpperBound, crate::RpcError> {
        let highest_indexed = self
            .require_rpc_index_history()?
            .get_highest_indexed_checkpoint_seq_number()
            .map_err(index_error)?
            .ok_or_else(index_empty)?;
        Ok(AtCheckpointUpperBound { highest_indexed })
    }

    /// The rpc indexes, for reads that need the history they record: checkpoint-pinned reads,
    /// and `max_version` reads, which on a pruned node check the version they find against the
    /// indexes (see [`RpcStateReader::get_object_lt_or_eq_version`]).
    ///
    /// `UNIMPLEMENTED` (`NOT_SERVED_HERE`, cause `no_rpc_indexes`) if the rpc indexes are
    /// disabled. `UNAVAILABLE` (`NOT_READY`, cause `restore_backfill`) while they are still
    /// backfilling history after a restore: until every history index reaches the restore
    /// checkpoint, a checkpoint-pinned read can be wrong at any checkpoint the indexes cover
    /// (restore of a pruned node), the highest indexed checkpoint lies far below the restored
    /// live state (restore with nothing pruned), and the version the indexes record at the end
    /// of a checkpoint can be a later one, which would refuse `max_version` reads of versions
    /// this node holds.
    pub fn require_rpc_index_history(&self) -> Result<&dyn RpcIndexes, crate::RpcError> {
        let indexes = self.inner().indexes().ok_or_else(indexes_disabled)?;
        if indexes.is_history_backfill_pending().map_err(index_error)? {
            return Err(not_ready(
                NotReadyCause::RestoreBackfill,
                "rpc index history is still backfilling after a restore",
            ));
        }
        Ok(indexes)
    }

    /// [`version_not_retained`] if this node does not keep object versions once they are replaced
    /// (see [`RpcStateReader::retains_object_version_history`]): reads that depend on an object's
    /// replaced versions would find them gone and answer `NotFound`. The refusal depends only on
    /// the node's configuration, so check it before anything that depends on the node's state.
    pub fn require_object_version_history(&self) -> Result<(), crate::RpcError> {
        if self.inner().retains_object_version_history() {
            return Ok(());
        }
        Err(version_not_retained())
    }

    /// The lower bound for checkpoint-pinned reads: the checkpoint just below the higher of
    /// [`RpcStateReader::get_lowest_available_checkpoint_objects`] and
    /// [`RpcStateReader::get_lowest_checkpoint_with_index_history`]. The lowest available
    /// checkpoint's input objects are available, and they are the object state at the end of the
    /// checkpoint before: pruning through a checkpoint deletes only the object versions and index
    /// rows replaced at or before it. Likewise, index rows loaded without history hold the state
    /// at the end of the checkpoint before the first one with index history.
    ///
    /// Read it after the reads, and answer every read at a checkpoint below it as pruned,
    /// whatever the read returned. Pruning can raise the floor while the reads run, and a read
    /// below the new floor may have seen pruned data. Pruning raises the floor no later than it
    /// deletes data (the rpc-store commits its retractions and floor before the object versions
    /// are deleted), only deletes data that reads below the new floor need, and never lowers the
    /// floor, so a read at a checkpoint this bound accepts saw no pruned data.
    pub fn at_checkpoint_lower_bound(&self) -> Result<AtCheckpointLowerBound, crate::RpcError> {
        let lowest_available_objects = self.inner().get_lowest_available_checkpoint_objects()?;
        let lowest_with_index_history = self.inner().get_lowest_checkpoint_with_index_history()?;
        Ok(AtCheckpointLowerBound {
            lowest_available: lowest_available_objects.max(lowest_with_index_history),
        })
    }

    /// The version the rpc index records for `object_id` at the end of `checkpoint`: its newest
    /// version written at or before `checkpoint`, or, if that change deleted or wrapped it, the
    /// version the index records for the removal. For a removal with V1 effects that is
    /// `TransactionEffectsAPI::lamport_version`, which can be below the tombstone's version in
    /// the object store, though no version of the object lies between the two. Every live version
    /// above this one was written after `checkpoint`. `None` if the object did not exist yet, or
    /// if it was deleted or wrapped in a checkpoint this node pruned, whose pruning removes every
    /// index row of the object.
    /// `OutOfRange` (`ABOVE_LATEST_AVAILABLE`) if `checkpoint` is above `upper_bound`; check the
    /// lower bound after the read with [`Self::at_checkpoint_lower_bound`].
    pub fn get_object_version_at_checkpoint(
        &self,
        object_id: ObjectID,
        checkpoint: u64,
        upper_bound: &AtCheckpointUpperBound,
    ) -> Result<Option<SequenceNumber>, crate::RpcError> {
        upper_bound.check(checkpoint)?;

        let indexes = self.inner().indexes().ok_or_else(indexes_disabled)?;
        indexes
            .get_object_version_at_checkpoint(object_id, checkpoint)
            .map_err(index_error)
    }
}

/// See `StateReader::at_checkpoint_upper_bound`. Read once per request so that a batch checks
/// every item against the same bound. Other implementors of the rpc services build it with
/// [`Self::new`] from the height they serve (e.g. sui-kv-rpc's served height), so every backend
/// applies the same check.
#[derive(Clone, Copy, Debug)]
pub struct AtCheckpointUpperBound {
    /// The highest checkpoint every rpc index has committed.
    highest_indexed: u64,
}

impl AtCheckpointUpperBound {
    /// The bound of a backend whose indexes have all committed `highest_indexed`.
    pub fn new(highest_indexed: u64) -> Self {
        Self { highest_indexed }
    }

    /// The highest checkpoint every rpc index has committed.
    pub fn highest_indexed(&self) -> u64 {
        self.highest_indexed
    }

    /// `OutOfRange` (`ABOVE_LATEST_AVAILABLE`, for the request field `at_checkpoint`) if
    /// `checkpoint` is above the bound: the indexes may not have caught up to it, so an answer
    /// could be wrong.
    pub fn check(&self, checkpoint: u64) -> Result<(), crate::RpcError> {
        if checkpoint > self.highest_indexed {
            return Err(above_latest_available(
                "at_checkpoint",
                checkpoint,
                self.highest_indexed.saturating_add(1),
            ));
        }
        Ok(())
    }

    /// `OutOfRange` (`ABOVE_LATEST_AVAILABLE`, for a cursor) if a cursor recording `checkpoint`
    /// names a position above the bound, which the indexes have not caught up to.
    pub fn check_cursor(&self, checkpoint: u64) -> Result<(), crate::RpcError> {
        if checkpoint > self.highest_indexed {
            return Err(above_latest_available(
                "cursor",
                checkpoint,
                self.highest_indexed.saturating_add(1),
            ));
        }
        Ok(())
    }

    /// The error for a cursor or page token naming a position the indexes have not reached whose
    /// checkpoint is not known, such as a version this backend has no row for: `OutOfRange` with
    /// an `ABOVE_LATEST_AVAILABLE` [`ErrorInfo`](crate::proto::google::rpc::ErrorInfo) for the
    /// bound "cursor", placing the cursor at the lowest checkpoint it can be at, the first one
    /// above the bound.
    pub fn unindexed_cursor_error(&self) -> crate::RpcError {
        let first_unindexed = self.highest_indexed.saturating_add(1);
        above_latest_available("cursor", first_unindexed, first_unindexed)
    }
}

/// See `StateReader::at_checkpoint_lower_bound`.
#[derive(Clone, Copy, Debug)]
pub struct AtCheckpointLowerBound {
    /// The lowest checkpoint whose input objects are available and covered by the rpc indexes'
    /// history. The object state at the end of the checkpoint before it is intact.
    lowest_available: u64,
}

impl AtCheckpointLowerBound {
    /// The bound of a node whose lowest available checkpoint, for object data and index history
    /// alike, is `lowest_available`.
    #[cfg(test)]
    pub(crate) fn new(lowest_available: u64) -> Self {
        Self { lowest_available }
    }

    /// `OutOfRange` (`BELOW_EARLIEST_AVAILABLE`) if `checkpoint` is below the bound: its history
    /// may have been pruned, so an answer could be wrong.
    pub fn check(&self, checkpoint: u64) -> Result<(), crate::RpcError> {
        if checkpoint < self.lowest_intact() {
            return Err(self.pruned());
        }
        Ok(())
    }

    /// `OutOfRange` (`BELOW_EARLIEST_AVAILABLE`) for data this node has pruned, such as a
    /// replaced version of an object named by its version rather than a checkpoint.
    pub fn pruned(&self) -> crate::RpcError {
        below_serving_floor(self.lowest_intact())
    }

    /// The lowest checkpoint whose object state is intact, if history below it is gone: object
    /// versions replaced at or before its end are pruned, or the indexes never had them. `None`
    /// when the history is complete from genesis.
    pub fn pruned_floor(&self) -> Option<u64> {
        self.lowest_available.checked_sub(1)
    }

    /// The lowest checkpoint whose object state is intact: the one just below
    /// `lowest_available`, or 0.
    pub(crate) fn lowest_intact(&self) -> u64 {
        self.lowest_available.saturating_sub(1)
    }
}

/// The `cause` of a `NOT_SERVED_HERE` refusal: why this node does not serve a request. The
/// same request to the same node always fails the same way, so clients do not retry it there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NotServedHereCause {
    /// The node runs without rpc indexes.
    NoRpcIndexes,
    /// A kv-rpc `enable-*` flag the request needs is off.
    DisabledByConfig,
    /// The node's live state includes data the network has not certified yet, and the request
    /// asks for certified data: a validator's live-state read at the `certified` finality level.
    UncertifiedLiveState,
}

impl NotServedHereCause {
    /// The value of the refusal's `cause` metadata.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NoRpcIndexes => "no_rpc_indexes",
            Self::DisabledByConfig => "disabled_by_config",
            Self::UncertifiedLiveState => "uncertified_live_state",
        }
    }
}

/// The `cause` of a `NOT_READY` refusal: the temporary state that keeps this node from serving a
/// request it will serve once the state clears.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NotReadyCause {
    /// The server has not yet established a height to serve requests at (fullnode: before its
    /// first published heights; kv-rpc: before its first served height).
    Starting,
    /// The rpc indexes have not committed a checkpoint yet.
    IndexEmpty,
    /// The rpc indexes are still backfilling history after a restore from a snapshot.
    RestoreBackfill,
    /// The rpc indexes have not yet reached data this node's live state already holds.
    HistoryCatchingUp,
    /// The requested checkpoint is within the configured retained range for state reads, but this
    /// replica does not hold it yet (for example while refilling after a restart).
    CheckpointUnavailable,
    /// Pruning has passed data a read needs: an indexed object version could not be loaded
    /// during a checkpoint-pinned state read, or the record that places the transaction that
    /// wrote an exact version is pruned while the lowest available checkpoint is above the
    /// height the request was admitted at. A retry is admitted at a later height.
    PruningRace,
}

impl NotReadyCause {
    /// The value of the refusal's `cause` metadata.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::IndexEmpty => "index_empty",
            Self::RestoreBackfill => "restore_backfill",
            Self::HistoryCatchingUp => "history_catching_up",
            Self::CheckpointUnavailable => "checkpoint_unavailable",
            Self::PruningRace => "pruning_race",
        }
    }
}

/// A refusal for a request this node is not set up for: `Unimplemented` with a `NOT_SERVED_HERE`
/// [`ErrorInfo`](crate::proto::google::rpc::ErrorInfo) whose `cause` metadata is `cause`.
pub fn not_served_here(cause: NotServedHereCause, message: impl Into<String>) -> crate::RpcError {
    refusal(
        tonic::Code::Unimplemented,
        ErrorReason::NotServedHere,
        cause.as_str(),
        message,
    )
}

/// A refusal for a request this node cannot serve now but will: `Unavailable` with a `NOT_READY`
/// [`ErrorInfo`](crate::proto::google::rpc::ErrorInfo) whose `cause` metadata is `cause`.
pub fn not_ready(cause: NotReadyCause, message: impl Into<String>) -> crate::RpcError {
    refusal(
        tonic::Code::Unavailable,
        ErrorReason::NotReady,
        cause.as_str(),
        message,
    )
}

fn refusal(
    code: tonic::Code,
    reason: ErrorReason,
    cause: &str,
    message: impl Into<String>,
) -> crate::RpcError {
    let error_info = ledger_error_info(reason, [("cause", cause.to_owned())]);
    crate::RpcError::new(code, message)
        .with_details(ErrorDetails::new().with_error_info(error_info))
}

/// [`not_served_here`] with cause `no_rpc_indexes`: this node runs without rpc indexes, so reads
/// that need them cannot be answered.
pub(crate) fn indexes_disabled() -> crate::RpcError {
    not_served_here(NotServedHereCause::NoRpcIndexes, "rpc indexes are disabled")
}

/// The refusal for a read of an object version that this node, which keeps only each object's
/// latest version, deleted when a later version replaced it: `OutOfRange` with a
/// `VERSION_NOT_RETAINED` [`ErrorInfo`](crate::proto::google::rpc::ErrorInfo) and no metadata.
/// The same request fails the same way on this node; a node that keeps object version history
/// may serve it.
pub(crate) fn version_not_retained() -> crate::RpcError {
    crate::RpcError::new(
        tonic::Code::OutOfRange,
        "this node keeps only the latest version of each object, so it cannot answer reads of \
         earlier versions",
    )
    .with_details(
        ErrorDetails::new().with_error_info(ledger_error_info(ErrorReason::VersionNotRetained, [])),
    )
}

/// [`not_ready`] with cause `index_empty`: the rpc indexes have not committed a checkpoint yet.
pub(crate) fn index_empty() -> crate::RpcError {
    not_ready(NotReadyCause::IndexEmpty, "rpc index is empty")
}

fn index_error(error: StorageError) -> crate::RpcError {
    crate::RpcError::new(tonic::Code::Internal, error.to_string())
}

fn dedup_checkpoint_timestamps(
    checkpoints: impl IntoIterator<Item = u64>,
    fetch: impl FnOnce(&[u64]) -> Vec<Option<u64>>,
) -> HashMap<u64, Option<u64>> {
    let unique_checkpoints = checkpoints
        .into_iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    if unique_checkpoints.is_empty() {
        return HashMap::new();
    }

    let timestamps = fetch(&unique_checkpoints);
    unique_checkpoints
        .into_iter()
        .zip_debug_eq(timestamps)
        .collect()
}

#[derive(Debug)]
pub struct TransactionRead {
    pub digest: sui_sdk_types::Digest,
    pub transaction: sui_types::transaction::TransactionData,
    pub signatures: Vec<sui_types::signature::GenericSignature>,
    pub effects: sui_types::effects::TransactionEffects,
    pub events: Option<sui_types::effects::TransactionEvents>,
    pub timestamp_ms: Option<u64>,
    pub unchanged_loaded_runtime_objects: Option<Vec<ObjectKey>>,
}

#[derive(Debug)]
pub struct TransactionNotFoundError(pub sui_sdk_types::Digest);

impl std::fmt::Display for TransactionNotFoundError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Transaction {} not found", self.0)
    }
}

impl std::error::Error for TransactionNotFoundError {}

impl From<TransactionNotFoundError> for crate::RpcError {
    fn from(value: TransactionNotFoundError) -> Self {
        Self::new(tonic::Code::NotFound, value.to_string())
    }
}

/// The objects one response's Display renders read: each type's Display object, and every object
/// a template loads.
///
/// - [`Self::latest`] reads each object's newest version each time a render needs it. A response
///   that reads live state is stamped with the execution watermark, read after it, which covers
///   them.
/// - [`Self::for_response`] pins the reads to a checkpoint: the one an opted-in response is
///   stamped with, so the stamp covers its Display too. The newest version is used when the
///   transaction that wrote it is in a checkpoint at or below it; otherwise the object's version
///   comes from the rpc indexes, as `at_checkpoint` reads do. If the indexes
///   have not reached the pinned checkpoint but have reached the request's floor, the version is
///   read at the highest checkpoint they have committed, which reflects every checkpoint up to
///   the floor and nothing newer than the pinned one. The objects of one response can therefore
///   be read at different checkpoints between the floor and the pinned checkpoint. Pinned reads
///   read each object once per response while the reads fit in [`DISPLAY_READS_CACHE_BYTES`], so
///   every render in it sees the same version. On a node that has pruned object history below
///   the pinned checkpoint (the version is below the pruning floor, or the node keeps only each
///   object's newest entry), an object it cannot read as of that checkpoint is read at its newest
///   version instead, so a pruning node renders such Display at its newest version rather than
///   as of the stamp. An object the node cannot read for another reason (no rpc indexes, or the
///   indexes below the floor) fails the render that needs it, which carries the reason in its
///   `errors`, and not the request.
#[derive(Debug)]
pub(crate) struct DisplayReads {
    /// `None` for [`Self::latest`].
    pinned: Option<PinnedDisplayReads>,
}

/// The state of [`DisplayReads`] pinned to a checkpoint.
#[derive(Debug)]
struct PinnedDisplayReads {
    checkpoint: u64,
    /// The floor of the request the reads answer, at most `checkpoint`: the lowest checkpoint the
    /// reads fall back to while the rpc indexes have not reached `checkpoint`.
    floor: u64,
    cache: std::sync::Mutex<DisplayReadsCache>,
}

/// The reads one [`DisplayReads`] keeps, and the bytes they hold.
#[derive(Debug, Default)]
struct DisplayReadsCache {
    reads: HashMap<ObjectID, Result<Option<sui_types::object::Object>, String>>,
    bytes: usize,
}

impl DisplayReads {
    pub(crate) fn latest() -> Self {
        Self { pinned: None }
    }

    /// The reads of a response to a request the wait layer admitted, or did not (`None`): at
    /// the checkpoint the response is stamped with, falling back no lower than the request's
    /// floor, or the newest versions if it reads live state or is not stamped. Call it after the
    /// handler reports what the response reads.
    pub(crate) fn for_response(admitted: Option<&crate::monotonic_read::AdmittedFloor>) -> Self {
        match admitted.and_then(|admitted| Some((admitted.response.checkpoint()?, admitted.floor)))
        {
            Some((checkpoint, floor)) => Self::pinned(checkpoint, floor),
            None => Self::latest(),
        }
    }

    fn pinned(checkpoint: u64, floor: u64) -> Self {
        Self {
            pinned: Some(PinnedDisplayReads {
                checkpoint,
                floor,
                cache: Default::default(),
            }),
        }
    }

    /// Object `id`, as these reads see it. `Ok(None)` if it does not exist there.
    pub(crate) fn object(
        &self,
        state: &StateReader,
        id: ObjectID,
    ) -> Result<Option<sui_types::object::Object>, String> {
        let Some(pinned) = &self.pinned else {
            return Ok(state.inner().get_object(&id));
        };
        let mut cache = pinned.cache.lock().unwrap();
        if let Some(read) = cache.reads.get(&id) {
            return read.clone();
        }
        let checkpoint = pinned.checkpoint;
        let read = match object_at_checkpoint(state, id, checkpoint, pinned.floor) {
            Err(error)
                if error.has_reason(ErrorReason::BelowEarliestAvailable)
                    || error.has_reason(ErrorReason::VersionNotRetained) =>
            {
                Ok(state.inner().get_object(&id))
            }
            read => read.map_err(|e| {
                format!(
                    "object {id} cannot be read as of checkpoint {checkpoint} on this node: {e}"
                )
            }),
        };
        let size = DISPLAY_READ_ENTRY_BYTES
            + match &read {
                Ok(Some(object)) => object.object_size_for_gas_metering(),
                Ok(None) => 0,
                Err(error) => error.len(),
            };
        if cache.bytes + size <= DISPLAY_READS_CACHE_BYTES {
            cache.bytes += size;
            cache.reads.insert(id, read.clone());
        }
        read
    }
}

/// How many bytes one pinned [`DisplayReads`] keeps: [`DISPLAY_READ_ENTRY_BYTES`] per object,
/// plus the object's
/// [`Object::object_size_for_gas_metering`](sui_types::object::Object::object_size_for_gas_metering)
/// or the error's length. One stream shares the reads of a checkpoint and can render any number
/// of items, and one response can load any number of objects through its templates. Past the
/// budget, an object that is not kept is read again each time a render needs it.
///
/// A pinned read made again can fail where the first read succeeded: the node has pruned the
/// checkpoint since, or the node keeps no object version history and the object has changed
/// since. A read that fell back below the pinned checkpoint can, made again, return a version
/// the rpc indexes committed since, still no newer than the pinned checkpoint. The objects kept
/// before the budget ran out are rendered at one version throughout the response.
const DISPLAY_READS_CACHE_BYTES: usize = 16 << 20;

/// The bytes one entry of [`DisplayReads`] costs before its object or error: its key and its
/// slot in the map.
const DISPLAY_READ_ENTRY_BYTES: usize = std::mem::size_of::<ObjectID>()
    + std::mem::size_of::<Result<Option<sui_types::object::Object>, String>>();

/// Object `id` as of the end of `checkpoint`, for pinned [`DisplayReads`] of a request whose
/// floor is `floor`.
///
/// A request of a method group whose height can exceed the highest checkpoint every rpc index
/// has committed (GetTransaction, GetCheckpoint and exact-version GetObject wait on min(A, B))
/// is stamped above what the indexes can answer. If the indexes have reached `floor`, the
/// version they record at their highest checkpoint is read instead, which reflects every
/// checkpoint up to `floor` and nothing newer than `checkpoint`.
fn object_at_checkpoint(
    state: &StateReader,
    id: ObjectID,
    checkpoint: u64,
    floor: u64,
) -> Result<Option<sui_types::object::Object>, crate::RpcError> {
    let reader = state.inner();
    let newest = match reader.get_object(&id) {
        Some(object) => ObjectOrTombstone::Object(object),
        None => match reader.get_latest_object_or_tombstone(&id)? {
            // No version at all: the object never existed, or its removal was pruned. The lower
            // bound, read after the store, tells whether that removal can be above `checkpoint`.
            None => {
                state.at_checkpoint_lower_bound()?.check(checkpoint)?;
                return Ok(None);
            }
            Some(newest) => newest,
        },
    };
    let newest = match newest {
        ObjectOrTombstone::Object(object)
            if matches!(
                written_at_or_before(reader.as_ref(), &object.previous_transaction, checkpoint),
                Ok(true)
            ) =>
        {
            return Ok(Some(object));
        }
        newest => newest,
    };
    let upper_bound = state.at_checkpoint_upper_bound()?;
    let highest_indexed = upper_bound.highest_indexed();
    let indexed_checkpoint = if (floor..checkpoint).contains(&highest_indexed) {
        highest_indexed
    } else {
        checkpoint
    };
    let version = state.get_object_version_at_checkpoint(id, indexed_checkpoint, &upper_bound)?;
    let object = if reader.retains_object_version_history() {
        // A version the index names that the store does not hold as a live object is the
        // deletion or wrap it records: the lower bound below keeps every version at
        // `indexed_checkpoint`.
        Ok(version.and_then(|version| reader.get_object_by_key(&id, version)))
    } else {
        object_from_newest_entry(version, newest)
    };
    state
        .at_checkpoint_lower_bound()?
        .check(indexed_checkpoint)?;
    object
}

/// The object as of the end of a checkpoint on a node without object version history, which
/// keeps only each object's newest entry, live or a tombstone. `version_at_checkpoint` is the
/// version the rpc index records for the checkpoint, and `newest` is the newest entry.
///
/// `None` if the object did not exist at the checkpoint, or if the index names the removal that
/// `newest` records. The newest live object if the index names its version. Any other version is
/// refused as [`version_not_retained`], even while the store still holds it, so the answer does
/// not change as the node deletes replaced versions. A removal with V1 effects, which the index
/// can record below the tombstone's version, is refused the same way.
fn object_from_newest_entry(
    version_at_checkpoint: Option<SequenceNumber>,
    newest: ObjectOrTombstone,
) -> Result<Option<sui_types::object::Object>, crate::RpcError> {
    match (version_at_checkpoint, newest) {
        (None, _) => Ok(None),
        (Some(version), ObjectOrTombstone::Object(object)) if object.version() == version => {
            Ok(Some(object))
        }
        (Some(version), ObjectOrTombstone::Tombstone((_, removed, _))) if removed == version => {
            Ok(None)
        }
        (Some(_), _) => Err(version_not_retained()),
    }
}

/// Whether `transaction` is in a checkpoint at or below `checkpoint`. A transaction with no
/// checkpoint recorded is either one this node has executed in its current epoch, whose
/// checkpoint it has not finished executing (the epoch records the transaction before any of its
/// outputs is visible), so it is not; or one from an earlier epoch whose record was pruned. The
/// record is read again in the second case, so a transaction finalized in the last checkpoint of
/// an epoch that ended between the reads is placed by its checkpoint. A pruned record belongs to
/// a checkpoint below the lowest available checkpoint, which pruning raises in the same write as
/// it deletes the record; read after the record, it places the transaction at or below
/// `checkpoint` if it is at most `checkpoint + 1`. Above that, the node cannot tell until it
/// serves a later checkpoint, so the read is refused as [`NotReadyCause::PruningRace`], which a
/// retry admitted at a later height passes. A store that does not track its current epoch places
/// such a transaction at no checkpoint.
pub(crate) fn written_at_or_before(
    reader: &dyn RpcStateReader,
    transaction: &TransactionDigest,
    checkpoint: u64,
) -> Result<bool, crate::RpcError> {
    if let Some(written) = reader.get_transaction_checkpoint(transaction) {
        return Ok(written <= checkpoint);
    }
    match reader.executed_in_current_epoch(transaction) {
        Some((_, false)) => match reader.get_transaction_checkpoint(transaction) {
            Some(written) => Ok(written <= checkpoint),
            None => {
                let lowest_available = reader.get_lowest_available_checkpoint()?;
                if lowest_available <= checkpoint.saturating_add(1) {
                    Ok(true)
                } else {
                    Err(not_ready(
                        NotReadyCause::PruningRace,
                        format!(
                            "the checkpoint record of transaction {transaction} is pruned, and \
                             the lowest available checkpoint {lowest_available} is above \
                             checkpoint {checkpoint}; retry"
                        ),
                    ))
                }
            }
        },
        Some((_, true)) | None => Ok(false),
    }
}

pub struct DisplayStore<'s, S> {
    state: &'s StateReader,
    resolver: &'s SyncResolver<S>,
    reads: &'s DisplayReads,
}

impl<'s, S> DisplayStore<'s, S> {
    pub(crate) fn new(
        state: &'s StateReader,
        resolver: &'s SyncResolver<S>,
        reads: &'s DisplayReads,
    ) -> Self {
        Self {
            state,
            resolver,
            reads,
        }
    }
}

#[async_trait::async_trait]
impl<S: SyncPackageStore + Sync> sui_display::v2::Store for DisplayStore<'_, S> {
    async fn latest(
        &self,
        id: move_core_types::account_address::AccountAddress,
    ) -> anyhow::Result<Option<(move_core_types::annotated_value::MoveTypeLayout, Vec<u8>)>> {
        let Some(object) = self
            .reads
            .object(self.state, id.into())
            .map_err(anyhow::Error::msg)?
        else {
            return Ok(None);
        };

        let Some(move_object) = object.data.try_as_move() else {
            return Ok(None);
        };

        let object_type = move_object.type_().clone().into();

        let layout = self.resolver.datatype_layout(&object_type)?.into_layout();

        Ok(Some((layout, move_object.contents().to_vec())))
    }
}

/// Asserts `error` is `code` with exactly one [`ErrorInfo`](crate::proto::google::rpc::ErrorInfo):
/// `reason` in the [`ErrorReason::DOMAIN`] domain, whose only metadata is `cause`.
#[cfg(test)]
pub(crate) fn assert_refusal(
    error: crate::RpcError,
    code: tonic::Code,
    reason: ErrorReason,
    cause: &str,
) {
    assert_status_refusal(&error.into_status_proto(), code, reason, cause);
}

/// [`assert_refusal`] for a status already converted to its proto, such as a per-item error of a
/// batch response.
#[cfg(test)]
pub(crate) fn assert_status_refusal(
    status: &crate::proto::google::rpc::Status,
    code: tonic::Code,
    reason: ErrorReason,
    cause: &str,
) {
    use crate::proto::google::rpc::ErrorInfo;

    assert_eq!(status.code, code as i32, "{status:?}");
    let error_infos: Vec<ErrorInfo> = status
        .details
        .iter()
        .filter_map(|detail| detail.to_msg::<ErrorInfo>().ok())
        .collect();
    let [error_info] = error_infos.as_slice() else {
        panic!("expected exactly one ErrorInfo in {status:?}");
    };
    assert_eq!(error_info.reason, reason.as_str_name(), "{status:?}");
    assert_eq!(error_info.domain, ErrorReason::DOMAIN, "{status:?}");
    assert_eq!(
        error_info.metadata,
        [("cause".to_owned(), cause.to_owned())].into(),
        "{status:?}"
    );
}

/// [`assert_refusal`] for [`not_served_here`] with `cause`.
#[cfg(test)]
pub(crate) fn assert_not_served_here(error: crate::RpcError, cause: NotServedHereCause) {
    assert_status_not_served_here(&error.into_status_proto(), cause);
}

/// [`assert_not_served_here`] for a status already converted to its proto.
#[cfg(test)]
pub(crate) fn assert_status_not_served_here(
    status: &crate::proto::google::rpc::Status,
    cause: NotServedHereCause,
) {
    assert_status_refusal(
        status,
        tonic::Code::Unimplemented,
        ErrorReason::NotServedHere,
        cause.as_str(),
    );
}

/// Asserts `error` is [`version_not_retained`]: `OutOfRange` with exactly one
/// [`ErrorInfo`](crate::proto::google::rpc::ErrorInfo), `VERSION_NOT_RETAINED` in the
/// [`ErrorReason::DOMAIN`] domain, without metadata.
#[cfg(test)]
pub(crate) fn assert_version_not_retained(error: crate::RpcError) {
    use crate::proto::google::rpc::ErrorInfo;

    let status = error.into_status_proto();
    assert_eq!(status.code, tonic::Code::OutOfRange as i32, "{status:?}");
    let error_infos: Vec<ErrorInfo> = status
        .details
        .iter()
        .filter_map(|detail| detail.to_msg::<ErrorInfo>().ok())
        .collect();
    let [error_info] = error_infos.as_slice() else {
        panic!("expected exactly one ErrorInfo in {status:?}");
    };
    assert_eq!(
        error_info.reason,
        ErrorReason::VersionNotRetained.as_str_name(),
        "{status:?}"
    );
    assert_eq!(error_info.domain, ErrorReason::DOMAIN, "{status:?}");
    assert!(error_info.metadata.is_empty(), "{status:?}");
}

#[cfg(test)]
pub(crate) mod tests {
    use std::cell::Cell;

    use super::*;
    // Tests in other modules import the helpers from here.
    pub(crate) use super::assert_refusal;

    /// A transaction placed by its recorded checkpoint, one whose record was pruned in an
    /// earlier epoch, and one executing now in the current epoch: its outputs are visible before
    /// its effects and its checkpoint record are written, so a version it wrote is visible at no
    /// checkpoint yet. A pruned record places its transaction only at or above the checkpoint
    /// just below the lowest available one.
    #[test]
    fn written_at_or_before_tells_a_transaction_in_flight_from_a_pruned_one() {
        use sui_types::storage::ReadStore;

        let checkpoints = crate::stub_store::StubStore::two_checkpoints();
        let in_checkpoint_1 = *checkpoints[1].transactions[0].effects.transaction_digest();
        let mut store = crate::stub_store::StubStore::with_checkpoints(checkpoints);
        let pruned = TransactionDigest::new([1; 32]);
        let in_flight = TransactionDigest::new([2; 32]);
        store.current_epoch = Some((0, vec![in_checkpoint_1, in_flight]));

        assert!(!written_at_or_before(&store, &in_checkpoint_1, 0).unwrap());
        assert!(written_at_or_before(&store, &in_checkpoint_1, 1).unwrap());

        assert!(store.get_transaction_effects(&pruned).is_none());
        assert!(written_at_or_before(&store, &pruned, 0).unwrap());

        // Its effects are absent as well, as between writing its outputs and its effects.
        assert!(store.get_transaction_effects(&in_flight).is_none());
        assert!(!written_at_or_before(&store, &in_flight, u64::MAX).unwrap());

        // Pruned past the checkpoint after `checkpoint`, the record no longer places it.
        store.lowest_available_checkpoint = 5;
        assert_refusal(
            written_at_or_before(&store, &pruned, 3).unwrap_err(),
            tonic::Code::Unavailable,
            ErrorReason::NotReady,
            "pruning_race",
        );
        assert!(written_at_or_before(&store, &pruned, 4).unwrap());
        store.lowest_available_checkpoint = 0;

        // A store that does not track its current epoch places neither.
        store.current_epoch = None;
        assert!(!written_at_or_before(&store, &pruned, u64::MAX).unwrap());
        assert!(written_at_or_before(&store, &in_checkpoint_1, 1).unwrap());
    }

    /// Display reads pinned to a checkpoint use an object's newest version when the transaction
    /// that wrote it is at or below the checkpoint; otherwise they need the rpc indexes, and a
    /// node without them reports why it cannot read the object rather than its newest version.
    /// An object with no version at all does not exist at any checkpoint. Each object is read
    /// once per response.
    #[test]
    fn display_reads_pinned_to_a_checkpoint_never_return_a_newer_version() {
        let checkpoints = crate::stub_store::StubStore::two_checkpoints();
        let written_in_1 = *checkpoints[1].transactions[0].effects.transaction_digest();
        let mut store = crate::stub_store::StubStore::with_checkpoints(checkpoints);
        // The test builder leaves `previous_transaction` unset; the newest version of the object
        // checkpoint 1 mutates was written by checkpoint 1's transaction.
        let newest = store
            .objects
            .iter_mut()
            .max_by_key(|object| object.version())
            .unwrap();
        newest.previous_transaction = written_in_1;
        let mutated_in_1 = newest.clone();
        let id = mutated_in_1.id();
        let state = StateReader::new(Arc::new(store));

        let at_1 = DisplayReads::pinned(1, 1).object(&state, id).unwrap();
        assert_eq!(at_1.unwrap().version(), mutated_in_1.version());

        let at_0 = DisplayReads::pinned(0, 0);
        let error = at_0.object(&state, id).unwrap_err();
        assert!(error.contains("as of checkpoint 0"), "{error}");
        // Read again, the same answer.
        assert_eq!(at_0.object(&state, id).unwrap_err(), error);

        let never_existed = ObjectID::from_single_byte(0xEE);
        assert_eq!(at_0.object(&state, never_existed).unwrap(), None);
        assert_eq!(
            DisplayReads::latest()
                .object(&state, id)
                .unwrap()
                .unwrap()
                .version(),
            mutated_in_1.version()
        );
    }

    /// An object with no version at all reads as absent: at a checkpoint whose object state is
    /// intact, it does not exist there; below it, its removal may have been pruned, and the read
    /// falls back to the newest version, which does not exist either.
    #[test]
    fn display_reads_of_an_object_with_no_version_read_as_absent() {
        use crate::ledger_history::query_options::assert_below_serving_floor_error;

        let store = crate::stub_store::StubStore {
            lowest_available_checkpoint: 5,
            ..crate::stub_store::StubStore::new()
        };
        let state = StateReader::new(Arc::new(store));
        let never_existed = ObjectID::from_single_byte(0xEE);

        for checkpoint in [3, 4] {
            assert_eq!(
                DisplayReads::pinned(checkpoint, checkpoint)
                    .object(&state, never_existed)
                    .unwrap(),
                None
            );
        }
        assert_below_serving_floor_error(
            object_at_checkpoint(&state, never_existed, 3, 3).unwrap_err(),
            4,
        );
    }

    /// A response stamped above the highest checkpoint every rpc index has committed reads an
    /// object the indexes must place at that highest checkpoint, if it is at or above the
    /// request's floor, and refuses the read otherwise.
    #[test]
    fn display_reads_above_the_indexes_fall_back_to_them_down_to_the_floor() {
        use crate::ledger_history::query_options::assert_above_latest_available_error;
        use sui_rpc_store::schema::{object_version_by_checkpoint, objects};

        let dir = tempfile::tempdir().unwrap();
        let (db, schema) = sui_consistent_store::Db::open::<sui_rpc_store::RpcStoreSchema>(
            dir.path(),
            sui_consistent_store::DbOptions::default(),
        )
        .unwrap();
        let id = ObjectID::from_single_byte(0x42);
        let version = |version| {
            sui_types::object::Object::with_id_owner_version_for_testing(
                id,
                SequenceNumber::from_u64(version),
                sui_types::object::Owner::Immutable,
            )
        };
        // Version 1 written in checkpoint 3, version 2 in checkpoint 8; neither transaction is
        // recorded, so only the index places them.
        let mut batch = db.batch();
        for (checkpoint, object) in [(3, version(1)), (8, version(2))] {
            let key = objects::Key {
                id,
                version: object.version(),
            };
            batch
                .put(&schema.objects, &key, &objects::store(&object))
                .unwrap();
            let (key, value) =
                object_version_by_checkpoint::store(id, checkpoint, object.version());
            batch
                .put(&schema.object_version_by_checkpoint, &key, &value)
                .unwrap();
        }
        batch.commit().unwrap();
        commit_every_pipeline(&db, 5);
        let state = StateReader::new(Arc::new(sui_rpc_store::RpcStoreReader::new(
            db.clone(),
            Arc::new(schema),
        )));

        let read = |checkpoint, floor| object_at_checkpoint(&state, id, checkpoint, floor);
        assert_eq!(read(7, 4).unwrap().unwrap().version().value(), 1);
        assert_eq!(read(7, 5).unwrap().unwrap().version().value(), 1);
        assert_above_latest_available_error(read(7, 6).unwrap_err(), "at_checkpoint", 7, 6);
        assert_eq!(
            DisplayReads::pinned(7, 4)
                .object(&state, id)
                .unwrap()
                .unwrap()
                .version()
                .value(),
            1
        );
    }

    /// When pruning has passed the pinned checkpoint, an object whose version there can no
    /// longer be confirmed is read at its newest version, the same one for every render of the
    /// response.
    #[test]
    fn display_reads_below_the_pruning_floor_use_the_newest_version() {
        use sui_rpc_store::schema::{object_version_by_checkpoint, objects, pruning_watermark};

        let dir = tempfile::tempdir().unwrap();
        let (db, schema) = sui_consistent_store::Db::open::<sui_rpc_store::RpcStoreSchema>(
            dir.path(),
            sui_consistent_store::DbOptions::default(),
        )
        .unwrap();
        let id = ObjectID::from_single_byte(0x42);
        let version = |version| {
            sui_types::object::Object::with_id_owner_version_for_testing(
                id,
                SequenceNumber::from_u64(version),
                sui_types::object::Owner::Immutable,
            )
        };
        // Version 1 written in checkpoint 3, version 2 in checkpoint 8; object state is intact
        // from checkpoint 8 on.
        let mut batch = db.batch();
        for (checkpoint, object) in [(3, version(1)), (8, version(2))] {
            let key = objects::Key {
                id,
                version: object.version(),
            };
            batch
                .put(&schema.objects, &key, &objects::store(&object))
                .unwrap();
            let (key, value) =
                object_version_by_checkpoint::store(id, checkpoint, object.version());
            batch
                .put(&schema.object_version_by_checkpoint, &key, &value)
                .unwrap();
        }
        let (key, value) = pruning_watermark::store(&pruning_watermark::Watermarks {
            tx_seq_lo: 0,
            checkpoint_lo: 9,
        });
        batch.put(&schema.pruning_watermark, &key, &value).unwrap();
        batch.commit().unwrap();
        commit_every_pipeline(&db, 10);
        let state = StateReader::new(Arc::new(sui_rpc_store::RpcStoreReader::new(
            db.clone(),
            Arc::new(schema),
        )));

        object_at_checkpoint(&state, id, 7, 7).unwrap_err();
        let reads = DisplayReads::pinned(7, 7);
        for _ in 0..2 {
            let read = reads.object(&state, id).unwrap().unwrap();
            assert_eq!(read.version().value(), 2);
        }
    }

    /// On a node without object version history, a Display read pinned to a checkpoint is
    /// answered from the object's newest entry: the newest version if it was written at or
    /// below the checkpoint or the index names it, no object if the index names none or names
    /// the removal the tombstone records, and `VERSION_NOT_RETAINED` for any older version,
    /// rather than that the object does not exist.
    #[test]
    fn display_reads_without_version_history_answer_from_the_newest_entry() {
        let checkpoints = crate::stub_store::StubStore::two_checkpoints();
        let written_in_1 = *checkpoints[1].transactions[0].effects.transaction_digest();
        let mut store = crate::stub_store::StubStore {
            retains_object_version_history: false,
            ..crate::stub_store::StubStore::with_checkpoints(checkpoints)
        };
        let newest = store
            .objects
            .iter_mut()
            .max_by_key(|object| object.version())
            .unwrap();
        newest.previous_transaction = written_in_1;
        let mutated_in_1 = newest.clone();
        let id = mutated_in_1.id();
        let state = StateReader::new(Arc::new(store));
        let at_1 = DisplayReads::pinned(1, 1).object(&state, id).unwrap();
        assert_eq!(at_1.unwrap().version(), mutated_in_1.version());

        let version = |value| SequenceNumber::from_u64(value);
        let live = || {
            sui_types::object::Object::with_id_owner_version_for_testing(
                id,
                version(5),
                sui_types::object::Owner::Immutable,
            )
        };
        let tombstone = || {
            ObjectOrTombstone::Tombstone((
                id,
                version(5),
                sui_types::digests::ObjectDigest::OBJECT_DIGEST_DELETED,
            ))
        };

        // Created after the checkpoint, or removed in a pruned checkpoint.
        assert_eq!(
            object_from_newest_entry(None, ObjectOrTombstone::Object(live())).unwrap(),
            None
        );
        assert_eq!(object_from_newest_entry(None, tombstone()).unwrap(), None);
        assert_eq!(
            object_from_newest_entry(Some(version(5)), ObjectOrTombstone::Object(live()))
                .unwrap()
                .unwrap()
                .version(),
            version(5)
        );
        // Removed at or before the checkpoint.
        assert_eq!(
            object_from_newest_entry(Some(version(5)), tombstone()).unwrap(),
            None
        );
        // An older version, which the node deleted when the newest entry replaced it.
        assert_version_not_retained(
            object_from_newest_entry(Some(version(3)), ObjectOrTombstone::Object(live()))
                .unwrap_err(),
        );
        assert_version_not_retained(
            object_from_newest_entry(Some(version(3)), tombstone()).unwrap_err(),
        );
    }

    #[test]
    fn dedup_checkpoint_timestamps_fetches_sorted_unique_checkpoints_once() {
        let fetch_calls = Cell::new(0);
        let timestamps = dedup_checkpoint_timestamps([5, 5, 3, 5, 3], |checkpoints| {
            fetch_calls.set(fetch_calls.get() + 1);
            assert_eq!(checkpoints, &[3, 5]);
            vec![Some(300), Some(500)]
        });

        assert_eq!(fetch_calls.get(), 1);
        assert_eq!(timestamps.len(), 2);
        assert_eq!(timestamps[&3], Some(300));
        assert_eq!(timestamps[&5], Some(500));
    }

    #[test]
    fn dedup_checkpoint_timestamps_skips_fetch_for_empty_input() {
        let fetch_calls = Cell::new(0);
        let timestamps = dedup_checkpoint_timestamps([], |_| {
            fetch_calls.set(fetch_calls.get() + 1);
            Vec::new()
        });

        assert_eq!(fetch_calls.get(), 0);
        assert!(timestamps.is_empty());
    }

    #[test]
    fn dedup_checkpoint_timestamps_preserves_missing_summary() {
        let timestamps = dedup_checkpoint_timestamps([2, 1], |checkpoints| {
            assert_eq!(checkpoints, &[1, 2]);
            vec![None, Some(200)]
        });

        assert_eq!(timestamps[&1], None);
        assert_eq!(timestamps[&2], Some(200));
    }

    /// A [`StateReader`] over a fresh rpc-store that registers the embedded fullnode's pipelines.
    pub(crate) fn rpc_store_state_reader()
    -> (tempfile::TempDir, sui_consistent_store::Db, StateReader) {
        let dir = tempfile::tempdir().unwrap();
        let (db, schema) = sui_consistent_store::Db::open::<sui_rpc_store::RpcStoreSchema>(
            dir.path(),
            sui_consistent_store::DbOptions::default(),
        )
        .unwrap();
        let store = sui_rpc_store::RpcStoreReader::new(db.clone(), Arc::new(schema));
        (dir, db, StateReader::new(Arc::new(store)))
    }

    /// A [`StateReader`] over a fresh rpc-store whose pruning has made `lowest_available` its
    /// lowest available checkpoint, for checkpoint data and object versions alike.
    pub(crate) fn pruned_rpc_store_state_reader(
        lowest_available: u64,
    ) -> (tempfile::TempDir, sui_consistent_store::Db, StateReader) {
        use sui_rpc_store::schema::pruning_watermark;

        let dir = tempfile::tempdir().unwrap();
        let (db, schema) = sui_consistent_store::Db::open::<sui_rpc_store::RpcStoreSchema>(
            dir.path(),
            sui_consistent_store::DbOptions::default(),
        )
        .unwrap();
        let (key, value) = pruning_watermark::store(&pruning_watermark::Watermarks {
            tx_seq_lo: 0,
            checkpoint_lo: lowest_available,
        });
        let mut batch = db.batch();
        batch.put(&schema.pruning_watermark, &key, &value).unwrap();
        batch.commit().unwrap();
        let store = sui_rpc_store::RpcStoreReader::new(db.clone(), Arc::new(schema));
        (dir, db, StateReader::new(Arc::new(store)))
    }

    /// Commits `checkpoint` as the watermark of every pipeline the store registers.
    pub(crate) fn commit_every_pipeline(db: &sui_consistent_store::Db, checkpoint: u64) {
        let framework = sui_consistent_store::FrameworkSchema::new(db.clone());
        let mut batch = db.batch();
        for name in sui_rpc_store::LIVE_COHORT
            .iter()
            .chain(sui_rpc_store::HISTORY_COHORT)
        {
            batch
                .put(
                    &framework.watermarks,
                    &sui_consistent_store::PipelineTaskKey::new(*name),
                    &sui_consistent_store::Watermark::for_checkpoint(checkpoint),
                )
                .unwrap();
        }
        batch.commit().unwrap();
    }

    /// Records `state` as the restore state of each of `pipelines`.
    pub(crate) fn record_restore_state(
        db: &sui_consistent_store::Db,
        pipelines: &[&str],
        state: sui_consistent_store::restore_state::State,
    ) {
        let framework = sui_consistent_store::FrameworkSchema::new(db.clone());
        let mut batch = db.batch();
        for name in pipelines {
            batch
                .put(
                    &framework.restore,
                    &sui_consistent_store::PipelineTaskKey::new(*name),
                    &sui_consistent_store::RestoreState {
                        state: Some(state.clone()),
                    },
                )
                .unwrap();
        }
        batch.commit().unwrap();
    }

    /// Checkpoint-pinned reads are refused as not ready while the indexes are empty and while a
    /// restore that loaded history floor rows is pending, both before the restore completes and
    /// after, until the backfill commits the restore checkpoint; then the bound is the indexed tip.
    #[test]
    fn upper_bound_waits_for_index_and_restore_backfill() {
        use sui_consistent_store::restore_state;

        let (_dir, db, reader) = rpc_store_state_reader();
        assert_refusal(
            reader.at_checkpoint_upper_bound().unwrap_err(),
            tonic::Code::Unavailable,
            ErrorReason::NotReady,
            "index_empty",
        );

        commit_every_pipeline(&db, 10);
        record_restore_state(
            &db,
            &["object_version_by_checkpoint"],
            restore_state::State::InProgress(restore_state::InProgress::default()),
        );
        assert_refusal(
            reader.at_checkpoint_upper_bound().unwrap_err(),
            tonic::Code::Unavailable,
            ErrorReason::NotReady,
            "restore_backfill",
        );

        record_restore_state(
            &db,
            &["object_version_by_checkpoint"],
            restore_state::State::Complete(restore_state::Complete { restored_at: 20 }),
        );
        assert_refusal(
            reader.at_checkpoint_upper_bound().unwrap_err(),
            tonic::Code::Unavailable,
            ErrorReason::NotReady,
            "restore_backfill",
        );

        commit_every_pipeline(&db, 20);
        let bound = reader.at_checkpoint_upper_bound().unwrap();
        assert_eq!(bound.highest_indexed(), 20);
        bound.check(20).unwrap();
        bound.check(21).unwrap_err();
    }

    /// After a restore of the live cohort alone, the history cohort backfills from genesis with no
    /// restore rows of its own; checkpoint-pinned reads wait until it reaches the restore target
    /// rather than answer at the backfill's height.
    #[test]
    fn upper_bound_waits_for_history_backfill_after_live_only_restore() {
        use sui_consistent_store::restore_state;

        let (_dir, db, reader) = rpc_store_state_reader();
        record_restore_state(
            &db,
            sui_rpc_store::LIVE_COHORT,
            restore_state::State::Complete(restore_state::Complete { restored_at: 20 }),
        );
        commit_every_pipeline(&db, 10);
        assert_refusal(
            reader.at_checkpoint_upper_bound().unwrap_err(),
            tonic::Code::Unavailable,
            ErrorReason::NotReady,
            "restore_backfill",
        );

        commit_every_pipeline(&db, 20);
        assert_eq!(
            reader
                .at_checkpoint_upper_bound()
                .unwrap()
                .highest_indexed(),
            20
        );
    }

    /// The lowest available checkpoint's input objects are available, so the state at the end of
    /// the checkpoint before it is served, and only history below that one is pruned.
    #[test]
    fn lower_bound_serves_the_checkpoint_before_the_lowest_available() {
        use crate::ledger_history::query_options::assert_below_serving_floor_error;

        let unpruned = AtCheckpointLowerBound::new(0);
        unpruned.check(0).unwrap();
        assert_eq!(unpruned.pruned_floor(), None);

        let genesis_pruned = AtCheckpointLowerBound::new(1);
        genesis_pruned.check(0).unwrap();
        assert_eq!(genesis_pruned.pruned_floor(), Some(0));

        let pruned = AtCheckpointLowerBound::new(10);
        pruned.check(9).unwrap();
        assert_below_serving_floor_error(pruned.check(8).unwrap_err(), 9);
        assert_below_serving_floor_error(pruned.pruned(), 9);
        assert_eq!(pruned.pruned_floor(), Some(9));
    }
}
