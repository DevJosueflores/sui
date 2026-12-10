// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! The checkpoint an opted-in answer is stamped with in `x-sui-checkpoint-height`.
//!
//! An opted-in answer reflects every checkpoint up to the request's floor and contains nothing
//! newer than its stamp H, so a client that raises its floor to H never reads older data later.
//! The wait layer admits a request at its method group's height, and the handler reports what
//! else its answer read:
//!
//! - Reads bounded by the admitted height leave H at it. Ledger reads at a checkpoint the
//!   request names (`at_checkpoint`) are among them: they refuse a checkpoint above the
//!   admitted height.
//! - A `StateService` read pinned to an index snapshot (`at_checkpoint`, a page token's
//!   snapshot, or the newest snapshot) raises H to the snapshot's checkpoint
//!   ([`ResponseHeight::served_at`]), and so does a `ListObjectVersions` listing on a node that
//!   prunes object versions, to the checkpoint every rpc index has committed.
//! - A read of live state, which cannot be bounded by a checkpoint, stamps the later of the
//!   execution watermark, which the wait layer reads after the handler returns, and the highest
//!   checkpoint the answer served data at ([`ResponseHeight::read_live_state`]). At an epoch's
//!   last checkpoint, the stamp is the next checkpoint. The wait layer marks the answers of
//!   methods that always read live state when it admits their requests.
//!
//! The handler shares the state with the wait layer through the request's extensions, so a
//! handler's error answers (`NOT_FOUND`) are stamped the same way as its `OK` answers.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

/// The checkpoint an opted-in answer is stamped with. Cloning shares the state.
#[derive(Clone, Debug)]
pub(crate) struct ResponseHeight(Arc<ResponseHeightState>);

#[derive(Debug)]
struct ResponseHeightState {
    /// The method group's height when the wait layer admitted the request.
    admitted: u64,
    /// The highest checkpoint the answer served data at, at least `admitted`.
    served: AtomicU64,
    /// Whether the answer read live state.
    reads_live_state: AtomicBool,
}

impl ResponseHeight {
    pub(crate) fn new(admitted: u64) -> Self {
        Self(Arc::new(ResponseHeightState {
            admitted,
            served: AtomicU64::new(admitted),
            reads_live_state: AtomicBool::new(false),
        }))
    }

    /// The method group's height when the request was admitted. Reads that depend on a height
    /// (the latest checkpoint, whether a transaction or an object version is visible, the upper
    /// bound of a listing or of a requested checkpoint) use it.
    pub(crate) fn admitted(&self) -> u64 {
        self.0.admitted
    }

    /// The answer serves data as of `checkpoint`: its stamp is at least `checkpoint`.
    pub(crate) fn served_at(&self, checkpoint: u64) {
        self.0.served.fetch_max(checkpoint, Ordering::SeqCst);
    }

    /// The answer reads live state: it is stamped with the later of [`Self::served`] and the
    /// execution watermark read after the handler returns.
    pub(crate) fn read_live_state(&self) {
        self.0.reads_live_state.store(true, Ordering::SeqCst);
    }

    /// The checkpoint the answer is stamped with when it reads no live state: the admitted
    /// height, or the highest checkpoint it served data at. `None` once the answer reads live
    /// state. Display renders pin to it (see [`crate::reader::DisplayReads`]), so call
    /// [`Self::served_at`] and [`Self::read_live_state`] before rendering.
    pub(crate) fn checkpoint(&self) -> Option<u64> {
        (!self.0.reads_live_state.load(Ordering::SeqCst)).then(|| self.served())
    }

    /// The highest checkpoint the answer served data at, at least the admitted height. An answer
    /// that also reads live state is stamped with the later of this and the execution watermark.
    pub(crate) fn served(&self) -> u64 {
        self.0.served.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stamp_is_the_admitted_height_unless_the_answer_reads_more() {
        let height = ResponseHeight::new(10);
        assert_eq!(height.checkpoint(), Some(10));

        // A checkpoint below the admitted height leaves the stamp at it.
        height.served_at(7);
        assert_eq!(height.checkpoint(), Some(10));
        // The highest checkpoint served raises it.
        height.served_at(12);
        height.served_at(11);
        assert_eq!(height.checkpoint(), Some(12));

        // Once the answer reads live state, nothing pins to a checkpoint any more, and the
        // served checkpoint stays a lower bound of the stamp.
        height.read_live_state();
        assert_eq!(height.checkpoint(), None);
        assert_eq!(height.served(), 12);
    }
}
