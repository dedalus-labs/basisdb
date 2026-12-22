//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The snapshot file, and snapshots a peer sends (dissertation chapter 5).

use std::path::{Path, PathBuf};
use std::sync::Mutex as StdMutex;
use std::sync::atomic::Ordering;

use dedalus_raft::LogIndex;
use dedalus_raft::raft::Message;

use super::identity::lock_std;
use super::inputs::{Input, Received};
use super::{RaftRuntime, RuntimeError};
use crate::snapshot;
use crate::store::sync_dir;

/// The snapshot file and the index it covers. The image writer and the Ready loop both put
/// files in place, and the lock is held only for the rename, so an older image never replaces
/// a newer snapshot.
pub(super) struct SnapshotFile {
    pub(super) dir: PathBuf,
    pub(super) gc: Option<super::snapshot_gc::SnapshotGc>,
    index: StdMutex<LogIndex>,
}

impl SnapshotFile {
    pub(super) fn new(dir: PathBuf, index: LogIndex) -> Self {
        Self { dir, index: StdMutex::new(index), gc: None }
    }

    /// Rename the synced snapshot `file` through `index` into place unless a newer one is
    /// there, then sync the directory so the rename survives a crash.
    pub(super) fn place(&self, file: &Path, index: LogIndex) -> Result<(), RuntimeError> {
        {
            let mut current = lock_std(&self.index);
            if *current >= index {
                return Ok(());
            }
            let digest = if let Some(gc) = &self.gc {
                let digest = super::snapshot_gc::SnapshotGc::digest(file)?
                    .ok_or(snapshot::SnapshotError::StoreMismatch)?;
                let previous =
                    super::snapshot_gc::SnapshotGc::digest(&snapshot::current_path(&self.dir))?;
                gc.protect(previous, digest)?;
                Some(digest)
            } else {
                None
            };
            snapshot::place(&self.dir, file)?;
            sync_dir(&self.dir).map_err(snapshot::SnapshotError::Io)?;
            if let (Some(gc), Some(digest)) = (&self.gc, digest) {
                gc.protect(None, digest)?;
            }
            *current = index;
        }
        sync_dir(&self.dir).map_err(snapshot::SnapshotError::Io)?;
        Ok(())
    }
}

impl RaftRuntime {
    pub(crate) fn snapshot_gc(&self) -> Option<super::snapshot_gc::SnapshotGc> {
        self.snapshot.gc.clone()
    }

    /// Decode the received file and hand it to the Ready loop with the request. Raft decides
    /// whether to install it (Figure 5.3 step 8: reset the state machine from the snapshot).
    pub(crate) async fn install_snapshot(
        &self,
        message: Message,
        incoming: snapshot::Incoming,
        bundle: Option<snapshot::Bundle>,
        hold: Option<fs_err::File>,
    ) -> Result<(), RuntimeError> {
        if self.failed() {
            return Err(RuntimeError::Failed);
        }
        let gc = self.snapshot.gc.clone();
        let staged = hold.is_some();
        let hold = match hold {
            Some(hold) => Some(hold),
            None => super::snapshot_gc::SnapshotGc::acquire(gc.clone()).await?,
        };
        // Keep the file and GC hold alive even if the RPC is cancelled during extraction.
        let (incoming, state) = tokio::task::spawn_blocking(move || {
            let local = gc.as_ref().and_then(super::snapshot_gc::SnapshotGc::local_directory);
            let mut state = match (local, bundle, staged) {
                (Some(root), Some(bundle), false) => bundle.extract(incoming.path(), root)?,
                (None, None, false) | (Some(_), None, true) => {
                    snapshot::read_file(incoming.path())?.1
                }
                _ => return Err(snapshot::SnapshotError::StoreMismatch),
            };
            state.snapshot_hold = hold.map(std::sync::Arc::new);
            Ok((incoming, state))
        })
        .await
        .map_err(|_| RuntimeError::WorkerPanicked)??;
        self.config.backend.check_image(&state)?;
        self.send(Input::Install(Box::new(Received { message, state, file: incoming })))
    }

    /// A file for one snapshot receive.
    pub(crate) fn incoming(&self, dir: &Path) -> snapshot::Incoming {
        snapshot::Incoming::new(dir, self.next_rx.fetch_add(1, Ordering::Relaxed))
    }
}
