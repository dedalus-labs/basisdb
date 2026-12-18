//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Storage selection is independent of the durability of the Raft journal.

use std::path::{Path, PathBuf};

use crate::NodeConfig;
use crate::command::KvState;
use crate::range::RangeId;
use crate::snapshot::SnapshotError;

/// How the replica materializes its committed key history.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum Backend {
    /// Sorted runs on this node's own volume. Snapshots carry the files.
    #[default]
    Disk,
    /// Sorted runs on a dedicated, cluster-wide mount. Snapshots carry a digest.
    Shared(PathBuf),
    /// Resident versions with the same durable Raft log and full snapshot images.
    Memory,
}

impl Backend {
    /// Both disk layouts store a manifest reference in the Raft image.
    pub(crate) fn check_image(&self, state: &KvState) -> Result<(), SnapshotError> {
        match (self, state.snapshot_runs) {
            (Self::Disk | Self::Shared(_), Some(_)) | (Self::Memory, None) => Ok(()),
            _ => Err(SnapshotError::StoreMismatch),
        }
    }

    pub(crate) fn is_local(&self) -> bool {
        matches!(self, Self::Disk)
    }
}

impl NodeConfig {
    /// Local `data_dir` has already been narrowed by `for_range`. The shared
    /// mount instead serves all ranges and must preserve its existing layout.
    pub(crate) fn run_directory(&self, range: RangeId) -> Option<PathBuf> {
        match &self.backend {
            Backend::Disk => Some(Path::new(self.storage.data_dir.as_str()).join("runs")),
            Backend::Shared(root) => Some(root.join("ranges").join(range.to_string())),
            Backend::Memory => None,
        }
    }
}
