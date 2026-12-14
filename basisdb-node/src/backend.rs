//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Storage selection is independent of the durability of the Raft journal.

use std::io::{self, Write};
use std::path::{Path, PathBuf};

use thiserror::Error;

use crate::NodeConfig;
use crate::command::KvState;
use crate::config::RANGES_DIR;
use crate::range::RangeId;
use crate::snapshot::SnapshotError;
use crate::store::sync_dir;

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
    fn name(&self) -> &'static str {
        match self {
            Self::Disk => "disk",
            Self::Shared(_) => "shared",
            Self::Memory => "memory",
        }
    }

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
    /// Pin the format before the first WAL write, even on a node that has
    /// never checkpointed. A pre-existing WAL alone cannot identify its format.
    pub(crate) fn bind_backend(
        &self,
        ids: impl Iterator<Item = RangeId>,
    ) -> Result<(), BackendError> {
        let home = Path::new(self.storage.data_dir.as_str());
        let path = home.join("backend");
        let requested = self.backend.name();
        match fs_err::read_to_string(&path) {
            Ok(recorded) if recorded == requested => return Ok(()),
            Ok(recorded) => return Err(BackendError::Mismatch { path, recorded, requested }),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        if home.join(RANGES_DIR).try_exists()? {
            // Older nodes have no marker. Never reinterpret the old default
            // as local runs. An explicit legacy backend must match every image.
            if self.backend.is_local() {
                return Err(BackendError::Unmarked(path));
            }
            for id in ids {
                let range = self.for_range(id);
                if Path::new(range.storage.data_dir.as_str()).join("runs").try_exists()? {
                    return Err(BackendError::Unmarked(path));
                }
                if let Some((_, state)) = crate::snapshot::read(&range.snapshot_dir())? {
                    self.backend.check_image(&state)?;
                }
            }
        }
        fs_err::create_dir_all(home)?;
        let mut file = fs_err::OpenOptions::new().write(true).create_new(true).open(&path)?;
        file.write_all(requested.as_bytes())?;
        file.sync_all()?;
        sync_dir(home)?;
        Ok(())
    }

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

#[derive(Debug, Error)]
pub(crate) enum BackendError {
    #[error("storage backend mismatch at {path}: recorded {recorded:?}, requested {requested}")]
    Mismatch { path: PathBuf, recorded: String, requested: &'static str },
    #[error(
        "missing {0} for existing data. For a legacy node select backend = \"memory\" or restore its original run_store_dir. For a disk node restore its marker from backup"
    )]
    Unmarked(PathBuf),
    #[error("cannot bind storage backend: {0}")]
    Io(#[from] io::Error),
    #[error(transparent)]
    Snapshot(#[from] SnapshotError),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refuse_ambiguous_legacy_data_without_touching_it() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let mut config = crate::tests::test_config(dir.path());
        config.backend = Backend::default();
        fs_err::create_dir_all(dir.path().join("ranges/1/raft"))?;
        assert!(matches!(
            config.bind_backend([RangeId(1)].into_iter()),
            Err(BackendError::Unmarked(_))
        ));
        assert!(!dir.path().join("backend").exists());
        config.backend = Backend::Memory;
        config.bind_backend([RangeId(1)].into_iter())?;
        assert_eq!(fs_err::read_to_string(dir.path().join("backend"))?, "memory");
        Ok(())
    }
}
