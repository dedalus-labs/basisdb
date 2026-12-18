#![forbid(unsafe_code)]
#![cfg_attr(test, allow(clippy::unwrap_used))]
//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Encryption at the durable storage boundary.

mod authenticated;
pub use authenticated::{AuthenticatedCipher, TAG_LEN};
mod directory;

pub use directory::prepare_directory;
mod framed;
mod log;

pub use log::LogFile;
mod reader;
mod writer;

pub use writer::Writer;

pub use reader::Reader;

pub use framed::{Encoder, FRAME, Layout, TRAILER};

/// A sector-sized header preserves WAL sector alignment.
pub const HEADER_LEN: usize = 512;

use std::path::Path;

use sha2::{Digest, Sha256};
use thiserror::Error;
use zeroize::Zeroizing;

/// Failures loading keys or interpreting encrypted storage.
#[derive(Debug, Error)]
pub enum Error {
    /// Enabling encryption on existing data requires an explicit migration.
    #[error("plaintext storage requires migration to a new encrypted directory")]
    Plaintext,
    /// Encrypted storage cannot be opened without a configured key.
    #[error("encrypted storage requires a configured cluster key")]
    MissingKey,
    /// The configured key source could not be read.
    #[error("encryption key source is unavailable")]
    KeySource(#[source] std::io::Error),
    /// Cluster keys contain exactly 256 bits.
    #[error("encryption key must contain exactly 32 bytes")]
    KeyLength,
    /// The operating system could not generate key material.
    #[error("encryption randomness is unavailable")]
    Random(#[source] getrandom::Error),
    /// The file header or its checksum is invalid.
    #[error("encrypted storage is corrupt")]
    Corruption,
    /// The supplied cluster key cannot open this file.
    #[error("encrypted storage requires a different cluster key")]
    WrongKey,
    /// A read or write exceeds the cipher's address space.
    #[error("encryption offset is exhausted")]
    Offset,
}

/// A cluster's key-encryption key, never persisted alongside database files.
#[derive(Clone)]
pub struct ClusterKey {
    secret: Zeroizing<[u8; 32]>,
    profile: [u8; 32],
    replica: Option<(u32, u64)>,
}

impl std::fmt::Debug for ClusterKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ClusterKey([redacted])")
    }
}

impl ClusterKey {
    /// Create a fresh owner-only key without replacing an existing secret.
    pub fn generate(path: &Path) -> std::io::Result<()> {
        use fs_err::os::unix::fs::OpenOptionsExt;
        use std::io::Write;
        let mut bytes = Zeroizing::new([0u8; 32]);
        getrandom::fill(bytes.as_mut()).map_err(std::io::Error::other)?;
        let mut file =
            fs_err::OpenOptions::new().create_new(true).write(true).mode(0o600).open(path)?;
        file.write_all(bytes.as_ref())?;
        file.sync_all()?;
        fs_err::File::open(
            path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new(".")),
        )?
        .sync_all()
    }

    /// Bind a replica’s WAL to its stable slot and range. Snapshots
    /// use the range alone so they can move between replicas.
    #[must_use]
    pub fn for_replica(&self, slot: u32, range: u64) -> Self {
        let mut key = self.clone();
        key.replica = Some((slot, range));
        key
    }

    /// Derive a wrapping key for this replica's log only.
    pub fn into_wal_key(self) -> Result<Self, Error> {
        let Some((slot, range)) = self.replica else { return Ok(self) };
        let mut info = b"basisdb replica WAL".to_vec();
        info.extend(slot.to_be_bytes());
        info.extend(range.to_be_bytes());
        self.scoped(&info)
    }

    /// Replicas transfer snapshots within a range without re-encrypting them.
    pub fn snapshot_key(&self) -> Result<Self, Error> {
        let mut info = b"basisdb snapshot\0".to_vec();
        if let Some((_, range)) = self.replica {
            info.extend(range.to_be_bytes());
        }
        self.scoped(&info)
    }

    /// Bind non-movable objects to their stable logical names. Runs are
    /// movable and are identified separately by the encrypted manifest.
    pub fn object_key(&self, name: &str) -> Result<Self, Error> {
        let mut info = b"basisdb named object\0".to_vec();
        info.extend(name.as_bytes());
        self.scoped(&info)
    }

    fn scoped(&self, info: &[u8]) -> Result<Self, Error> {
        let mut key = self.clone();
        hkdf::Hkdf::<Sha256>::new(None, self.secret.as_ref())
            .expand(info, key.secret.as_mut())
            .map_err(|_| Error::Offset)?;
        key.replica = None;
        Ok(key)
    }

    /// Load a raw 32-byte key from the configured mounted secret.
    pub fn load(path: &Path) -> Result<Self, Error> {
        use std::io::Read;
        let mut bytes = Zeroizing::new(Vec::with_capacity(33));
        fs_err::File::open(path)
            .and_then(|file| file.take(33).read_to_end(&mut bytes))
            .map_err(Error::KeySource)?;
        Self::from_bytes(&bytes)
    }

    /// Copy externally supplied key material into zeroizing storage.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, Error> {
        let key = bytes.try_into().map_err(|_| Error::KeyLength)?;
        Ok(Self { secret: Zeroizing::new(key), profile: [0; 32], replica: None })
    }

    /// Identify the required key without storing its secret material.
    pub fn id(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"basisdb encryption key\0");
        hash.update(self.secret.as_ref());
        hash.finalize().into()
    }
}

#[cfg(test)]
mod tests {
    use super::{ClusterKey, Error};

    #[test]
    fn keys_require_exactly_32_bytes() {
        for len in [0, 16, 31, 33, 64] {
            assert!(matches!(ClusterKey::from_bytes(&vec![7; len]), Err(Error::KeyLength)));
        }
        let key = ClusterKey::from_bytes(&[7; 32]).unwrap();
        assert_eq!(key.id(), key.clone().id());
        assert_ne!(key.id(), ClusterKey::from_bytes(&[8; 32]).unwrap().id());
        assert_eq!(format!("{key:?}"), "ClusterKey([redacted])");
    }

    #[test]
    fn mounted_key_errors_are_typed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("key");
        assert!(matches!(ClusterKey::load(&path), Err(Error::KeySource(_))));
        fs_err::write(&path, [1; 31]).unwrap();
        assert!(matches!(ClusterKey::load(&path), Err(Error::KeyLength)));
        fs_err::write(&path, [1; 32]).unwrap();
        assert_eq!(
            ClusterKey::load(&path).unwrap().id(),
            ClusterKey::from_bytes(&[1; 32]).unwrap().id()
        );
    }
}
