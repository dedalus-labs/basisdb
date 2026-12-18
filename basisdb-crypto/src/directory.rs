//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

use std::io;
use std::path::Path;

use fs_err::{File, OpenOptions};

use crate::{ClusterKey, Error, Reader, Writer};

const MARKER: &str = ".basisdb-encryption";
const LOCK: &str = ".basisdb-encryption.lock";
const TEMP: &str = ".basisdb-encryption.tmp";

/// Validate a directory's key before boot, or initialize encryption on an empty directory.
///
/// Existing plaintext directories require an explicit migration. The shared lock
/// serializes initialization when several replicas use the same run directory.
pub fn prepare_directory(dir: &Path, key: Option<&ClusterKey>) -> io::Result<()> {
    let marker = dir.join(MARKER);
    let Some(key) = key else {
        if marker.try_exists()? || dir.join(TEMP).try_exists()? {
            return Err(io::Error::other(Error::MissingKey));
        }
        return Ok(());
    };
    let absolute = std::path::absolute(dir)?;
    let mut missing = Vec::new();
    let mut current = absolute.as_path();
    while !current.try_exists()? {
        missing.push(current.to_path_buf());
        current = current.parent().ok_or_else(|| io::Error::other(Error::Corruption))?;
    }
    fs_err::create_dir_all(dir)?;
    for created in missing.iter().rev() {
        if let Some(parent) = created.parent() {
            File::open(parent)?.sync_all()?;
        }
        File::open(created)?.sync_all()?;
    }
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join(LOCK))?;
    lock.file().lock()?;
    if marker.try_exists()? {
        if !Reader::open(&marker, Some(key))?.is_empty() {
            return Err(io::Error::other(Error::Corruption));
        }
        return Ok(());
    }
    for entry in fs_err::read_dir(dir)? {
        let name = entry?.file_name();
        if name != LOCK && name != TEMP {
            return Err(io::Error::other(Error::Plaintext));
        }
    }
    let temp = dir.join(TEMP);
    Writer::create(&temp, Some(key))?.finish()?.sync_all()?;
    fs_err::rename(temp, marker)?;
    File::open(dir)?.sync_all()
}

// Format v1 fixes the algorithm, version and cost. Never let untrusted
// parameters select the amount of memory allocated before authentication.
const PROFILE: &[u8; 16] = b"Argon2id19m2t1p1";

impl ClusterKey {
    /// Open a local encrypted directory, deriving its key once. An existing
    /// marker must authenticate before the caller receives the key.
    pub fn from_passphrase(dir: &Path, password: &[u8]) -> io::Result<Self> {
        let key = Self::derive_passphrase(dir, password)?;
        prepare_directory(dir, Some(&key))?;
        Ok(key)
    }

    fn derive_passphrase(dir: &Path, password: &[u8]) -> io::Result<Self> {
        use argon2::{Algorithm, Argon2, Params, Version};
        use std::io::Read;
        use zeroize::Zeroizing;
        if password.is_empty() || password.len() > 4096 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid passphrase length"));
        }
        let marker = dir.join(MARKER);
        let mut profile = [0u8; 32];
        if marker.try_exists()? {
            let mut header = [0; crate::HEADER_LEN];
            File::open(marker)?.read_exact(&mut header)?;
            profile.copy_from_slice(&header[144..176]);
            if &profile[..16] != PROFILE {
                return Err(io::Error::other(Error::Corruption));
            }
        } else {
            profile[..16].copy_from_slice(PROFILE);
            getrandom::fill(&mut profile[16..]).map_err(io::Error::other)?;
        }
        let params = Params::new(19 * 1024, 2, 1, Some(32))
            .map_err(|_| io::Error::other(Error::Corruption))?;
        let mut key = Self { secret: Zeroizing::new([0; 32]), profile, replica: None };
        Argon2::new(Algorithm::Argon2id, Version::V0x13, params)
            .hash_password_into(password, &profile[16..], key.secret.as_mut())
            .map_err(|_| io::Error::other(Error::Corruption))?;
        Ok(key)
    }

    /// Read the exact passphrase bytes from a bounded, external secret file.
    /// Verify any existing marker without creating files during config validation.
    /// On first boot the node persists the salt when it prepares the directory.
    pub fn from_passphrase_file(dir: &Path, path: &Path) -> io::Result<Self> {
        use std::io::Read;
        let mut password = zeroize::Zeroizing::new(Vec::new());
        File::open(path)?.take(4097).read_to_end(&mut password)?;
        let key = Self::derive_passphrase(dir, &password)?;
        let marker = dir.join(MARKER);
        if marker.try_exists()? && !Reader::open(&marker, Some(&key))?.is_empty() {
            return Err(io::Error::other(Error::Corruption));
        }
        Ok(key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn passphrase_reopens_only_with_authenticated_parameters() {
        let dir = tempfile::tempdir().unwrap();
        let open = |password: &[u8]| ClusterKey::from_passphrase(dir.path(), password);
        let first = open(b"correct").unwrap();
        assert_eq!(first.id(), open(b"correct").unwrap().id());
        assert!(open(b"wrong").is_err());
        let marker = dir.path().join(MARKER);
        let mut bytes = fs_err::read(&marker).unwrap();
        bytes[144] ^= 1;
        fs_err::write(marker, bytes).unwrap();
        assert!(open(b"correct").is_err());
    }

    #[test]
    fn directories_fail_closed_without_the_original_key() {
        let dir = tempfile::tempdir().unwrap();
        let key = ClusterKey::from_bytes(&[7; 32]).unwrap();
        prepare_directory(dir.path(), None).unwrap();
        prepare_directory(dir.path(), Some(&key)).unwrap();
        prepare_directory(dir.path(), Some(&key)).unwrap();
        assert!(prepare_directory(dir.path(), None).is_err());
        assert!(
            prepare_directory(dir.path(), Some(&ClusterKey::from_bytes(&[8; 32]).unwrap()))
                .is_err()
        );
        let plain = tempfile::tempdir().unwrap();
        fs_err::write(plain.path().join("data"), b"plaintext").unwrap();
        assert!(prepare_directory(plain.path(), Some(&key)).is_err());
        assert!(!plain.path().join(MARKER).exists());
        prepare_directory(plain.path(), None).unwrap();
    }

    #[test]
    fn interrupted_initialization_can_retry_with_fresh_material() {
        let dir = tempfile::tempdir().unwrap();
        fs_err::write(dir.path().join(TEMP), b"incomplete").unwrap();
        assert!(prepare_directory(dir.path(), None).is_err());
        let key = ClusterKey::from_bytes(&[7; 32]).unwrap();
        prepare_directory(dir.path(), Some(&key)).unwrap();
        assert!(!dir.path().join(TEMP).exists());
    }
}
