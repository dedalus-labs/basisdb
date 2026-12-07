//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

use std::sync::Arc;

use anyhow::{Context, Result, bail, ensure};
use basisdb_crypto::{AuthenticatedCipher, ClusterKey, HEADER_LEN, TAG_LEN};
use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
use object_store::path::Path;
use object_store::{GetResult, ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::Semaphore;

use crate::auth::encode_hex;

const MAGIC: &[u8; 8] = b"BDBBAK01";
const DOMAIN: u32 = u32::from_be_bytes(*b"BACK");
const CHUNK: usize = 4 << 20;
const MAX_CHUNKS: usize = 16_384;
const MAX_METADATA: usize = 16 << 20;
const OVERHEAD: usize = HEADER_LEN + TAG_LEN + 40;

#[derive(Clone)]
pub(crate) struct Repository {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    key: Option<ClusterKey>,
    pub(super) jobs: Arc<Semaphore>,
    #[cfg(test)]
    pub(crate) upload_gate: Option<Arc<UploadGate>>,
}

#[cfg(test)]
#[derive(Default)]
pub(crate) struct UploadGate {
    pub(crate) entered: tokio::sync::Notify,
    pub(crate) release: tokio::sync::Notify,
}

pub(super) struct Backup<'a> {
    repository: &'a Repository,
    root: Path,
    id: &'a str,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Archive {
    pub(super) bytes: u64,
    pub(super) sha256: [u8; 32],
    chunks: Vec<Chunk>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Chunk {
    bytes: u32,
    stored_sha256: [u8; 32],
}

impl Repository {
    pub(crate) fn s3(url: &str, key: Option<ClusterKey>) -> Result<Self> {
        let (store, prefix) = s3_store(url)?;
        Ok(Self::new(store, prefix, key))
    }

    pub(crate) fn new(store: Arc<dyn ObjectStore>, prefix: Path, key: Option<ClusterKey>) -> Self {
        Self {
            store,
            prefix,
            key,
            jobs: Arc::new(Semaphore::new(2)),
            #[cfg(test)]
            upload_gate: None,
        }
    }

    pub(super) fn backup<'a>(&'a self, id: &'a str) -> Result<Backup<'a>> {
        ensure!(
            !id.is_empty()
                && id.len() <= 64
                && id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_')),
            "backup ID must be 1 to 64 letters, digits, underscores or hyphens"
        );
        Ok(Backup { repository: self, root: self.prefix.clone().join("backups").join(id), id })
    }
}

fn s3_store(url: &str) -> Result<(Arc<dyn ObjectStore>, Path)> {
    let parsed = url::Url::parse(url)?;
    ensure!(
        parsed.scheme() == "s3"
            && parsed.host_str().is_some()
            && parsed.username().is_empty()
            && parsed.password().is_none()
            && parsed.query().is_none()
            && parsed.fragment().is_none(),
        "expected an s3://bucket/prefix URL"
    );
    let prefix = Path::from_url_path(parsed.path())?;
    let store = AmazonS3Builder::from_env()
        .with_url(url)
        .with_conditional_put(S3ConditionalPut::ETagMatch)
        .build()?;
    Ok((Arc::new(store), prefix))
}

impl Backup<'_> {
    pub(super) async fn put_metadata<T: Serialize + DeserializeOwned>(
        &self,
        name: &str,
        value: T,
    ) -> Result<T> {
        let bytes = serde_json::to_vec(&value)?;
        ensure!(bytes.len() <= MAX_METADATA, "backup metadata is too large");
        let bytes = seal(self.repository.key.as_ref(), &self.context(name), bytes)?;
        let path = self.root.clone().join(name);
        if let Err(error) = self.create(&path, bytes).await {
            return self
                .metadata(name)
                .await?
                .with_context(|| format!("publishing backup metadata {name}: {error}"));
        }
        Ok(value)
    }

    pub(super) async fn metadata<T: DeserializeOwned>(&self, name: &str) -> Result<Option<T>> {
        let path = self.root.clone().join(name);
        let object = match self.repository.store.get(&path).await {
            Ok(object) => object,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let bytes = read_object(object, MAX_METADATA + OVERHEAD).await?;
        let bytes = open(self.repository.key.as_ref(), &self.context(name), &bytes)?;
        Ok(Some(serde_json::from_slice(&bytes).context("decoding backup metadata")?))
    }

    pub(super) async fn archive(&self, mut reader: impl AsyncRead + Unpin) -> Result<Archive> {
        let mut buffer = vec![0; CHUNK];
        let mut chunks = Vec::new();
        let mut bytes = 0;
        let mut hash = Sha256::new();
        loop {
            let mut count = 0;
            while count < CHUNK {
                let read = reader.read(&mut buffer[count..]).await?;
                if read == 0 {
                    break;
                }
                count += read;
            }
            if count == 0 {
                break;
            }
            #[cfg(test)]
            if chunks.is_empty()
                && let Some(gate) = &self.repository.upload_gate
            {
                gate.entered.notify_one();
                gate.release.notified().await;
            }
            ensure!(chunks.len() < MAX_CHUNKS, "backup object is too large");
            let logical = &buffer[..count];
            bytes += count as u64;
            hash.update(logical);
            let stored =
                seal(self.repository.key.as_ref(), &self.context("chunk"), logical.to_vec())?;
            let stored_sha256 = Sha256::digest(&stored).into();
            let path = self.chunk_path(&stored_sha256);
            if let Err(error) = self.create(&path, stored).await {
                let got = self
                    .repository
                    .store
                    .get(&path)
                    .await
                    .with_context(|| format!("publishing backup chunk: {error}"))?;
                let existing = read_object(got, CHUNK + OVERHEAD).await?;
                ensure!(
                    Sha256::digest(existing).as_slice() == stored_sha256,
                    "existing backup chunk is corrupt"
                );
            }
            chunks.push(Chunk { bytes: u32::try_from(count)?, stored_sha256 });
        }
        Ok(Archive { bytes, sha256: hash.finalize().into(), chunks })
    }

    pub(super) async fn unpack(
        &self,
        archive: &Archive,
        mut consume: impl AsyncFnMut(Vec<u8>) -> Result<()>,
    ) -> Result<()> {
        ensure!(archive.chunks.len() <= MAX_CHUNKS, "too many backup chunks");
        let mut bytes = 0;
        let mut hash = Sha256::new();
        for chunk in &archive.chunks {
            ensure!((1..=CHUNK).contains(&(chunk.bytes as usize)), "invalid backup chunk size");
            let got = self.repository.store.get(&self.chunk_path(&chunk.stored_sha256)).await?;
            let stored = read_object(got, chunk.bytes as usize + OVERHEAD).await?;
            ensure!(
                Sha256::digest(&stored).as_slice() == chunk.stored_sha256,
                "backup chunk checksum mismatch"
            );
            let logical = open(self.repository.key.as_ref(), &self.context("chunk"), &stored)?;
            ensure!(logical.len() == chunk.bytes as usize, "backup chunk length mismatch");
            bytes += u64::from(chunk.bytes);
            ensure!(bytes <= archive.bytes, "backup object exceeds its declared length");
            hash.update(&logical);
            consume(logical).await?;
        }
        ensure!(
            bytes == archive.bytes && hash.finalize().as_slice() == archive.sha256,
            "backup object checksum or length mismatch"
        );
        Ok(())
    }

    async fn create(&self, path: &Path, bytes: Vec<u8>) -> object_store::Result<()> {
        self.repository
            .store
            .put_opts(
                path,
                bytes.into(),
                PutOptions { mode: PutMode::Create, ..PutOptions::default() },
            )
            .await?;
        Ok(())
    }

    fn context(&self, name: &str) -> Vec<u8> {
        format!("basisdb backup v1/{}/{name}", self.id).into_bytes()
    }

    fn chunk_path(&self, digest: &[u8; 32]) -> Path {
        self.root.clone().join("chunks").join(encode_hex(digest))
    }
}

async fn read_object(object: GetResult, max: usize) -> Result<Vec<u8>> {
    use futures_util::TryStreamExt;
    let size = usize::try_from(object.meta.size)?;
    ensure!(size <= max, "backup object exceeds its size limit");
    let mut stream = object.into_stream();
    let mut bytes = Vec::with_capacity(size);
    while let Some(chunk) = stream.try_next().await? {
        ensure!(chunk.len() <= size - bytes.len(), "backup object exceeds declared size");
        bytes.extend_from_slice(&chunk);
    }
    ensure!(size == bytes.len(), "backup object ended early");
    Ok(bytes)
}

fn seal(key: Option<&ClusterKey>, context: &[u8], mut bytes: Vec<u8>) -> Result<Vec<u8>> {
    let mut stored = MAGIC.to_vec();
    if let Some(key) = key {
        stored.push(1);
        let (cipher, header) = AuthenticatedCipher::create(key)?;
        cipher.seal(DOMAIN, 0, context, &mut bytes)?;
        stored.extend_from_slice(&header);
    } else {
        stored.push(0);
        let mut hash = Sha256::new();
        hash.update(context);
        hash.update(&bytes);
        stored.extend_from_slice(&hash.finalize());
    }
    stored.extend(bytes);
    Ok(stored)
}

fn open(key: Option<&ClusterKey>, context: &[u8], stored: &[u8]) -> Result<Vec<u8>> {
    let rest = stored.strip_prefix(MAGIC).context("unsupported backup format")?;
    match (key, rest.split_first()) {
        (Some(key), Some((&1, rest))) if rest.len() >= HEADER_LEN => {
            let (header, payload) = rest.split_at(HEADER_LEN);
            let cipher = AuthenticatedCipher::open(key, header)?;
            let mut bytes = payload.to_vec();
            cipher.unseal(DOMAIN, 0, context, &mut bytes)?;
            Ok(bytes)
        }
        (None, Some((&0, rest))) if rest.len() >= 32 => {
            let (expected, bytes) = rest.split_at(32);
            let mut hash = Sha256::new();
            hash.update(context);
            hash.update(bytes);
            ensure!(hash.finalize().as_slice() == expected, "backup metadata checksum mismatch");
            Ok(bytes.to_vec())
        }
        _ => bail!(
            "backup encryption mode does not match the configured key, or the object is truncated"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    #[test]
    fn backup_manifest_v1_round_trip() -> Result<()> {
        let context = b"basisdb backup v1/fixture/manifest";
        let bytes = seal(None, context, br#"{"ranges":[]}"#.to_vec())?;
        assert_eq!(&bytes[..9], b"BDBBAK01\0");
        assert_eq!(open(None, context, &bytes)?, br#"{"ranges":[]}"#);
        let mut next_version = bytes;
        next_version[7] = b'2';
        assert!(open(None, context, &next_version).is_err());
        Ok(())
    }

    #[test]
    fn encrypted_backup_rejects_wrong_key_and_swapped_objects() -> Result<()> {
        let key = ClusterKey::from_bytes(&[3; 32])?;
        let wrong = ClusterKey::from_bytes(&[4; 32])?;
        let context = b"basisdb backup v1/one/range-2";
        let data = b"snapshot contents";
        let stored = seal(Some(&key), context, data.to_vec())?;
        assert_eq!(open(Some(&key), context, &stored)?, data);
        assert!(open(Some(&wrong), context, &stored).is_err());
        assert!(open(None, context, &stored).is_err());
        assert!(open(Some(&key), b"basisdb backup v1/two/range-2", &stored).is_err());
        assert!(open(Some(&key), b"basisdb backup v1/one/range-3", &stored).is_err());
        let mut truncated = stored;
        truncated.pop();
        assert!(open(Some(&key), context, &truncated).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn backup_publish_retry_preserves_committed_cut() -> Result<()> {
        let key = ClusterKey::from_bytes(&[9; 32])?;
        let repository = Repository::new(Arc::new(InMemory::new()), Path::from("store"), Some(key));
        let backup = repository.backup("cut")?;
        assert!(backup.metadata::<u64>("manifest").await?.is_none());
        let (a, b) = tokio::join!(
            backup.put_metadata("manifest", 10_u64),
            backup.put_metadata("manifest", 11_u64),
        );
        let first = a?;
        assert_eq!(first, b?);
        assert_eq!(backup.put_metadata("manifest", 12_u64).await?, first);
        assert_eq!(backup.metadata("manifest").await?, Some(first));
        Ok(())
    }
}
