//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

use async_trait::async_trait;
use basisdb_crypto::{AuthenticatedCipher, ClusterKey, Encoder};
use object_store::path::Path;
use object_store::{
    MultipartUpload, ObjectStore, PutMultipartOptions, PutPayload, PutResult, Result, UploadPart,
};
use sha2::{Digest, Sha256};

use super::error;

/// A streaming upload retaining one part so its final part includes the trailer.
#[derive(Debug)]
pub struct EncryptedUpload {
    inner: Box<dyn MultipartUpload>,
    encoder: Option<Encoder>,
    pending: Vec<u8>,
    started: bool,
    identity: Option<super::UploadIdentity>,
    id: [u8; 16],
    digest: Sha256,
}

impl EncryptedUpload {
    /// Generate fresh encryption material before creating an upload.
    pub async fn create(
        store: &dyn ObjectStore,
        key: &ClusterKey,
        path: &Path,
        options: PutMultipartOptions,
    ) -> Result<Self> {
        let (cipher, header) =
            AuthenticatedCipher::create(&super::object_key(key, path)?).map_err(error)?;
        let identity = options.extensions.get::<super::UploadIdentity>().cloned();
        let inner = store.put_multipart_opts(path, options).await?;
        Ok(Self {
            inner,
            id: cipher.id(),
            identity,
            digest: Sha256::new(),
            encoder: Some(Encoder::new(cipher)),
            pending: header.to_vec(),
            started: false,
        })
    }

    fn encode(&mut self, data: PutPayload) -> Result<Vec<u8>> {
        let encoder =
            self.encoder.as_mut().ok_or_else(|| error(basisdb_crypto::Error::Corruption))?;
        let mut encoded = Vec::new();
        for bytes in data {
            encoded.extend(encoder.push(&bytes).map_err(error)?);
        }
        Ok(encoded)
    }
}

#[async_trait]
impl MultipartUpload for EncryptedUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let encoded = match self.encode(data) {
            Ok(encoded) => encoded,
            Err(error) => {
                self.encoder = None;
                return Box::pin(async move { Err(error) });
            }
        };
        if !self.started {
            self.pending.extend(encoded);
            self.started = true;
            return Box::pin(async { Ok(()) });
        }
        let previous = std::mem::replace(&mut self.pending, encoded);
        self.digest.update(&previous);
        self.inner.put_part(previous.into())
    }

    async fn complete(&mut self) -> Result<PutResult> {
        let encoder =
            self.encoder.take().ok_or_else(|| error(basisdb_crypto::Error::Corruption))?;
        self.pending.extend(encoder.finish().map_err(error)?);
        self.digest.update(&self.pending);
        self.inner.put_part(std::mem::take(&mut self.pending).into()).await?;
        let result = self.inner.complete().await?;
        if let Some(identity) = self.identity.take() {
            let digest = std::mem::take(&mut self.digest).finalize().into();
            identity
                .set(super::SealedRun { id: self.id, digest })
                .map_err(|_| error(basisdb_crypto::Error::Corruption))?;
        }
        Ok(result)
    }

    async fn abort(&mut self) -> Result<()> {
        self.encoder = None;
        self.pending.clear();
        self.inner.abort().await
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::encryption::EncryptedObject;
    use object_store::{GetOptions, ObjectStoreExt, memory::InMemory};
    use std::sync::Arc;

    #[tokio::test]
    async fn multipart_uploads_seal_empty_and_unaligned_files() {
        for len in [0, 1, 4095, 4096, 20_000] {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let path = Path::from("encrypted");
            let key = ClusterKey::from_bytes(&[5; 32]).unwrap();
            let mut upload =
                EncryptedUpload::create(&*store, &key, &path, PutMultipartOptions::default())
                    .await
                    .unwrap();
            let plain = vec![17; len];
            for part in plain.chunks(1700) {
                upload.put_part(part.to_vec().into()).await.unwrap();
            }
            upload.complete().await.unwrap();
            assert!(upload.complete().await.is_err());
            assert!(upload.put_part(vec![1].into()).await.is_err());
            let raw = store.get(&path).await.unwrap().bytes().await.unwrap();
            assert!(!raw.windows(32).any(|bytes| bytes == [17; 32]));
            let file =
                EncryptedObject::open(store, &key, &path, GetOptions::default()).await.unwrap();
            assert_eq!(file.read(0..len as u64).await.unwrap(), plain);
        }
    }
}
