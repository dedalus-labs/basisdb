//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Encrypted object storage with bounded range reads.

mod read;
mod store;

pub use store::EncryptedStore;
mod upload;

pub use upload::EncryptedUpload;

pub use read::EncryptedObject;

/// The encrypted uploader reports the sealed identity to the manifest writer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SealedRun {
    pub id: [u8; 16],
    pub digest: [u8; 32],
}

pub(crate) type UploadIdentity = std::sync::Arc<std::sync::OnceLock<SealedRun>>;

fn object_key(
    key: &basisdb_crypto::ClusterKey,
    path: &object_store::path::Path,
) -> object_store::Result<basisdb_crypto::ClusterKey> {
    let name = path.as_ref();
    match name.rsplit('/').nth(1) {
        Some("manifests" | "snapshots" | "nodes") => key.object_key(name).map_err(error),
        _ => Ok(key.clone()),
    }
}

fn error(source: basisdb_crypto::Error) -> object_store::Error {
    object_store::Error::Generic { store: "encrypted", source: Box::new(source) }
}
