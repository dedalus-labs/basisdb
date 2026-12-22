//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

use std::sync::Arc;

use basisdb_mvcc::{Events, Txn};
use basisdb_storage::{Engine, EngineOptions, RunCheckpoint};
use object_store::memory::InMemory;
use object_store::{ObjectStoreExt, path::Path};

/// Invariant: shared checkpoint metadata stays bounded and collection preserves its payload.
/// Witness: fresh readers import empty, exact-chunk and partial-chunk states after collection.
#[tokio::test]
async fn invariant_checkpoint_payload_outlives_publication()
-> Result<(), Box<dyn std::error::Error>> {
    let store = Arc::new(InMemory::new());
    let mut writer = Engine::open(store.clone(), "writer".into(), EngineOptions::default()).await?;
    let shared = Path::from("shared");
    for (revision, length) in (0..).zip([0, 1, 65_535, 65_536, 65_537, 131_073]) {
        let payload: Vec<_> = (0..251u8).cycle().take(length).collect();
        if length > 0 {
            writer.apply(revision, Txn::default(), Events::Skip).await?;
            let flush = writer.freeze_checkpoint(revision, payload.clone())?.write().await?;
            writer.install_flush(flush).await?;
        }
        let checkpoint = writer.capture_checkpoint()?;
        let digest =
            RunCheckpoint::publish_manifest(&*store, &shared, writer.manifest().clone()).await?;
        assert_eq!(
            RunCheckpoint::publish_manifest(&*store, &shared, writer.manifest().clone()).await?,
            digest
        );
        checkpoint.collect_shared(&shared, &[digest]).await?;
        let path = Path::from(format!("{shared}/{}", RunCheckpoint::manifest_path(&digest)));
        let bytes = store.get(&path).await?.bytes().await?;
        assert!(bytes.len() < 128);
        let manifest = RunCheckpoint::decode(&bytes, &digest)?;
        assert!(manifest.checkpoint.is_empty());
        assert_eq!(manifest.checkpoint_file.is_some(), length > 0);
        let mut reader = Engine::open(
            store.clone(),
            format!("reader-{revision}").into(),
            EngineOptions::default(),
        )
        .await?;
        reader.restore_checkpoint(&shared, digest).await?;
        assert_eq!(&*reader.manifest().checkpoint, payload);
        assert!(reader.manifest().checkpoint_file.is_none());
    }
    Ok(())
}
