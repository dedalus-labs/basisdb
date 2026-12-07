# Back up and restore a cluster

Set `backup_store` in the `[storage]` section on each source node. Use a
dedicated S3 bucket or prefix per cluster. The bucket must already exist.

```toml
[storage]
data_dir = "/var/lib/basisdb"
backup_store = "s3://database-backups/production"
```

The source nodes use the object-store credentials in their environment.
Set the region and credentials using the standard `AWS_*` settings.
For an S3-compatible service, also set `AWS_ENDPOINT`. Bucket permissions
must allow reading new objects and creating them conditionally. Keep the
backup prefix independent of the source's run store and incarnation counters.

## Take a live backup

```console
$ bdb backup --config source.toml --id daily-2026-12-06 --admin-token-file admin.token
```

Keep the cluster running during the backup. Each range's leader captures an
applied Raft prefix and continues serving while the checkpoint uploads. Ranges
have independent revision counters, so the result is one revision and digest
per range. Keep the source config's client addresses current before taking a
backup. The command also accepts the admin token in `BASISDB_ADMIN_TOKEN`.
Loopback clusters configured with `auth.mode = "none"` can omit the token.

A successful command publishes one manifest after all range objects are
durable. The output reports each range's KV revision and digest, plus the
Raft snapshot index and term. Retry an interrupted backup with the same ID.
A range that already published its checkpoint keeps its cut. Use a new ID
to take another backup. Retain the entire backup ID prefix for as long as
you need to restore it. Clean up abandoned attempts only after the backup
writers have stopped.

An encrypted source requires its original mounted encryption key to restore.
Keep the key separately from the object store. Backup format v1 restores
one cut of a static range layout. It does not replay later log entries.

## Restore a new seed

Prepare a newly configured single voter with fresh Raft and client credentials.
Set the same `cluster.split_keys`, storage backend, and encryption setting as
the source. Point `storage.backup_store` at the backup repository. For an
encrypted restore, mount the original storage key. For rollback durability,
use a fresh incarnation namespace. The target data directory must not exist.
A sorted-run target needs a fresh run store, which can be inside the data
directory or in a separate directory.

```console
$ bdb restore --config seed.toml --id daily-2026-12-06
$ bdb start --config seed.toml
```

Restore validates the completed manifest and its objects before publishing the
destination. Keep the seed stopped until restore exits successfully. Compare
`AdminService.Digest` for every range at the returned revision and verify
application reads. A zero revision names the empty KV cut on a fresh seed.
After that check, add learners and promote them through the usual membership
operations. Clients register new sessions when they switch to the new cluster.
