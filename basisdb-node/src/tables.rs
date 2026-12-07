//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Legacy ingest replay, session fingerprints, and table name validation.

use basisdb_sql::serve::Catalog;
use connectrpc::ConnectError;
use dedalus_raft::LogIndex;
use sha2::{Digest, Sha256};

use crate::command::{KvApplyResult, KvState};
use crate::service::KvApi;
use crate::session::{MutationRequest, MutationResult};
use crate::v1::validate_mutation_request;

const MAX_TABLE_NAME_BYTES: usize = 63;

/// Checks that `name` matches `^[a-z][a-z0-9_]{0,62}$`, so it is safe as a
/// directory name and needs no quoting in SQL.
pub(crate) fn validate_table_name(name: &str) -> Result<(), ConnectError> {
    let mut bytes = name.bytes();
    let first_ok = bytes.next().is_some_and(|b| b.is_ascii_lowercase());
    let rest_ok = bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    if first_ok && rest_ok && name.len() <= MAX_TABLE_NAME_BYTES {
        return Ok(());
    }
    Err(ConnectError::invalid_argument(format!(
        "Table name {name:?} must match ^[a-z][a-z0-9_]{{0,62}}$."
    )))
}

impl KvState {
    /// Append `lines` to `table`, once for each sequence of the session (§6.3).
    pub(crate) fn apply_ingest(
        &mut self,
        index: LogIndex,
        client_id: u64,
        sequence: u64,
        table: String,
        lines: Vec<String>,
    ) -> Result<KvApplyResult, ConnectError> {
        validate_mutation_request(client_id, sequence)?;
        // The session keeps a digest of the lines, not a second copy of them.
        let request =
            MutationRequest::Ingest { table: table.clone(), lines_sha256: lines_sha256(&lines) };
        match self.cached(client_id, sequence, &request)? {
            Some(MutationResult::Ingest { index, rows }) => {
                return Ok(KvApplyResult::Ingest { index, rows });
            }
            Some(_) => return Err(ConnectError::internal("session result mismatch")),
            None => {}
        }
        let rows = lines.len();
        self.tables.entry(table).or_default().extend(lines);
        self.record_result(client_id, sequence, request, MutationResult::Ingest { index, rows })?;
        Ok(KvApplyResult::Ingest { index, rows })
    }
}

/// A line holds no newline, so ending each with one keeps line boundaries in the digest.
pub(crate) fn lines_sha256(lines: &[String]) -> [u8; 32] {
    let mut digest = Sha256::new();
    for line in lines {
        digest.update(line);
        digest.update(b"\n");
    }
    digest.finalize().into()
}

impl Catalog for KvApi {}
