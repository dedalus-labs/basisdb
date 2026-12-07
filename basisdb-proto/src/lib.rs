//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Protocol-level data structures shared between services.

use arcstr::ArcStr;
use serde::{Deserialize, Serialize};

/// Generated ConnectRPC protocol types and clients.
#[allow(warnings)]
pub mod generated {
    connectrpc::include_generated!("_basisdb_connect.rs");
}

/// Identifies a tenant within the global system.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct TenantId(pub ArcStr);

/// A thin wrapper for user-supplied database names.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct DatabaseName(pub ArcStr);
