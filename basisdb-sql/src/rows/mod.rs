//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Execute a relational plan over a single transaction snapshot.

mod aggregate;
mod error;
mod eval;
mod execute;
mod join;
mod numeric;
mod order;
mod region;

pub use error::RowError;
pub(crate) use eval::{eval, keeps, to_value};
pub(crate) use execute::Execution;
pub use execute::run;
