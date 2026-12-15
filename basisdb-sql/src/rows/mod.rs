//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Execute a relational plan over a single transaction snapshot.

mod aggregate;
pub(crate) mod arithmetic;
mod error;
mod eval;
mod execute;
mod function;
mod join;
mod number_format;
mod numeric;
mod order;
mod region;
mod window;

pub use error::RowError;
pub(crate) use eval::{eval, keeps, to_value};
pub use execute::run;
pub(crate) use execute::{Execution, local};
