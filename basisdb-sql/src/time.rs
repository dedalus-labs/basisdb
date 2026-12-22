//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The wall clock, in the engines' unit: microseconds since 1970-01-01 UTC.

use std::time::{SystemTime, UNIX_EPOCH};

/// The current instant.
#[expect(clippy::disallowed_types, reason = "SQL now() reads the wall clock")]
pub(crate) fn now_micros() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(after) => i64::try_from(after.as_micros()).unwrap_or(i64::MAX),
        Err(before) => i64::try_from(before.duration().as_micros()).map_or(i64::MIN, |n| -n),
    }
}
