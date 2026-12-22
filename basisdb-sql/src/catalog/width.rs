//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

/// Signed bounds, inclusive. The Anneal proof uses this whole file.
pub(crate) fn fits_integer(value: i64, min: i64, max: i64) -> bool {
    min <= value && value <= max
}
