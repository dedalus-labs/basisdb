//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Finite, scale-preserving decimal values.

use std::cmp::Ordering;

use num_bigint::BigUint;
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// An arbitrary-length integer coefficient times ten raised to minus scale.
///
/// The Rust traits identify the stored representation, including its scale.
/// Transaction compares use numeric value.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "DecimalParts")]
pub struct Decimal {
    coefficient: String,
    scale: i64,
}

#[derive(Deserialize)]
struct DecimalParts {
    coefficient: String,
    scale: i64,
}

/// The coefficient of a decimal is not a signed integer in decimal digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("A decimal coefficient must be ASCII integer digits without leading zeros.")]
pub struct DecimalError;

impl TryFrom<DecimalParts> for Decimal {
    type Error = DecimalError;

    fn try_from(parts: DecimalParts) -> Result<Self, Self::Error> {
        Self::new(parts.coefficient, parts.scale)
    }
}

impl Decimal {
    /// Construct an exact decimal from a coefficient and scale.
    pub fn new(mut coefficient: String, scale: i64) -> Result<Self, DecimalError> {
        let digits = coefficient.strip_prefix('-').unwrap_or(&coefficient);
        if digits.is_empty()
            || !digits.bytes().all(|digit| digit.is_ascii_digit())
            || (digits.len() > 1 && digits.starts_with('0'))
        {
            return Err(DecimalError);
        }
        if coefficient == "-0" {
            coefficient.remove(0);
        }
        Ok(Self { coefficient, scale })
    }

    /// Return the signed coefficient, including trailing zeros.
    pub fn coefficient(&self) -> &str {
        &self.coefficient
    }

    /// Return the scale as supplied at construction.
    pub fn scale(&self) -> i64 {
        self.scale
    }

    /// Return the payload width used for store and transaction size limits.
    pub fn payload_bytes(&self) -> usize {
        self.coefficient.len() + 8
    }

    /// Compare by exact numeric value, ignoring differences in scale.
    pub fn compare_value(&self, other: &Self) -> Ordering {
        let (a_negative, a_digits) = self.parts();
        let (b_negative, b_digits) = other.parts();
        let a_sign = sign(a_negative, a_digits);
        let b_sign = sign(b_negative, b_digits);
        a_sign.cmp(&b_sign).then_with(|| {
            if a_sign == 0 {
                return Ordering::Equal;
            }
            let a_exp = adjusted_exponent(a_digits.len(), self.scale);
            let b_exp = adjusted_exponent(b_digits.len(), other.scale);
            let magnitude = a_exp
                .cmp(&b_exp)
                .then_with(|| a_digits.trim_end_matches('0').cmp(b_digits.trim_end_matches('0')));
            if a_negative { magnitude.reverse() } else { magnitude }
        })
    }

    /// Return the sign, adjusted exponent and significant digits for an ordered key.
    /// Zero has exponent zero and an empty digit string.
    pub fn key_parts(&self) -> (bool, i128, &str) {
        let (negative, digits) = self.parts();
        if digits == "0" {
            return (false, 0, "");
        }
        (negative, adjusted_exponent(digits.len(), self.scale), digits.trim_end_matches('0'))
    }

    pub(crate) fn compare_int(&self, other: i64) -> Ordering {
        self.compare_value(&Self { coefficient: other.to_string(), scale: 0 })
    }

    pub(crate) fn compare_float(&self, other: f64) -> Ordering {
        if other.is_nan() || other == f64::INFINITY {
            return Ordering::Less;
        }
        if other == f64::NEG_INFINITY {
            return Ordering::Greater;
        }
        self.compare_value(&Self::from_finite_float(other))
    }

    fn parts(&self) -> (bool, &str) {
        self.coefficient
            .strip_prefix('-')
            .map_or((false, &self.coefficient), |digits| (true, digits))
    }

    fn from_finite_float(value: f64) -> Self {
        if value == 0.0 {
            return Self { coefficient: String::from("0"), scale: 0 };
        }
        let bits = value.to_bits();
        let [lo, hi, ..] = (bits >> 52).to_le_bytes();
        let exponent = i32::from(u16::from_le_bytes([lo, hi]) & 0x7ff);
        let fraction = bits & ((1 << 52) - 1);
        let (significand, shift) =
            if exponent == 0 { (fraction, -1074) } else { (fraction | 1 << 52, exponent - 1075) };
        let mut coefficient = BigUint::from(significand);
        let scale = if shift >= 0 {
            coefficient <<= shift.unsigned_abs();
            0
        } else {
            // Dividing by 2^n is multiplying by 5^n and giving the result scale n.
            coefficient *= BigUint::from(5u8).pow(shift.unsigned_abs());
            i64::from(-shift)
        };
        let mut coefficient = coefficient.to_str_radix(10);
        if value.is_sign_negative() {
            coefficient.insert(0, '-');
        }
        Self { coefficient, scale }
    }
}

fn sign(negative: bool, digits: &str) -> i8 {
    if digits == "0" {
        0
    } else if negative {
        -1
    } else {
        1
    }
}

fn adjusted_exponent(digits: usize, scale: i64) -> i128 {
    digits as i128 - 1 - i128::from(scale)
}
