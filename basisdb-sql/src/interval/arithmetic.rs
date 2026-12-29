//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Checked component arithmetic. Normalization is explicit so a day never
//! becomes 24 hours implicitly, especially when adding to a zoned instant.

use super::{DAY, Interval, IntervalError};
use IntervalError::Overflow;

#[expect(
    clippy::should_implement_trait,
    reason = "SQL operators return errors for overflow and undefined nonfinite results"
)]
impl Interval {
    /// Negate finite components with overflow checks and reverse infinities.
    pub fn neg(self) -> Result<Self, IntervalError> {
        Self::default().sub(self)
    }

    /// Add two intervals without normalizing their units.
    pub fn add(self, rhs: Self) -> Result<Self, IntervalError> {
        self.combine(rhs, 1)
    }

    /// Subtract directly. Negating the right operand first would reject
    /// subtraction of two equal minimum-width values.
    pub fn sub(self, rhs: Self) -> Result<Self, IntervalError> {
        self.combine(rhs, -1)
    }

    fn combine(self, rhs: Self, sign: i64) -> Result<Self, IntervalError> {
        if !self.is_finite() {
            if !rhs.is_finite() && self.micros.signum() != sign * rhs.micros.signum() {
                return Err(Overflow);
            }
            return Ok(self);
        }
        if !rhs.is_finite() {
            return Ok(if rhs.micros.signum() * sign < 0 {
                Self::NEG_INFINITY
            } else {
                Self::INFINITY
            });
        }
        let field = |a: i32, b: i32| {
            i32::try_from(i64::from(a) + sign * i64::from(b)).map_err(|_| Overflow)
        };
        let micros = i128::from(self.micros) + i128::from(sign) * i128::from(rhs.micros);
        Self {
            months: field(self.months, rhs.months)?,
            days: field(self.days, rhs.days)?,
            micros: i64::try_from(micros).map_err(|_| Overflow)?,
        }
        .finite()
    }

    /// Cascade fractional months into days, then fractional days into seconds.
    pub fn mul(self, factor: f64) -> Result<Self, IntervalError> {
        if !self.is_finite() && factor == 0.0 || factor.is_nan() {
            return Err(Overflow);
        }
        if !self.is_finite() || factor.is_infinite() {
            return self.signed_infinity(factor);
        }
        self.scale(|v| v * factor)
    }

    /// Division uses direct floating point division on each component.
    pub fn div(self, divisor: f64) -> Result<Self, IntervalError> {
        if divisor == 0.0 {
            return Err(IntervalError::DivideByZero);
        }
        if divisor.is_nan() || (!self.is_finite() && divisor.is_infinite()) {
            return Err(Overflow);
        }
        if !self.is_finite() {
            return self.signed_infinity(divisor);
        }
        self.scale(|v| v / divisor)
    }

    fn signed_infinity(self, factor: f64) -> Result<Self, IntervalError> {
        let key = self.key();
        if key == 0 {
            return Err(Overflow);
        }
        Ok(if (key < 0) == (factor < 0.0) { Self::INFINITY } else { Self::NEG_INFINITY })
    }

    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_precision_loss,
        reason = "Postgres scales intervals in float8 and checks every narrowed component"
    )]
    fn scale(self, op: impl Fn(f64) -> f64) -> Result<Self, IntervalError> {
        let field = |value: f64| {
            if (-2_147_483_648.0..2_147_483_648.0).contains(&value) {
                Ok(value as i32)
            } else {
                Err(Overflow)
            }
        };
        let round_seconds = |x: f64| (x * 1_000_000.0).round_ties_even() / 1_000_000.0;
        let years = op(f64::from(self.months));
        let dates = op(f64::from(self.days));
        let months = field(years)?;
        let days = field(dates)?;
        let fraction = round_seconds(years.fract() * 30.0);
        let seconds = round_seconds((dates.fract() + fraction - fraction.trunc()) * 86_400.0);
        let days = days
            .checked_add((seconds / 86_400.0) as i32)
            .and_then(|d| d.checked_add(fraction as i32))
            .ok_or(Overflow)?;
        let clock = (op(self.micros as f64) + (seconds % 86_400.0) * 1_000_000.0).round_ties_even();
        if !(-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&clock) {
            return Err(Overflow);
        }
        Self { months, days, micros: clock as i64 }.finite()
    }

    /// Normalize only days and sub-day time to carry the same sign.
    pub fn justify_hours(self) -> Result<Self, IntervalError> {
        if !self.is_finite() {
            return Ok(self);
        }
        let elapsed = i128::from(self.days) * i128::from(DAY) + i128::from(self.micros);
        let days = i32::try_from(elapsed / i128::from(DAY)).map_err(|_| Overflow)?;
        let micros = i64::try_from(elapsed % i128::from(DAY)).map_err(|_| Overflow)?;
        Ok(Self { days, micros, ..self })
    }

    /// Normalize only months and days, using a thirty-day month.
    pub fn justify_days(self) -> Result<Self, IntervalError> {
        if !self.is_finite() {
            return Ok(self);
        }
        let days = i64::from(self.months) * 30 + i64::from(self.days);
        let months = i32::try_from(days / 30).map_err(|_| Overflow)?;
        Ok(Self { months, days: i32::try_from(days % 30).map_err(|_| Overflow)?, ..self })
    }

    /// Normalize all component signs, preserving the interval's comparison key.
    pub fn justify_interval(self) -> Result<Self, IntervalError> {
        if !self.is_finite() {
            return Ok(self);
        }
        let value = self.key();
        let days = value / i128::from(DAY);
        Ok(Self {
            months: i32::try_from(days / 30).map_err(|_| Overflow)?,
            days: i32::try_from(days % 30).map_err(|_| Overflow)?,
            micros: i64::try_from(value % i128::from(DAY)).map_err(|_| Overflow)?,
        })
    }
}

/// Numeric constructor used by SQL `make_interval`. Integral fields are
/// years, months, weeks, days, hours and minutes, in that order.
#[expect(
    clippy::cast_possible_truncation,
    reason = "seconds are rounded and range checked before conversion"
)]
pub fn make_interval(fields: [i32; 6], seconds: f64) -> Result<Interval, IntervalError> {
    let [years, months, weeks, days, hours, minutes] = fields;
    let months = years.checked_mul(12).and_then(|v| v.checked_add(months)).ok_or(Overflow)?;
    let days = weeks.checked_mul(7).and_then(|v| v.checked_add(days)).ok_or(Overflow)?;
    let rounded = (seconds * 1_000_000.0).round_ties_even();
    if seconds.is_finite() && rounded.is_infinite() {
        return Err(IntervalError::FloatOverflow);
    }
    if !(-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&rounded) {
        return Err(Overflow);
    }
    // Even both maximum signed 32-bit fields fit in i64 when scaled.
    let clock = i64::from(hours) * super::HOUR + i64::from(minutes) * super::MINUTE;
    let micros = clock.checked_add(rounded as i64).ok_or(Overflow)?;
    Interval { months, days, micros }.finite()
}
