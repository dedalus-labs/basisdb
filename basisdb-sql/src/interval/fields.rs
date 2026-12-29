//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Interval extraction uses 365.25 days per complete year for EPOCH,
//! independently of the comparison key's fixed thirty-day month.

use bigdecimal::BigDecimal;

use super::{DAY, HOUR, Interval, IntervalError as Error, MINUTE, SECOND};
use crate::temporal::unit::Unit;

fn field(name: &str) -> Result<Unit, Error> {
    let unit =
        Unit::parse(name, "interval").map_err(|_| Error::Unknown(name.to_ascii_lowercase()))?;
    if matches!(
        unit,
        Unit::IsoYear
            | Unit::DayOfWeek
            | Unit::IsoDayOfWeek
            | Unit::DayOfYear
            | Unit::Julian
            | Unit::TimeZone
            | Unit::TimeZoneHour
            | Unit::TimeZoneMinute
    ) {
        return Err(Error::Unsupported(name.to_ascii_lowercase()));
    }
    Ok(unit)
}

impl Interval {
    fn component(self, unit: Unit) -> Option<(i128, i64)> {
        if !self.is_finite()
            && matches!(
                unit,
                Unit::Microsecond
                    | Unit::Millisecond
                    | Unit::Second
                    | Unit::Minute
                    | Unit::Week
                    | Unit::Month
                    | Unit::Quarter
            )
        {
            return None;
        }
        let months = i64::from(self.months);
        let years = months / 12;
        let quarters = (months % 12).abs() / 3 + 1;
        let (n, scale) = match unit {
            Unit::Epoch => {
                let quarter_days = 1461 * years + 120 * (months % 12) + 4 * i64::from(self.days);
                return Some((
                    i128::from(quarter_days) * i128::from(DAY / 4) + i128::from(self.micros),
                    6,
                ));
            }
            Unit::Millennium => (years / 1000, 0),
            Unit::Century => (years / 100, 0),
            Unit::Decade => (years / 10, 0),
            Unit::Year => (years, 0),
            Unit::Quarter => (if months < 0 { -quarters } else { quarters }, 0),
            Unit::Month => (months % 12, 0),
            Unit::Week => (i64::from(self.days) / 7, 0),
            Unit::Day => (i64::from(self.days), 0),
            Unit::Hour => (self.micros / HOUR, 0),
            Unit::Minute => (self.micros / MINUTE % 60, 0),
            Unit::Second => (self.micros % MINUTE, 6),
            Unit::Millisecond => (self.micros % MINUTE, 3),
            Unit::Microsecond => (self.micros % MINUTE, 0),
            _ => return None,
        };
        Some((i128::from(n), scale))
    }

    /// Extract a field as an exact NUMERIC value.
    pub fn extract(self, name: &str) -> Result<Option<String>, Error> {
        let Some((n, scale)) = self.component(field(name)?) else { return Ok(None) };
        if !self.is_finite() {
            return Ok(Some(if self.micros < 0 { "-Infinity" } else { "Infinity" }.to_owned()));
        }
        Ok(Some(BigDecimal::new(n.into(), scale).to_plain_string()))
    }

    /// Return the floating-point `date_part` projection.
    #[expect(clippy::cast_precision_loss, reason = "date_part returns a float8")]
    pub fn date_part(self, name: &str) -> Result<Option<f64>, Error> {
        let unit = field(name)?;
        let Some((n, _)) = self.component(unit) else { return Ok(None) };
        if !self.is_finite() {
            return Ok(Some(if self.micros < 0 { f64::NEG_INFINITY } else { f64::INFINITY }));
        }
        let (s, us) = ((self.micros / SECOND % 60) as f64, (self.micros % SECOND) as f64);
        Ok(Some(match unit {
            Unit::Epoch => {
                self.micros as f64 / 1e6
                    + 31_557_600.0 * f64::from(self.months / 12)
                    + 2_592_000.0 * f64::from(self.months % 12)
                    + 86_400.0 * f64::from(self.days)
            }
            Unit::Millisecond => s * 1000.0 + us / 1000.0,
            Unit::Second => s + us / 1e6,
            _ => n as f64,
        }))
    }

    /// Truncate components toward zero at the specified unit.
    pub fn truncate(self, name: &str) -> Result<Self, Error> {
        let unit = field(name)?;
        if unit == Unit::Week {
            return Err(Error::WeekTruncation(name.to_ascii_lowercase()));
        }
        if unit == Unit::Epoch {
            return Err(Error::Unknown(name.to_ascii_lowercase()));
        }
        self.truncate_field(unit)
    }

    pub(super) fn truncate_field(mut self, unit: Unit) -> Result<Self, Error> {
        if !self.is_finite() {
            return Ok(self);
        }
        let months = match unit {
            Unit::Millennium => 12000,
            Unit::Century => 1200,
            Unit::Decade => 120,
            Unit::Year => 12,
            Unit::Quarter => 3,
            Unit::Month => 1,
            _ => 0,
        };
        if months != 0 {
            self.months = self.months / months * months;
            self.days = 0;
            self.micros = 0;
            return Ok(self);
        }
        if unit == Unit::Day {
            self.micros = 0;
            return Ok(self);
        }
        let quantum = match unit {
            Unit::Hour => HOUR,
            Unit::Minute => MINUTE,
            Unit::Second => SECOND,
            Unit::Millisecond => 1000,
            Unit::Microsecond => 1,
            _ => return Err(Error::Invalid("interval qualifier".into())),
        };
        self.micros = self.micros / quantum * quantum;
        Ok(self)
    }
}
