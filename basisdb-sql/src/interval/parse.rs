//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Calendar quantities are accumulated independently, prior to applying
//! the SQL field qualifier. A fractional month is thirty nominal days.

use super::{DAY, HOUR, Interval, IntervalError as Error, IntervalStyle, MINUTE, SECOND};
use crate::temporal::unit::Unit;

const CLOCK: [Unit; 5] =
    [Unit::Hour, Unit::Minute, Unit::Second, Unit::Millisecond, Unit::Microsecond];

#[derive(Default)]
struct Components {
    years: i32,
    rest: Interval,
}

impl Interval {
    /// Parse an unrestricted interval using the session's sign convention.
    pub fn parse(input: &str, style: IntervalStyle) -> Result<Self, Error> {
        Self::parse_with(input, style, None, None, None)
    }

    /// Parse a qualified literal. A missing unit on the rightmost numeric
    /// field inherits the least significant field in the qualifier.
    pub fn parse_with(
        input: &str,
        style: IntervalStyle,
        leading: Option<&str>,
        trailing: Option<&str>,
        precision: Option<u8>,
    ) -> Result<Self, Error> {
        let text = input.trim_ascii();
        if text.len() > 256 {
            return Err(Error::Invalid(input.into()));
        }
        let field = trailing
            .or(leading)
            .map(|f| Unit::parse(f, "interval").map_err(|_| Error::Invalid(input.into())))
            .transpose()?;
        match text.to_ascii_lowercase().as_str() {
            "infinity" | "+infinity" => return Ok(Self::INFINITY),
            "-infinity" => return Ok(Self::NEG_INFINITY),
            "" => return Err(Error::Invalid(input.into())),
            _ => {}
        }
        let mut components = Components::default();
        if let Some(s) = text.strip_prefix('P') {
            components.iso(s, input)?;
        } else {
            let minute_second = leading.is_some_and(|s| s.eq_ignore_ascii_case("minute"))
                && field == Some(Unit::Second);
            components.legacy(text, input, style, field.unwrap_or(Unit::Second), minute_second)?;
        }
        let mut value = components.rest;
        value.months = i32::try_from(i64::from(components.years) * 12 + i64::from(value.months))
            .map_err(|_| Error::Overflow)?;
        value.adjust(field, precision)
    }

    /// Apply an interval type modifier to an existing value.
    pub fn qualify(self, field: Option<&str>, precision: Option<u8>) -> Result<Self, Error> {
        let unit = field
            .map(|name| Unit::parse(name, "interval").map_err(|_| Error::Unknown(name.into())))
            .transpose()?;
        self.adjust(unit, precision)
    }

    fn adjust(mut self, field: Option<Unit>, precision: Option<u8>) -> Result<Self, Error> {
        if !self.is_finite() {
            return Ok(self);
        }
        if let Some(unit) = field
            && unit != Unit::Second
        {
            self = self.truncate_field(unit)?;
        }
        if let Some(p @ 0..=5) = precision {
            let scale = 10_i64.pow(u32::from(6 - p));
            let rounded = self
                .micros
                .unsigned_abs()
                .checked_add(scale.unsigned_abs() / 2)
                .ok_or(Error::Overflow)?;
            let abs = i64::try_from(rounded).map_err(|_| Error::Overflow)?;
            self.micros = (abs / scale) * scale * self.micros.signum();
        }
        Ok(self)
    }
}

fn invalid(input: &str) -> Error {
    Error::Invalid(input.to_owned())
}
fn overflow(input: &str) -> Error {
    Error::Field(input.to_owned())
}

fn tokenize(text: &str) -> Vec<&str> {
    let text = text.strip_prefix('@').unwrap_or(text).trim_ascii();
    let mut tokens = Vec::new();
    for part in text.split_ascii_whitespace() {
        let (number, unit) =
            part.split_at(part.find(|c: char| c.is_ascii_alphabetic()).unwrap_or(part.len()));
        // A fractional number before a colon terminates the first field.
        // The remaining two colon fields are a separate clock (ParseDateTime).
        if let Some((prefix, clock)) = number.split_once(':')
            && prefix.contains('.')
        {
            tokens.extend([prefix, clock]);
        } else if !number.is_empty() {
            tokens.push(number);
        }
        if !unit.is_empty() {
            tokens.push(unit);
        }
    }
    tokens
}

impl Components {
    fn legacy(
        &mut self,
        text: &str,
        input: &str,
        style: IntervalStyle,
        field: Unit,
        minute_second: bool,
    ) -> Result<(), Error> {
        let mut tokens = tokenize(text);
        let ago = tokens.last().is_some_and(|s| s.eq_ignore_ascii_case("ago"));
        if ago {
            tokens.pop();
        }
        if tokens.is_empty() || tokens.len() > 25 {
            return Err(invalid(input));
        }
        let negative = style == IntervalStyle::SqlStandard
            && text.starts_with('-')
            && !tokens.iter().skip(1).any(|s| s.starts_with(['+', '-']));
        let mut next = field;
        let mut used = Vec::new();
        // Resolve unit tokens from right to left, matching DecodeInterval.
        while let Some(mut token) = tokens.pop() {
            if token.starts_with(|c: char| c.is_ascii_alphabetic()) {
                next = Unit::parse(token, "interval").map_err(|_| invalid(input))?;
                token = tokens.pop().ok_or_else(|| invalid(input))?;
            }
            // A sign may be separated from the following numeric field by whitespace.
            let separated = tokens.pop_if(|s| matches!(*s, "+" | "-"));
            if separated.is_some() && token.starts_with(['+', '-']) {
                return Err(invalid(input));
            }
            let negative = negative || separated == Some("-");
            let unsigned = token.strip_prefix(['+', '-']).unwrap_or(token);
            let sign = if negative || token.starts_with('-') { -1 } else { 1 };
            if token.contains(':') {
                unique(&mut used, &CLOCK, input)?;
                self.clock(unsigned, sign, minute_second, input)?;
                next = Unit::Day;
            } else if let Some((year, month)) = unsigned.split_once('-') {
                unique(&mut used, &[Unit::Month], input)?;
                let (year, month) = (integer(year, input)?, integer(month, input)?);
                if !(0..12).contains(&month) {
                    return Err(overflow(input));
                }
                let months = year
                    .checked_mul(12)
                    .and_then(|y| y.checked_add(month))
                    .ok_or_else(|| overflow(input))?;
                self.apply(Unit::Month, months * sign, 0.0, input)?;
            } else {
                let (whole, frac) = decimal(token, negative, input)?;
                unique(&mut used, &[next], input)?;
                if next == Unit::Second && frac != 0.0 {
                    unique(&mut used, &[Unit::Microsecond, Unit::Millisecond], input)?;
                }
                self.apply(next, whole, frac, input)?;
                if next == Unit::Hour {
                    next = Unit::Day;
                }
            }
        }
        if ago {
            self.years = self.years.checked_neg().ok_or_else(|| overflow(input))?;
            self.rest.months = self.rest.months.checked_neg().ok_or_else(|| overflow(input))?;
            self.rest.days = self.rest.days.checked_neg().ok_or_else(|| overflow(input))?;
            self.rest.micros = self.rest.micros.checked_neg().ok_or_else(|| overflow(input))?;
        }
        Ok(())
    }

    fn clock(
        &mut self,
        text: &str,
        sign: i64,
        minute_second: bool,
        input: &str,
    ) -> Result<(), Error> {
        let tokens: Vec<_> = text.split(':').collect();
        let (h, m, s) = match tokens.as_slice() {
            [m, s] if minute_second || s.contains('.') => ("0", *m, *s),
            [h, m] => (*h, *m, "0"),
            [h, m, s] => (*h, *m, *s),
            _ => return Err(invalid(input)),
        };
        let h = integer(h, input)?;
        let m = integer(m, input)?;
        let (seconds, frac) = decimal(s, false, input)?;
        if h < 0 || !(0..60).contains(&m) || !(0..=60).contains(&seconds) || frac < 0.0 {
            return Err(overflow(input));
        }
        let elapsed = i128::from(h) * i128::from(HOUR)
            + i128::from(m * MINUTE + seconds * SECOND)
            + i128::from(fraction(frac, SECOND));
        self.rest.micros = i64::try_from(i128::from(self.rest.micros) + elapsed * i128::from(sign))
            .map_err(|_| overflow(input))?;
        Ok(())
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "a fraction contributes fewer than 12,001 months or 31 days"
    )]
    fn apply(&mut self, field: Unit, whole: i64, fract: f64, input: &str) -> Result<(), Error> {
        let field_error = || overflow(input);
        let clock = match field {
            Unit::Microsecond => 1,
            Unit::Millisecond => 1000,
            Unit::Second => SECOND,
            Unit::Minute => MINUTE,
            Unit::Hour => HOUR,
            _ => 0,
        };
        if clock != 0 {
            self.rest.micros = whole
                .checked_mul(clock)
                .and_then(|v| self.rest.micros.checked_add(v))
                .and_then(|v| v.checked_add(fraction(fract, clock)))
                .ok_or_else(field_error)?;
            return Ok(());
        }
        let whole = i32::try_from(whole).map_err(|_| field_error())?;
        let years = match field {
            Unit::Year => 1,
            Unit::Decade => 10,
            Unit::Century => 100,
            Unit::Millennium => 1000,
            _ => 0,
        };
        if years != 0 {
            self.years = whole
                .checked_mul(years)
                .and_then(|n| n.checked_add(self.years))
                .ok_or_else(field_error)?;
            let extra = (fract * f64::from(years) * 12.0).round_ties_even() as i32;
            self.rest.months = self.rest.months.checked_add(extra).ok_or_else(field_error)?;
            return Ok(());
        }
        let (days, fractional) = match field {
            Unit::Day => (whole, fract),
            Unit::Week => (whole.checked_mul(7).ok_or_else(field_error)?, fract * 7.0),
            Unit::Month => {
                self.rest.months = self.rest.months.checked_add(whole).ok_or_else(field_error)?;
                (0, fract * 30.0)
            }
            _ => return Err(invalid(input)),
        };
        self.rest.days = self
            .rest
            .days
            .checked_add(days)
            .and_then(|n| n.checked_add(fractional as i32))
            .ok_or_else(field_error)?;
        self.rest.micros = self
            .rest
            .micros
            .checked_add(fraction(fractional.fract(), DAY))
            .ok_or_else(field_error)?;
        Ok(())
    }
}

fn unique(used: &mut Vec<Unit>, fields: &[Unit], input: &str) -> Result<(), Error> {
    if fields.iter().any(|u| used.contains(u)) {
        return Err(invalid(input));
    }
    used.extend_from_slice(fields);
    Ok(())
}

fn integer(token: &str, input: &str) -> Result<i64, Error> {
    if token.is_empty() || !token.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid(input));
    }
    token.parse().map_err(|_| overflow(input))
}

fn decimal(token: &str, negative: bool, input: &str) -> Result<(i64, f64), Error> {
    let (whole, frac) = token.split_at(token.find('.').unwrap_or(token.len()));
    let raw = whole.strip_prefix(['-', '+']).unwrap_or(whole);
    if (raw.is_empty() && frac.len() < 2) || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid(input));
    }
    let number =
        if raw.is_empty() { 0 } else { whole.parse::<i64>().map_err(|_| overflow(input))? };
    let fraction =
        if frac.len() < 2 { 0.0 } else { frac.parse::<f64>().map_err(|_| invalid(input))? };
    if negative || token.starts_with('-') {
        Ok((if number > 0 { -number } else { number }, -fraction))
    } else {
        Ok((number, fraction))
    }
}

// DecodeInterval rounds fractions at the microsecond boundary, with exact
// half-microseconds rounded toward zero. Typmod rounding is separate.
#[expect(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    reason = "fractional input scaled by at most microseconds per day"
)]
fn fraction(frac: f64, scale: i64) -> i64 {
    let value = frac * scale as f64;
    let whole = value as i64;
    if value.fract().abs() > 0.5 { whole + if value < 0.0 { -1 } else { 1 } } else { whole }
}

impl Components {
    fn iso(&mut self, body: &str, input: &str) -> Result<(), Error> {
        if body.is_empty() {
            return Err(invalid(input));
        }
        let (date, clock) =
            body.split_once('T').map_or((body, None), |(date, clock)| (date, Some(clock)));
        if !date.is_empty() {
            self.iso_fields(date, false, input)?;
        }
        if let Some(time) = clock {
            if time.is_empty() {
                return Err(invalid(input));
            }
            self.iso_fields(time, true, input)?;
        }
        Ok(())
    }

    /// ISO 8601 alternative form uses positional fields, optionally
    /// separated by '-' (calendar) or ':' (clock).
    fn alternative(&mut self, text: &str, clock: bool, input: &str) -> Result<(), Error> {
        let (units, sep, width) = if clock {
            ([Unit::Hour, Unit::Minute, Unit::Second], ':', 6)
        } else {
            ([Unit::Year, Unit::Month, Unit::Day], '-', 8)
        };
        let negative = text.starts_with('-');
        let raw = text.strip_prefix(['-', '+']).unwrap_or(text);
        let n = raw.find('.').unwrap_or(raw.len());
        if n == width && raw[..n].bytes().all(|b| b.is_ascii_digit()) {
            let (prefix, suffix) = raw.split_at(n - 4);
            let (middle, last) = suffix.split_at(2);
            for (token, field) in [prefix, middle, last].into_iter().zip(units) {
                let (whole, frac) = decimal(token, negative, input)?;
                self.apply(field, whole, frac, input)?;
            }
            return Ok(());
        }
        for (i, token) in raw.split(sep).enumerate() {
            let field = *units.get(i).ok_or_else(|| invalid(input))?;
            let (whole, frac) = iso_number(token, input)?;
            if i == 0 && negative {
                self.apply(field, -whole, -frac, input)?;
            } else {
                self.apply(field, whole, frac, input)?;
            }
        }
        Ok(())
    }

    fn iso_fields(&mut self, mut text: &str, clock: bool, input: &str) -> Result<(), Error> {
        if !text.contains(['Y', 'M', 'W', 'D', 'H', 'S']) {
            return self.alternative(text, clock, input);
        }
        while !text.is_empty() {
            let split = text.find(['Y', 'M', 'W', 'D', 'H', 'S']).ok_or_else(|| invalid(input))?;
            let (number, rest) = text.split_at(split);
            let field = match (rest.as_bytes()[0], clock) {
                (b'Y', false) => Unit::Year,
                (b'M', false) => Unit::Month,
                (b'W', false) => Unit::Week,
                (b'D', false) => Unit::Day,
                (b'H', true) => Unit::Hour,
                (b'M', true) => Unit::Minute,
                (b'S', true) => Unit::Second,
                _ => return Err(invalid(input)),
            };
            let (whole, frac) = iso_number(number, input)?;
            self.apply(field, whole, frac, input)?;
            text = &rest[1..];
        }
        Ok(())
    }
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "an ISO field must be finite and below 1e15 before splitting"
)]
fn iso_number(token: &str, input: &str) -> Result<(i64, f64), Error> {
    let n = token.parse::<f64>().map_err(|_| invalid(input))?;
    if !n.is_finite() || n.abs() > 1e15 {
        return Err(overflow(input));
    }
    Ok((n as i64, n.fract()))
}
