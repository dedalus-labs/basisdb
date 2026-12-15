//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Interpret date fields only after identifying explicit years and month names.

use chrono::Month;

use super::TemporalError;
use super::date::{DateOrder, JULIAN_EPOCH, civil_days};

pub(super) fn parse(input: &str, text: &str, order: DateOrder) -> Result<i64, TemporalError> {
    let invalid = || TemporalError::Invalid { ty: "date", input: input.into() };
    if let Some(julian) = text.strip_prefix(['J', 'j'])
        && julian.starts_with(|c: char| c.is_ascii_digit())
    {
        return Ok(i64::from(julian.parse::<u32>().map_err(|_| invalid())?) - JULIAN_EPOCH);
    }
    let (body, bc) = match text.rsplit_once(char::is_whitespace) {
        Some((body, era)) if era.eq_ignore_ascii_case("bc") => (body.trim_end(), true),
        Some((body, era)) if era.eq_ignore_ascii_case("ad") => (body.trim_end(), false),
        _ => (text, false),
    };
    if body.len() > 128
        || body.starts_with(['-', '+'])
        || (body.contains('-') && body.contains('/'))
    {
        return Err(invalid());
    }
    let fields: Vec<_> =
        body.split(['-', '/', ' ', ',', '.', '\t']).filter(|s| !s.is_empty()).collect();
    let (y, m, d) = match fields.as_slice() {
        [digits] if digits.bytes().all(|b| b.is_ascii_digit()) && digits.len() >= 6 => {
            let (year, rest) = digits.split_at(digits.len() - 4);
            (year, number(&rest[..2], input)?, &rest[2..])
        }
        [year, ordinal] if year.len() >= 3 && ordinal.len() == 3 => {
            let y = year_number(year, bc, input)?;
            let n = number(ordinal, input)?;
            if !(1..=366).contains(&n) {
                return Err(invalid());
            }
            let start = civil_days(y, 1, 1).ok_or_else(invalid)?;
            return Ok(start + i64::from(n) - 1);
        }
        [a, b, c] => order_fields([a, b, c], order, input)?,
        _ => return Err(invalid()),
    };
    let year = year_number(y, bc, input)?;
    let day = number(d, input)?;
    if !(1..=12).contains(&m) || !(1..=31).contains(&day) {
        return Err(TemporalError::MonthDay(input.to_owned()));
    }
    civil_days(year, m, day).ok_or_else(|| TemporalError::Range(input.to_owned()))
}

fn number(token: &str, input: &str) -> Result<u32, TemporalError> {
    if !token.bytes().all(|b| b.is_ascii_digit()) {
        return Err(TemporalError::Invalid { ty: "date", input: input.into() });
    }
    token.parse().map_err(|_| TemporalError::Range(input.into()))
}

fn year_number(token: &str, bc: bool, input: &str) -> Result<i32, TemporalError> {
    let y = i32::try_from(number(token, input)?).map_err(|_| TemporalError::Range(input.into()))?;
    match (bc, token.len(), y) {
        (false, 1 | 2, _) => Ok(y + if y < 70 { 2000 } else { 1900 }),
        (_, _, 0) => Err(TemporalError::Range(input.into())),
        (true, _, _) => Ok(1 - y),
        _ => Ok(y),
    }
}

fn order_fields<'a>(
    fields: [&'a str; 3],
    order: DateOrder,
    input: &str,
) -> Result<(&'a str, u32, &'a str), TemporalError> {
    let [a, b, c] = fields;
    let invalid = || TemporalError::Invalid { ty: "date", input: input.into() };
    let year_first = |s: &str| s.len() >= 3 || order == DateOrder::Ymd;
    // A named month removes ambiguity. A leading day is still allowed
    // in YMD mode when the final token is an unambiguous long year.
    let named = |s: &str| s.parse::<Month>().ok().map(|m| m.number_from_month());
    let numeric = if let Some(month) = named(a) {
        Some((b, month, c))
    } else if let Some(month) = named(b) {
        if !year_first(a)
            && order == DateOrder::Mdy
            && input.contains(' ')
            && number(a, input)? > 31
        {
            return Err(invalid());
        }
        Some((a, month, c))
    } else if let Some(month) = named(c) {
        if !year_first(a) || input.contains(['-', '/']) || number(b, input)? > 31 {
            return Err(invalid());
        }
        Some((a, month, b))
    } else {
        None
    };
    if let Some((first, month, last)) = numeric {
        return Ok(if first.len() >= 3 || (year_first(first) && last.len() <= 2) {
            (first, month, last)
        } else {
            (last, month, first)
        });
    }
    if year_first(a) {
        Ok((a, number(b, input)?, c))
    } else if order == DateOrder::Dmy {
        Ok((c, number(b, input)?, a))
    } else {
        Ok((c, number(a, input)?, b))
    }
}
