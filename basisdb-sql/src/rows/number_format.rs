//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Integer pictures for PostgreSQL's C locale. Compile field widths before
//! printing so quoted text, grouping and signs never consume digit positions.

use super::RowError;
use crate::SqlError;
use crate::logical::LType;
use basisdb_mvcc::Value;

pub(super) fn integer_format(value: i64, ty: LType, pattern: &str) -> Result<Value, RowError> {
    let picture = Picture::parse(pattern)?;
    if picture.scientific {
        return Ok(Value::Str(scientific(value, picture.after)));
    }
    let ty = if ty == LType::Int2 { LType::Int4 } else { ty };
    // V scales at the SQL width of the input, including the power of ten.
    let range = || SqlError::IntegerRange(ty);
    let power = u32::try_from(picture.scale).map_err(|_| range())?;
    let factor = 10_i64.checked_pow(power).ok_or_else(range)?;
    ty.check_integer(factor)?;
    let scaled = value.checked_mul(factor).ok_or_else(range)?;
    ty.check_integer(scaled)?;
    Ok(Value::Str(picture.render(scaled)))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Item {
    Digit,
    Decimal,
    Group,
    Literal(char),
    Minus,
    Plus,
    Sign,
    Ordinal(bool),
    Roman(bool),
}

#[derive(Default, PartialEq, Eq)]
enum Section {
    #[default]
    Whole,
    Fraction,
    Scale,
}

#[derive(Default, PartialEq, Eq)]
enum Sign {
    #[default]
    Automatic,
    Brackets,
    Fixed,
    Anchored(usize),
}

#[derive(Default)]
struct Picture {
    items: Vec<Item>,
    before: usize,
    after: usize,
    first_zero: Option<usize>,
    last_zero: usize,
    section: Section,
    scale: usize,
    fill: bool,
    sign: Sign,
    scientific: bool,
}

impl Picture {
    fn parse(pattern: &str) -> Result<Self, RowError> {
        let mut picture = Self::default();
        let mut chars = pattern.chars().peekable();
        let mut quoted = false;
        let invalid = || RowError::Unsupported(format!("integer format {pattern}"));
        while let Some(ch) = chars.next() {
            if ch == '\\' && (quoted || chars.peek() == Some(&'"')) {
                picture.items.push(Item::Literal(chars.next().ok_or_else(invalid)?));
            } else if ch == '"' {
                quoted = !quoted;
            } else if quoted {
                picture.items.push(Item::Literal(ch));
            } else if matches!(ch, 'E' | 'e') {
                if !chars.by_ref().take(3).eq([ch; 3]) || chars.peek().is_some() {
                    return Err(invalid());
                }
                picture.scientific = true;
            } else {
                let pair = [ch, chars.peek().copied().unwrap_or_default()];
                if picture.modifier(pair) {
                    chars.next();
                } else {
                    picture.field(ch).ok_or_else(invalid)?;
                }
            }
        }
        if quoted {
            return Err(invalid());
        }
        if picture.scientific
            && (picture.fill
                || picture.sign != Sign::Automatic
                || picture.section == Section::Scale
                || picture.items.iter().any(|item| !matches!(item, Item::Digit | Item::Decimal)))
        {
            return Err(invalid());
        }
        Ok(picture)
    }

    fn modifier(&mut self, pair: [char; 2]) -> bool {
        let lower = pair[0].is_ascii_lowercase();
        match pair.map(|c| c.to_ascii_uppercase()) {
            ['F', 'M'] => self.fill = true,
            ['P', 'R'] if self.sign == Sign::Automatic => self.sign = Sign::Brackets,
            ['P', 'L'] => self.items.push(Item::Plus),
            ['M', 'I'] | ['S', 'G'] if self.sign == Sign::Automatic => {
                self.sign = Sign::Fixed;
                self.items.push(if pair[0].eq_ignore_ascii_case(&'M') {
                    Item::Minus
                } else {
                    Item::Sign
                });
            }
            ['T', 'H'] => self.items.push(Item::Ordinal(lower)),
            ['R', 'N'] => self.items.push(Item::Roman(lower)),
            _ => return false,
        }
        true
    }

    fn field(&mut self, ch: char) -> Option<()> {
        match ch.to_ascii_uppercase() {
            '9' | '0' if self.sign != Sign::Brackets => {
                if self.section == Section::Fraction {
                    self.after += 1;
                    if ch == '0' {
                        self.last_zero = self.after;
                    }
                } else {
                    if ch == '0' {
                        // V shifts only optional 9 positions. Required zeros
                        // stay in the pre-scale field, even after a 9.
                        self.first_zero.get_or_insert(self.before - self.scale);
                    }
                    self.before += 1;
                    self.scale += usize::from(self.section == Section::Scale && ch == '9');
                }
                self.items.push(Item::Digit);
            }
            'D' | '.' if self.section == Section::Whole => {
                self.section = Section::Fraction;
                self.items.push(Item::Decimal);
            }
            'V' if self.section == Section::Whole => self.section = Section::Scale,
            'S' if self.sign == Sign::Automatic => self.sign = Sign::Anchored(self.before),
            'G' | ',' => self.items.push(Item::Group),
            'L' => self.items.push(Item::Literal(' ')),
            'B' => {}
            c if c.is_ascii_alphanumeric() || c == '.' => return None,
            _ => self.items.push(Item::Literal(ch)),
        }
        Some(())
    }

    fn signs(&self, negative: bool) -> (&'static str, &'static str) {
        let pad = if self.fill { "" } else { " " };
        let sign = if negative { "-" } else { "+" };
        match self.sign {
            Sign::Automatic => (if negative { "-" } else { pad }, ""),
            Sign::Brackets if negative => ("<", ">"),
            Sign::Brackets => (pad, pad),
            Sign::Fixed => ("", ""),
            Sign::Anchored(position) if position == self.before => ("", sign),
            Sign::Anchored(_) => (sign, ""),
        }
    }

    fn render(&self, value: i64) -> String {
        let digits = value.unsigned_abs().to_string();
        let overflow = digits.len() > self.before;
        let pad = self.before.saturating_sub(digits.len());
        let mut first = pad.min(self.first_zero.unwrap_or(self.before));
        let places = if self.fill && !overflow { self.last_zero } else { self.after };
        if value == 0 && places > 0 && self.first_zero.is_none() {
            first = self.before;
        }
        let (prefix, suffix) = self.signs(value < 0);
        let mut output = String::with_capacity(self.items.len() + 2);
        let mut position = 0;
        for &item in &self.items {
            // S and PR hug the number. MI, PL and SG occupy literal positions.
            if (item == Item::Digit && position == first && first < self.before)
                || (item == Item::Decimal && first == self.before)
            {
                output.push_str(prefix);
            }
            match item {
                Item::Digit if overflow => output.push('#'),
                Item::Digit if position < first => {
                    output.push_str(if self.fill { "" } else { " " });
                }
                Item::Digit if (pad..self.before).contains(&position) => {
                    output.push(char::from(digits.as_bytes()[position - pad]));
                }
                Item::Digit if position < self.before + places => output.push('0'),
                Item::Decimal if self.after > 0 || overflow => output.push('.'),
                Item::Group if position > first && position <= self.before + places => {
                    output.push(',');
                }
                Item::Minus if value < 0 => output.push('-'),
                Item::Plus if value >= 0 => output.push('+'),
                Item::Minus | Item::Plus | Item::Group if !self.fill => output.push(' '),
                Item::Sign => output.push(if value < 0 { '-' } else { '+' }),
                Item::Ordinal(lower)
                    if value >= 0 && self.section != Section::Fraction && !overflow =>
                {
                    output.push_str(ordinal(value, lower));
                }
                Item::Roman(lower) => output.push_str(&roman(value, lower, self.fill)),
                Item::Literal(ch) => output.push(ch),
                _ => {}
            }
            if item == Item::Digit {
                position += 1;
                if position == self.before + self.after {
                    output.push_str(suffix);
                }
            }
        }
        output
    }
}

fn ordinal(value: i64, lower: bool) -> &'static str {
    let suffix = match (value % 100, value % 10) {
        (11..=13, _) => 0,
        (_, tail @ 1..=3) => tail,
        _ => 0,
    };
    match (suffix, lower) {
        (1, true) => "st",
        (1, false) => "ST",
        (2, true) => "nd",
        (2, false) => "ND",
        (3, true) => "rd",
        (3, false) => "RD",
        (_, true) => "th",
        (_, false) => "TH",
    }
}

fn roman(mut n: i64, lower: bool, fill: bool) -> String {
    if !(1..=3999).contains(&n) {
        return "#".repeat(15);
    }
    let mut text = String::new();
    for (amount, label) in [
        (1000, "M"),
        (900, "CM"),
        (500, "D"),
        (400, "CD"),
        (100, "C"),
        (90, "XC"),
        (50, "L"),
        (40, "XL"),
        (10, "X"),
        (9, "IX"),
        (5, "V"),
        (4, "IV"),
        (1, "I"),
    ] {
        while n >= amount {
            n -= amount;
            text.push_str(label);
        }
    }
    if lower {
        text.make_ascii_lowercase();
    }
    if fill { text } else { format!("{text:>15}") }
}

/// Round in decimal, preserving all 19 digits of a bigint. PostgreSQL
/// chooses the exponent before rounding, so the mantissa can reach 10.
fn scientific(value: i64, places: usize) -> String {
    let magnitude = value.unsigned_abs();
    let mut digits = magnitude.to_string();
    let exponent = digits.len() - 1;
    if places < exponent {
        let divisor = (places..exponent).fold(1_u64, |p, _| p * 10);
        let round = u64::from(magnitude % divisor >= divisor / 2);
        digits = (magnitude / divisor + round).to_string();
    } else {
        digits.extend(std::iter::repeat_n('0', places - exponent));
    }
    if places > 0 {
        digits.insert(digits.len() - places, '.');
    }
    let sign = if value < 0 { '-' } else { ' ' };
    format!("{sign}{digits}e+{exponent:02}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signs_padding_and_separators_follow_the_picture() -> Result<(), RowError> {
        for (number, pattern, expected) in [
            (7, "9G999", "     7"),
            (1, "9V09", "  10"),
            (-45, "99V900", "  -450"),
            (1, "FM9V009", "010"),
            (-7, "MI999", "-  7"),
            (-7, "999PL", "  -7 "),
            (7, "999S", "  7+"),
            (7, "S999", "  +7"),
            (7, "9SG99", " + 7"),
            (7, "999.99PR", "   7.00 "),
            (-7, "999.99PR", "  <7.00>"),
            (-45, "0,009", "-0,045"),
            (7, "L999.999", "    7.000"),
            (7, "FM999.090", "7.000"),
            (0, "FM999.099", ".0"),
            (0, "FM999.999", "0."),
            (0, "999.999", "    .000"),
            (1234, "9G999D999G999", " 1,234.000,000"),
            (-1234, "99.99TH", "-##.##"),
            (45, r#"999"X"99"#, "   X 45"),
            (1234, r#"99"\"99\""99"#, " 12\"99\"34"),
        ] {
            let got = integer_format(number, LType::Int, pattern)?;
            assert_eq!(got, Value::Str(expected.into()), "{number} {pattern}");
        }
        Ok(())
    }

    #[test]
    fn specialized_formats_preserve_integer_precision() -> Result<(), RowError> {
        for (number, pattern, expected) in [
            (11, "FM999TH", "11TH"),
            (21, "FM999th", "21st"),
            (22, "FM999th", "22nd"),
            (23, "FM999THPR", "23RD"),
            (-23, "FM999THPR", "<23>"),
            (1234, "FMrn", "mccxxxiv"),
            (7, "rn", "            vii"),
            (4000, "FMRN", "###############"),
            (-45, "9.99eeee", "-4.50e+01"),
            (9995, "9.99EEEE", " 10.00e+03"),
            (i64::MIN, "9.999999999999999999EEEE", "-9.223372036854775808e+18"),
            (i64::MAX, "9999999999999999999", " 9223372036854775807"),
        ] {
            let got = integer_format(number, LType::Int, pattern)?;
            assert_eq!(got, Value::Str(expected.into()), "{number} {pattern}");
        }
        Ok(())
    }

    #[test]
    fn scale_checks_both_the_multiplier_and_the_product() -> Result<(), RowError> {
        for (number, pattern) in
            [(0, "9V9999999999"), (3, "9V999999999"), (i64::from(i32::MIN), "9V9")]
        {
            assert!(matches!(
                integer_format(number, LType::Int4, pattern),
                Err(RowError::Input(SqlError::IntegerRange(LType::Int4)))
            ));
        }
        assert_eq!(integer_format(3, LType::Int, "9V999999999")?, Value::Str(" 3000000000".into()));
        assert!(matches!(integer_format(1, LType::Int, "9V9.99"), Err(RowError::Unsupported(_))));
        Ok(())
    }
}
