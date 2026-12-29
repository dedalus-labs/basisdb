//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Render the calendar components without normalizing elapsed hours into days.

use super::{HOUR, Interval, IntervalStyle, MINUTE, SECOND};

impl Interval {
    /// Format all three components in the requested session style.
    pub fn format(self, style: IntervalStyle) -> String {
        if !self.is_finite() {
            return if self.micros < 0 { "-infinity".into() } else { "infinity".into() };
        }
        match style {
            IntervalStyle::Postgres => self.postgres(),
            IntervalStyle::PostgresVerbose => self.verbose(),
            IntervalStyle::SqlStandard => self.standard(),
            IntervalStyle::Iso8601 => self.iso(),
        }
    }

    fn split(self) -> [i64; 6] {
        [
            i64::from(self.months / 12),
            i64::from(self.months % 12),
            i64::from(self.days),
            self.micros / HOUR,
            self.micros / MINUTE % 60,
            self.micros % MINUTE,
        ]
    }

    fn postgres(self) -> String {
        let [year, mon, day, hour, min, s] = self.split();
        let mut fields = Vec::new();
        let mut negative = false;
        for (value, label) in [(year, "year"), (mon, "mon"), (day, "day")] {
            if value != 0 {
                let plus = if negative && value > 0 { "+" } else { "" };
                fields.push(format!("{plus}{value} {label}{}", plural(value)));
                negative = value < 0;
            }
        }
        if fields.is_empty() || self.micros != 0 {
            let sign = if self.micros < 0 {
                "-"
            } else if negative {
                "+"
            } else {
                ""
            };
            fields.push(format!("{sign}{:02}:{:02}:{}", hour.abs(), min.abs(), seconds(s, 2)));
        }
        fields.join(" ")
    }

    fn verbose(self) -> String {
        let [year, mon, day, hour, min, s] = self.split();
        let mut fields = vec!["@".to_owned()];
        let sign = self.split().into_iter().find(|v| *v != 0).map_or(0, i64::signum);
        for (value, label) in
            [(year, "year"), (mon, "mon"), (day, "day"), (hour, "hour"), (min, "min")]
        {
            if value != 0 {
                let n = value * sign;
                fields.push(format!("{n} {label}{}", plural(n)));
            }
        }
        if s != 0 {
            let minus = if s * sign < 0 { "-" } else { "" };
            let plural = if s.abs() == SECOND { "" } else { "s" };
            fields.push(format!("{minus}{} sec{plural}", seconds(s, 1)));
        }
        if sign == 0 {
            fields.push("0".to_owned());
        }
        if sign < 0 {
            fields.push("ago".to_owned());
        }
        fields.join(" ")
    }

    fn standard(self) -> String {
        let [year, mon, day, hour, min, s] = self.split();
        let years = self.months != 0;
        let days = self.days != 0 || self.micros != 0;
        if !years && !days {
            return "0".into();
        }
        let yearmonth = format!("{}-{}", year.abs(), mon.abs());
        let clock = format!("{}:{:02}:{}", hour.abs(), min.abs(), seconds(s, 2));
        let mixed = day != 0 && self.micros != 0 && day.signum() != self.micros.signum();
        if mixed || (years && days) {
            let a = if self.months < 0 { "-" } else { "+" };
            let b = if self.micros < 0 { "-" } else { "+" };
            return format!("{a}{yearmonth} {day:+} {b}{clock}");
        }
        let sign = if self.months < 0 || self.days < 0 || self.micros < 0 { "-" } else { "" };
        if years {
            format!("{sign}{yearmonth}")
        } else if day != 0 {
            format!("{sign}{} {clock}", day.abs())
        } else {
            format!("{sign}{clock}")
        }
    }

    fn iso(self) -> String {
        let [year, mon, day, hour, min, s] = self.split();
        let mut out = String::from("P");
        for (n, unit) in [(year, 'Y'), (mon, 'M'), (day, 'D')] {
            if n != 0 {
                out.push_str(&n.to_string());
                out.push(unit);
            }
        }
        if self.micros != 0 {
            out.push('T');
        }
        for (n, unit) in [(hour, 'H'), (min, 'M')] {
            if n != 0 {
                out.push_str(&n.to_string());
                out.push(unit);
            }
        }
        if s != 0 {
            if s < 0 {
                out.push('-');
            }
            out.push_str(&seconds(s, 1));
            out.push('S');
        }
        if out.len() == 1 {
            out.push_str("T0S");
        }
        out
    }
}

fn seconds(s: i64, width: usize) -> String {
    let n = s.abs();
    let (whole, fraction) = (n / SECOND, n % SECOND);
    if fraction == 0 {
        return format!("{whole:0width$}");
    }
    format!("{whole:0width$}.{fraction:06}").trim_end_matches('0').to_string()
}

fn plural(n: i64) -> &'static str {
    if n == 1 { "" } else { "s" }
}
