//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Turns the runs' JSON lines into the README's Markdown tables: the median
//! of each cell's runs, with the lowest and highest beside it.

use std::fmt;
use std::path::Path;

use fs_err as fs;

use crate::cell::Mode;
use crate::error::{Error, Result};
use crate::outcome::Outcome;

type Metric = fn(&Outcome) -> f64;

/// The measured columns of the first table.
const COLUMNS: [(&str, Metric); 8] = [
    ("ops/s", |run| run.speed().ops_per_second()),
    ("p50 us", |run| run.speed().p50_us()),
    ("p99 us", |run| run.speed().p99_us()),
    ("read IOPS", |run| run.usage().read_iops()),
    ("read MB/s", |run| run.usage().read_mb_per_second()),
    ("write IOPS", |run| run.usage().write_iops()),
    ("write MB/s", |run| run.usage().write_mb_per_second()),
    ("CPU %", |run| run.usage().cpu_percent()),
];

pub struct Summary {
    comparisons: Vec<Comparison>,
}

impl Summary {
    /// Reads a results file. It refuses one that holds a failed run, or a
    /// workload that ran in one mode only.
    pub fn read(path: &Path) -> Result<Self> {
        let text = fs::read_to_string(path)?;
        let runs: Vec<Outcome> =
            text.lines().map(serde_json::from_str).collect::<Result<_, _>>()?;
        let failed: Vec<String> = runs
            .iter()
            .filter(|run| run.check().verdict().is_err())
            .map(|run| format!("{} {:?}", run.cell().workload(), run.cell().mode()))
            .collect();
        if !failed.is_empty() {
            return Err(Error::FailedRuns { cells: failed.join(", ") });
        }
        let mut workloads: Vec<String> = Vec::new();
        for workload in runs.iter().map(|run| run.cell().workload()) {
            if !workloads.contains(&workload) {
                workloads.push(workload);
            }
        }
        let comparisons = workloads
            .into_iter()
            .map(|workload| Comparison::new(workload, &runs))
            .collect::<Result<_>>()?;
        Ok(Self { comparisons })
    }
}

impl fmt::Display for Summary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "| Cell | Runs |")?;
        for (name, _) in COLUMNS {
            write!(f, " {name} |")?;
        }
        writeln!(f, " keys checked |\n|{}", "---|".repeat(COLUMNS.len() + 3))?;
        for Comparison { workload, rmw, blind } in &self.comparisons {
            writeln!(f, "| {workload} Rmw | {rmw}")?;
            writeln!(f, "| {workload} Blind | {blind}")?;
        }

        writeln!(
            f,
            "\n| Workload and durability | rmw ops/s | blind ops/s | blind / rmw | rmw read IOPS | blind read IOPS |"
        )?;
        writeln!(f, "|{}", "---|".repeat(6))?;
        for comparison in &self.comparisons {
            writeln!(f, "{comparison}")?;
        }

        writeln!(f, "\nCompaction, from the median run of each cell:\n")?;
        for Comparison { workload, rmw, blind } in &self.comparisons {
            writeln!(f, "- {workload} Rmw: {}", rmw.median().compaction())?;
            writeln!(f, "- {workload} Blind: {}", blind.median().compaction())?;
        }
        Ok(())
    }
}

/// One workload and durability in both modes. It prints as a row of the
/// second table.
struct Comparison {
    workload: String,
    rmw: Runs,
    blind: Runs,
}

impl Comparison {
    fn new(workload: String, runs: &[Outcome]) -> Result<Self> {
        let select = |mode: Mode| {
            let mut selected: Vec<Outcome> = runs
                .iter()
                .filter(|run| run.cell().mode() == mode && run.cell().workload() == workload)
                .cloned()
                .collect();
            if selected.is_empty() {
                return Err(Error::MissingMode { workload: workload.clone(), mode });
            }
            selected
                .sort_by(|a, b| a.speed().ops_per_second().total_cmp(&b.speed().ops_per_second()));
            Ok(Runs(selected))
        };
        let (rmw, blind) = (select(Mode::Rmw)?, select(Mode::Blind)?);
        Ok(Self { workload, rmw, blind })
    }
}

impl fmt::Display for Comparison {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ops = |runs: &Runs| runs.spread(|run| run.speed().ops_per_second()).median;
        let reads = |runs: &Runs| runs.spread(|run| run.usage().read_iops()).median;
        write!(
            f,
            "| {} | {} | {} | {:.1}x | {} | {} |",
            self.workload,
            Number(ops(&self.rmw)),
            Number(ops(&self.blind)),
            ops(&self.blind) / ops(&self.rmw),
            Number(reads(&self.rmw)),
            Number(reads(&self.blind)),
        )
    }
}

/// The runs of one cell, at least one, slowest first. They print as the
/// measured columns of the first table.
struct Runs(Vec<Outcome>);

impl Runs {
    /// The run with the median throughput.
    fn median(&self) -> &Outcome {
        &self.0[self.0.len() / 2]
    }

    fn spread(&self, metric: Metric) -> Spread {
        let mut values: Vec<f64> = self.0.iter().map(metric).collect();
        values.sort_by(f64::total_cmp);
        Spread { median: values[values.len() / 2], low: values[0], high: values[values.len() - 1] }
    }
}

impl fmt::Display for Runs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} |", self.0.len())?;
        for (_, metric) in COLUMNS {
            let Spread { median, low, high } = self.spread(metric);
            write!(f, " {} ({}-{}) |", Number(median), Number(low), Number(high))?;
        }
        write!(f, " {} |", self.median().check().checked_keys())
    }
}

struct Spread {
    median: f64,
    low: f64,
    high: f64,
}

/// One decimal below ten, and whole with thousands separated above.
struct Number(f64);

impl fmt::Display for Number {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0 < 10.0 {
            return write!(f, "{:.1}", self.0);
        }
        let digits = format!("{:.0}", self.0.round());
        for (index, digit) in digits.chars().enumerate() {
            if index > 0 && (digits.len() - index).is_multiple_of(3) {
                write!(f, ",")?;
            }
            write!(f, "{digit}")?;
        }
        Ok(())
    }
}
