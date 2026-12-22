//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! `bdb-sqlcheck`: runs generated SQL on BasisDB and an oracle and reports
//! the first statement where they disagree, runs one statement for the
//! fault-injection driver, or runs sqllogictest files and reports how many
//! records pass.
#![allow(clippy::print_stdout, clippy::exit)]

use std::path::PathBuf;

use basisdb_sqltest::engine::{Engine, InProcess, Pg, Sqlite};
use basisdb_sqltest::exec::exec;
use basisdb_sqltest::slt::{self, Reasons, Summary};
use basisdb_sqltest::{Verdict, check, check_postgres};
use clap::{Parser, Subcommand, ValueEnum};
use miette::{IntoDiagnostic, Result};
use rand::SeedableRng;
use rand::rngs::StdRng;
use rayon::prelude::*;

#[derive(Parser)]
#[command(name = "bdb-sqlcheck", about = "Check BasisDB's SQL against SQLite or Postgres")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run one seeded statement stream on a target and an oracle.
    ///
    /// Exits 0 when they agree, 1 when they differ, and 2 when an engine
    /// could not say what a statement did.
    Diff {
        /// Shared SQL with SQLite, or strict PostgreSQL semantics over two live connections.
        #[arg(long, value_enum, default_value = "shared")]
        profile: Profile,
        /// `in-process`, or a `postgres://` URL of a BasisDB node.
        #[arg(long, env = "BDB_TEST_URL", hide_env_values = true, default_value = "in-process")]
        target: String,
        /// `sqlite`, or a `postgres://` URL of a Postgres server.
        #[arg(long, env = "BDB_TEST_ORACLE", hide_env_values = true, default_value = "sqlite")]
        oracle: String,
        #[arg(long)]
        seed: u64,
        #[arg(long, default_value_t = 60)]
        steps: usize,
        /// Tables are named from this prefix, so runs can share a database.
        #[arg(long, default_value = "t")]
        prefix: String,
    },
    /// Run one statement on a `postgres://` URL and print what it did as
    /// one JSON line. Exits 0 when it succeeded and 1 when it did not.
    Exec {
        #[arg(long)]
        target: String,
        sql: String,
    },
    /// Run sqllogictest files and print, per file, how many records passed,
    /// failed and were refused as unsupported.
    ///
    /// With --strict every file must have records and all must pass.
    Slt {
        #[arg(long)]
        strict: bool,
        #[arg(long, value_enum, default_value = "in-process")]
        target: SltTarget,
        /// How many refusal reasons to list, most frequent first.
        #[arg(long, default_value_t = 10)]
        reasons: usize,
        #[arg(required = true)]
        files: Vec<PathBuf>,
    },
}

#[derive(Clone, Copy, ValueEnum)]
enum Profile {
    Shared,
    Postgres,
}

/// Where sqllogictest files run. Only the in-process session exists today.
#[derive(Clone, Copy, ValueEnum)]
enum SltTarget {
    InProcess,
}

fn engine(spec: &str) -> Result<Box<dyn Engine>> {
    Ok(match spec {
        "in-process" => Box::new(InProcess::new().into_diagnostic()?),
        "sqlite" => Box::new(Sqlite::new().into_diagnostic()?),
        url => Box::new(Pg::connect(url).into_diagnostic()?),
    })
}

fn main() -> Result<()> {
    match Cli::parse().command {
        Command::Diff { target, oracle, seed, steps, prefix, profile } => {
            diff(&target, &oracle, seed, steps, &prefix, profile)
        }
        Command::Exec { target, sql } => {
            let answer = exec(&target, &sql).into_diagnostic()?;
            println!("{}", serde_json::to_string(&answer).into_diagnostic()?);
            std::process::exit(i32::from(!answer.ok))
        }
        Command::Slt { target: SltTarget::InProcess, reasons, files, strict } => {
            run_slt(&files, reasons, strict)
        }
    }
}

fn run_slt(files: &[PathBuf], top: usize, strict: bool) -> Result<()> {
    // Only files are independent. Preserve record order and collect in
    // input order so diagnostics are deterministic across worker counts.
    let results: Vec<_> = files
        .par_iter()
        .map(|path| {
            let mut reasons = Reasons::new();
            let report = slt::run_file(path, &mut reasons).into_diagnostic()?;
            Ok((report, reasons))
        })
        .collect::<Result<_>>()?;
    let mut reasons = Reasons::new();
    let mut reports = Vec::with_capacity(files.len());
    for (path, (report, counts)) in files.iter().zip(results) {
        for (reason, count) in counts {
            *reasons.entry(reason).or_default() += count;
        }
        reports.push((path.display().to_string(), report));
    }
    print!("{}", Summary { files: &reports, reasons: &reasons, top });
    if strict
        && reports.iter().any(|(_, r)| r.records == 0 || r.passed != r.records || r.skipped != 0)
    {
        miette::bail!(
            "SQL qualification requires every record to pass. See the per-file results above."
        );
    }
    Ok(())
}

fn diff(
    target: &str,
    oracle: &str,
    seed: u64,
    steps: usize,
    prefix: &str,
    profile: Profile,
) -> Result<()> {
    // Leave room for generated suffixes within the 63-byte identifier limit.
    let valid = !prefix.is_empty()
        && prefix.len() <= 55
        && prefix
            .bytes()
            .enumerate()
            .all(|(i, b)| b.is_ascii_alphabetic() || b == b'_' || (i > 0 && b.is_ascii_digit()));
    if !valid || steps == 0 {
        return report(
            seed,
            &Verdict::Inconclusive {
                steps: 0,
                reason:
                    "Use a nonempty SQL identifier prefix (at most 55 bytes) and positive steps."
                        .into(),
            },
        );
    }
    let mut src = StdRng::seed_from_u64(seed);
    let verdict = match profile {
        Profile::Shared => match (engine(target), engine(oracle)) {
            (Ok(mut target), Ok(mut oracle)) => {
                check(&mut *target, &mut *oracle, &mut src, prefix, steps)
            }
            (Err(e), _) | (_, Err(e)) => Verdict::Inconclusive { steps: 0, reason: e.to_string() },
        },
        Profile::Postgres => match (Pg::connect(target), Pg::connect(oracle)) {
            (Ok(mut target), Ok(mut oracle)) => {
                check_postgres(&mut target, &mut oracle, &mut src, prefix, steps)
            }
            (Err(e), _) | (_, Err(e)) => Verdict::Inconclusive { steps: 0, reason: e.to_string() },
        },
    };
    report(seed, &verdict)
}

fn report(seed: u64, verdict: &Verdict) -> Result<()> {
    let (code, report) = match verdict {
        Verdict::Agree { steps, tally } => {
            (0, serde_json::json!({ "seed": seed, "steps": steps, "tally": tally }))
        }
        Verdict::Differ { steps, mismatch } => (
            1,
            serde_json::json!({
                "seed": seed,
                "steps": steps,
                "statement": mismatch.statement,
                "target": format!("{:?}", mismatch.target),
                "oracle": format!("{:?}", mismatch.oracle),
            }),
        ),
        Verdict::Inconclusive { steps, reason } => {
            (2, serde_json::json!({ "seed": seed, "steps": steps, "inconclusive": reason }))
        }
    };
    println!("{report}");
    std::process::exit(code)
}
