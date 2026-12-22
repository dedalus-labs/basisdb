//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Measures blind merge writes against read-modify-write on a disk-backed LSM
//! tree. See README.md for the question, the method and the results.
#![forbid(unsafe_code)]
#![expect(
    clippy::disallowed_types,
    clippy::disallowed_methods,
    reason = "A benchmark reads the real clock and sleeps through its window."
)]

mod cell;
mod dataset;
mod error;
mod host;
mod keys;
mod load;
mod merge;
mod outcome;
mod run;
mod store;
mod summary;
mod value;
mod writer;

use std::path::PathBuf;

use clap::{Parser, Subcommand};

use crate::load::Load;
use crate::run::Run;
use crate::summary::Summary;

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Write a fully compacted database of base values. Prints one JSON line.
    Load(Load),
    /// Measure one run of one cell. Prints one JSON line, and fails after
    /// printing it when any checked key differs from the model.
    Run(Run),
    /// Print the Markdown tables for a file of run JSON lines.
    Summarize { results: PathBuf },
}

#[expect(clippy::print_stdout, reason = "The command's output is its result.")]
fn main() -> anyhow::Result<()> {
    match Cli::parse().command {
        Command::Load(load) => println!("{}", serde_json::to_string(&load.run()?)?),
        Command::Run(run) => {
            let outcome = run.run()?;
            println!("{}", serde_json::to_string(&outcome)?);
            outcome.check().verdict()?;
        }
        Command::Summarize { results } => print!("{}", Summary::read(&results)?),
    }
    Ok(())
}
