//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Drives the `blind-deltas` binary through its command line, on databases
//! small enough to load in a moment.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use anyhow::{Context, Result, ensure};
use fs_err as fs;
use serde_json::Value;
use tempfile::TempDir;

const RESULTS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/results.jsonl");
const README: &str = include_str!("../README.md");

fn blind_deltas(args: &[&str]) -> Result<Output> {
    Ok(Command::new(env!("CARGO_BIN_EXE_blind-deltas")).args(args).output()?)
}

fn stdout(output: Output) -> Result<String> {
    let stderr = String::from_utf8_lossy(&output.stderr);
    ensure!(output.status.success(), "blind-deltas failed: {stderr}");
    Ok(String::from_utf8(output.stdout)?)
}

fn refusal(output: &Output) -> Result<String> {
    ensure!(!output.status.success(), "blind-deltas succeeded");
    Ok(String::from_utf8_lossy(&output.stderr).into_owned())
}

/// A loaded database of 8,192 keys and a place for its runs.
struct Loaded {
    dir: TempDir,
    dataset: &'static str,
}

impl Loaded {
    fn new(dataset: &'static str) -> Result<Self> {
        let loaded = Self { dir: TempDir::new()?, dataset };
        let dir = loaded.path("pristine");
        let args = ["load", "--dir", text(&dir)?, "--dataset", dataset];
        stdout(blind_deltas(&[&args[..], &["--key-count", "8192", "--files", "4"]].concat())?)?;
        Ok(loaded)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    /// Runs one cell for a second on a copy of `from`, left behind at `to`.
    fn run(&self, [from, to]: [&str; 2], [durability, mode]: [&str; 2]) -> Result<Output> {
        let stats = fs::read_to_string("/proc/diskstats")?;
        let device = stats.split_whitespace().nth(2).context("the host has no block device")?;
        self.run_on(device, [from, to], [durability, mode])
    }

    fn run_on(
        &self,
        device: &str,
        [from, to]: [&str; 2],
        [durability, mode]: [&str; 2],
    ) -> Result<Output> {
        let (pristine, dir) = (self.path(from), self.path(to));
        let paths = ["run", "--pristine", text(&pristine)?, "--dir", text(&dir)?];
        let window = ["--prewarm", "true", "--warmup-seconds", "0", "--measure-seconds", "1"];
        let workload = ["--dataset", self.dataset, "--keys", "zipf", "--key-count", "8192"];
        let cell = ["--size", "test", "--durability", durability, "--mode", mode, "--run", "1"];
        blind_deltas(&[&paths[..], &window, &workload, &cell, &["--device", device]].concat())
    }
}

fn text(path: &Path) -> Result<&str> {
    path.to_str().context("a temporary path is not UTF-8")
}

/// Invariant: the README publishes what the checked-in results say.
/// Witness: each table `summarize` prints from them appears in the README.
#[test]
fn readme_tables_match_the_results() -> Result<()> {
    let summary = stdout(blind_deltas(&["summarize", RESULTS])?)?;
    let tables: Vec<&str> = summary.split("\n\n").filter(|block| block.starts_with('|')).collect();
    ensure!(tables.len() == 2, "expected two tables, found {}", tables.len());
    for table in tables {
        ensure!(README.contains(table), "the README lacks this table:\n{table}");
    }
    Ok(())
}

/// Invariant: a blind write leaves the same value as a read-modify-write.
/// Witness: in every durability, both modes leave each sampled key at the
/// value computed without the merge operator.
#[test]
fn both_modes_leave_the_expected_values() -> Result<()> {
    for dataset in ["counters", "postings"] {
        let loaded = Loaded::new(dataset)?;
        for durability in ["sync", "batch", "no-wal"] {
            for mode in ["rmw", "blind"] {
                let copy = format!("{durability}-{mode}");
                let line = stdout(loaded.run(["pristine", &copy], [durability, mode])?)?;
                let outcome: Value = serde_json::from_str(&line)?;
                ensure!(outcome["mismatches"] == 0, "{line}");
                ensure!(outcome["ops"].as_u64() > Some(0), "{line}");
                ensure!(outcome["checked_keys"].as_u64() > Some(0), "{line}");
            }
        }
    }
    Ok(())
}

/// Invariant: a run whose values differ from the model fails.
/// Witness: a run on a database an earlier run wrote to holds that run's
/// adds as well, so it reports mismatches and exits with an error.
#[test]
fn a_wrong_value_fails_the_run() -> Result<()> {
    let loaded = Loaded::new("counters")?;
    stdout(loaded.run(["pristine", "written"], ["no-wal", "blind"])?)?;
    let second = loaded.run(["written", "second"], ["no-wal", "blind"])?;
    ensure!(refusal(&second)?.contains("checked keys differ from the model"));
    let outcome: Value = serde_json::from_slice(&second.stdout)?;
    ensure!(outcome["mismatches"].as_u64() > Some(0));
    Ok(())
}

/// Invariant: a device the kernel does not know fails the run at once.
/// Witness: the run exits with the device's name. Reading the counters only
/// after the writers start would hang it, since nothing stops them.
#[test]
fn an_unknown_device_fails_the_run() -> Result<()> {
    let loaded = Loaded::new("counters")?;
    let output = loaded.run_on("no-such-disk", ["pristine", "run"], ["sync", "rmw"])?;
    ensure!(refusal(&output)?.contains("no device no-such-disk"));
    Ok(())
}

/// Invariant: the summary never hides a failed run or a missing mode.
/// Witness: it refuses the checked-in results once one run reports a
/// mismatch, and once every blind run is gone.
#[test]
fn the_summary_refuses_bad_results() -> Result<()> {
    let dir = TempDir::new()?;
    let path = dir.path().join("results.jsonl");
    let results = fs::read_to_string(RESULTS)?;

    fs::write(&path, results.replacen("\"mismatches\":0", "\"mismatches\":1", 1))?;
    let failed = blind_deltas(&["summarize", text(&path)?])?;
    ensure!(refusal(&failed)?.contains("Counters-Uniform fits Sync Rmw"));
    ensure!(failed.stdout.is_empty());

    let rmw: Vec<&str> = results.lines().filter(|line| line.contains("\"mode\":\"rmw\"")).collect();
    fs::write(&path, rmw.join("\n"))?;
    let missing = blind_deltas(&["summarize", text(&path)?])?;
    ensure!(refusal(&missing)?.contains("has no Blind runs"));
    Ok(())
}
