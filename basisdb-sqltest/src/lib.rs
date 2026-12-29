//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Differential SQL checks: one generated statement stream runs on BasisDB
//! and on an oracle, SQLite or Postgres, and every outcome must agree.

pub mod engine;
pub mod exec;
pub mod generate;
pub mod slt;

use engine::{Class, Engine, Outcome, Pg, agree};
use generate::{Kind, Probe, Schema, Source};

/// The first statement on which the target and the oracle disagree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mismatch {
    pub statement: String,
    pub target: Outcome,
    pub oracle: Outcome,
}

/// What an agreeing run covered, so a run that checks nothing shows it.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct Tally {
    pub queries: usize,
    pub rows_returned: usize,
    pub rows_written: u64,
    pub refused: usize,
}

impl Tally {
    fn count(&mut self, outcome: &Outcome) {
        match outcome {
            Outcome::Rows(rows) => {
                self.queries += 1;
                self.rows_returned += rows.len();
            }
            Outcome::Affected(n) => self.rows_written += n,
            Outcome::Failed(_) => self.refused += 1,
            Outcome::Done | Outcome::Ambiguous(_) => {}
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    Agree {
        steps: usize,
        tally: Tally,
    },
    Differ {
        steps: usize,
        mismatch: Mismatch,
    },
    /// An engine could not say what a statement did, so the run stopped.
    Inconclusive {
        steps: usize,
        reason: String,
    },
}

/// Runs `steps` generated statements on both engines, over tables named
/// from `prefix`.
pub fn check(
    target: &mut dyn Engine,
    oracle: &mut dyn Engine,
    src: &mut impl Source,
    prefix: &str,
    steps: usize,
) -> Verdict {
    let mut schema = Schema::new(prefix);
    let mut tally = Tally::default();
    for step in 0..steps {
        let stmt = schema.statement(src);
        let (got, want) = (target.run(&stmt), oracle.run(&stmt));
        let ordered = matches!(stmt.kind, Kind::Query { ordered: true, .. });
        if let Some(verdict) = disagreement(step, &stmt.postgres, &got, &want, ordered) {
            return verdict;
        }
        tally.count(&want);
        if !matches!(want, Outcome::Failed(_)) {
            schema.apply(&stmt);
        }
    }
    Verdict::Agree { steps, tally }
}

fn disagreement(
    steps: usize,
    sql: &str,
    target: &Outcome,
    oracle: &Outcome,
    ordered: bool,
) -> Option<Verdict> {
    for outcome in [target, oracle] {
        if let Outcome::Ambiguous(reason) = outcome {
            return Some(Verdict::Inconclusive { steps, reason: reason.clone() });
        }
    }
    (!agree(target, oracle, ordered)).then(|| Verdict::Differ {
        steps,
        mismatch: Mismatch {
            statement: sql.to_owned(),
            target: target.clone(),
            oracle: oracle.clone(),
        },
    })
}

/// A PostgreSQL-only stream compares exact SQLSTATEs and observes row sets
/// after errors. In particular, two refusals of a required operation cannot pass.
pub fn check_postgres(
    target: &mut Pg,
    oracle: &mut Pg,
    src: &mut impl Source,
    prefix: &str,
    steps: usize,
) -> Verdict {
    let probes = match generate::generate_postgres(src, prefix, steps) {
        Ok(probes) => probes,
        Err(reason) => return Verdict::Inconclusive { steps: 0, reason },
    };
    let mut tally = Tally::default();
    for (step, Probe { sql, error }) in probes.enumerate() {
        let got = target.probe(&sql);
        let want = oracle.probe(&sql);
        if let Some(verdict) = disagreement(step, &sql, &got, &want, true) {
            return verdict;
        }
        let observed = match &want {
            Outcome::Failed(Class::SqlState(code)) => Some(code.as_str()),
            _ => None,
        };
        if observed != error {
            return Verdict::Inconclusive {
                steps: step,
                reason: format!(
                    "PostgreSQL returned {want:?} for {sql}. Expected SQLSTATE {}.",
                    error.unwrap_or("00000")
                ),
            };
        }
        tally.count(&want);
    }
    Verdict::Agree { steps, tally }
}
