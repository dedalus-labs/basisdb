#!/usr/bin/env python3
# Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
# SPDX-License-Identifier: MIT
"""Run the same Lean bag witnesses on disposable PostgreSQL and BasisDB servers."""

import os
import subprocess
import tempfile
from pathlib import Path

from qualify import ROOT, servers


def main() -> None:
    model = ROOT / "spec/lean"
    target = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")).resolve()
    subprocess.run(["cargo", "build", "--locked", "--bin", "bdb"], cwd=ROOT, check=True)
    subprocess.run(["lake", "build"], cwd=model, check=True)
    checker = model / ".lake/build/bin/checkPlans"
    with (
        tempfile.TemporaryDirectory(prefix="bdb-plans-", dir="/tmp") as tmp,
        servers(Path(tmp), target / "debug/bdb") as (basis, pg),
    ):
        for name, env in [("PostgreSQL", pg), ("BasisDB", basis)]:
            print(name, flush=True)
            subprocess.run([checker, "--pairs"], env=env, check=True, timeout=120)


if __name__ == "__main__":
    main()
