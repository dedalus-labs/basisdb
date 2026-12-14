# Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
# SPDX-License-Identifier: MIT
"""Verify the MVCC watermark check or SQL integer guard with Google Anneal.

The watermark extraction omits the thiserror derive and display attributes.
The width fixture is a byte-for-byte copy of the production module. The proof
covers its selected function, not its callers or the deployed binary.
"""

import argparse
import hashlib
import json
import re
import shutil
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]


def extract(source: str) -> str:
    def item(pattern: str) -> str:
        matches = re.findall(pattern, source, re.MULTILINE | re.DOTALL)
        if len(matches) != 1:
            raise ValueError(f"Expected exactly one Rust item matching {pattern}")
        return matches[0]

    alias = item(r"^pub type Version = u64;$")
    enum = item(r"^pub enum VersionError \{.*?^\}$")
    enum = re.sub(r"^ +#\[error.*\]\n", "", enum, flags=re.MULTILINE)
    body = item(r"^fn check_watermark\(.*?^\}$")
    return f"{alias}\n{enum}\n\n{body}\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "output", type=Path, help="fresh directory for capture and receipt"
    )
    parser.add_argument("--unit", choices=("watermark", "width"), default="watermark")
    parser.add_argument("--extract-only", action="store_true")
    args = parser.parse_args()
    args.output.mkdir(mode=0o700)
    fixture = HERE / "width" if args.unit == "width" else HERE
    for name in ("Spec.lean", "Proof.lean", "request.json"):
        shutil.copyfile(fixture / name, args.output / name)
    if args.unit == "width":
        source = (ROOT / "basisdb-sql/src/catalog/width.rs").read_bytes()
    else:
        source = extract((ROOT / "basisdb-mvcc/src/store.rs").read_text()).encode()
    (args.output / "lib.rs").write_bytes(source)
    if args.extract_only:
        return
    subprocess.run(
        [
            "cargo",
            "anneal",
            "verify",
            "--request",
            "request.json",
            "--paranoid-quorum",
            "--lean-memory-mb",
            "6144",
            "--receipt-out",
            "receipt.json",
        ],
        cwd=args.output,
        check=True,
    )
    receipt = json.loads((args.output / "receipt.json").read_text())
    if receipt["status"] != "selected_unit_verified":
        raise RuntimeError(receipt["status"])
    request = json.loads((fixture / "request.json").read_text())
    expected = [
        {"relative_path": "lib.rs", "sha256": hashlib.sha256(source).hexdigest()}
    ]
    if receipt["scope"] != request["scope"] or receipt["sources"] != expected:
        raise RuntimeError("Anneal verified a different unit or source")
    if receipt["taint_reasons"] or receipt["audit"]["sorryDeclarations"]:
        raise RuntimeError("Anneal reported taints or admitted proofs")


if __name__ == "__main__":
    main()
