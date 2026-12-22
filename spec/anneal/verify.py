# Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
# SPDX-License-Identifier: MIT
"""Verify a BasisDB decision module with Google Anneal.

The watermark extraction omits the thiserror derive and display attributes.
The width and delete fixtures copy their production modules byte for byte.
None of these captures includes the surrounding crate or the deployed binary.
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
MODULES = {
    "width": ROOT / "basisdb-sql/src/catalog/width.rs",
    "deletes": ROOT / "basisdb-mvcc/src/txn/union.rs",
}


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
    parser.add_argument("--unit", choices=("watermark", *MODULES), default="watermark")
    parser.add_argument("--extract-only", action="store_true")
    args = parser.parse_args()
    args.output.mkdir(mode=0o700)
    fixture = HERE if args.unit == "watermark" else HERE / args.unit
    request = json.loads((fixture / "request.json").read_text())
    shutil.copyfile(fixture / "request.json", args.output / "request.json")
    proofs = {}
    for item in request["proof"]["sources"]:
        path = item["path"]
        if Path(path).name != path or not path.endswith(".lean"):
            raise ValueError(f"Expected a local Lean file, got {path!r}")
        contents = (fixture / path).read_bytes()
        proofs[item["module"], item["role"]] = hashlib.sha256(contents).hexdigest()
        (args.output / path).write_bytes(contents)
    if args.unit == "watermark":
        source = extract((ROOT / "basisdb-mvcc/src/store.rs").read_text()).encode()
    else:
        source = MODULES[args.unit].read_bytes()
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
    status = "crate_verified" if args.unit == "deletes" else "selected_unit_verified"
    if receipt["status"] != status:
        raise RuntimeError(receipt["status"])
    expected = [
        {"relative_path": "lib.rs", "sha256": hashlib.sha256(source).hexdigest()}
    ]
    if receipt["scope"] != request["scope"] or receipt["sources"] != expected:
        raise RuntimeError("Anneal verified a different unit or source")
    audit = receipt["audit"]
    audited = {(s["module"], s["role"]): s["sourceSha256"] for s in audit["sources"]}
    if not proofs.items() <= audited.items():
        raise RuntimeError("Anneal audited different Lean sources")
    if (
        receipt["taint_reasons"]
        or receipt["spec_warnings"]
        or audit["sorryDeclarations"]
    ):
        raise RuntimeError(
            "Anneal reported taints, specification warnings or admitted proofs"
        )
    kernels = {"nanoda_bin", "con-ron", "con-leche", "lean4lean"}
    if not audit["replay"] or set(audit["kernelsPassed"]) != kernels:
        raise RuntimeError("Incomplete kernel replay")


if __name__ == "__main__":
    main()
