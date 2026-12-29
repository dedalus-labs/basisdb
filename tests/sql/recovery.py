#!/usr/bin/env python3
# Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
# SPDX-License-Identifier: MIT
"""Check committed and rejected SQL writes on the same disk after SIGKILL."""

import os
import re
import select
import signal
import subprocess
import tempfile
import time
from pathlib import Path

import tomllib
from qualify import ROOT, provision, serve_node, stop

READ = "SELECT id FROM grants WHERE tenant='blue' ORDER BY id"
DUPLICATE = "INSERT INTO grants VALUES (6, 'blue', 'Alice')"
NONPOSITIVE_IDS = "SELECT id FROM readings WHERE id<=0"


def check(
    client: dict[str, str], sql: str, expected: str = "", state: str = "00000"
) -> None:
    result = subprocess.run(
        [
            "psql",
            "-XqAtw",
            "-v",
            "ON_ERROR_STOP=off",
            "-c",
            sql,
            "-c",
            r"\echo :SQLSTATE",
        ],
        env=client,
        check=True,
        timeout=10,
        text=True,
        capture_output=True,
    )
    if result.stdout != expected + state + "\n":
        raise AssertionError(f"{sql}\n{result.stdout}\n{result.stderr}")


def reject_stale_writer(client: dict[str, str]) -> None:
    """Reject a write even when the scanned range is empty again at commit."""
    psql = ["psql", "-XAtw", "-v", "ON_ERROR_STOP=on"]
    scan = "BEGIN; SELECT count(*) FROM readings WHERE id<0"
    insert = "INSERT INTO readings VALUES (-1,1)"
    delete = "DELETE FROM readings WHERE id=-1"
    with subprocess.Popen(
        [*psql, "-q", "-c", scan, "-f", "-"],
        env=client,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    ) as writer:
        try:
            # The count proves the scan finished before the other session writes.
            assert writer.stdout is not None
            if not select.select([writer.stdout], [], [], 10)[0]:
                raise TimeoutError(scan)
            count = writer.stdout.readline()
            if count != "0\n":
                raise AssertionError(f"{scan} expected 0, got {count!r}")
            changes = subprocess.check_output(
                [*psql, "-c", insert, "-c", delete], env=client, text=True, timeout=10
            )
            if changes != "INSERT 0 1\nDELETE 1\n":
                raise AssertionError(f"expected one insert and delete, got {changes!r}")
            result, error = writer.communicate(
                "INSERT INTO readings VALUES (0,2);\n"
                "\\echo :ROW_COUNT\n"
                "\\set ON_ERROR_STOP off\n"
                "COMMIT;\n"
                "\\echo :SQLSTATE\n",
                timeout=10,
            )
        finally:
            stop(writer)
    if writer.returncode:
        raise AssertionError(error)
    if result != "1\n40001\n":
        raise AssertionError(
            f"expected 1 row and COMMIT 40001, got {result!r}\n{error}"
        )


def reopen(tmp: Path, bdb: Path, mode: str) -> None:
    node, client, _ = provision(tmp, bdb)
    if mode != "wal":
        config = re.sub(
            r"(?m)^snapshot_entries = \d+$", "snapshot_entries = 3", node.read_text()
        )
        if mode == "shared":
            config = config.replace("[storage]", '[storage]\nshared_dir = "runs"')
        if mode == "memory":
            config = config.replace('backend = "disk"', 'backend = "memory"')
        if tomllib.loads(config)["storage"]["snapshot_entries"] != 3:
            raise AssertionError("missing snapshot threshold")
        node.write_text(config)
    with serve_node(bdb, node, client) as proc:
        check(
            client,
            "CREATE TABLE grants (id BIGINT PRIMARY KEY, tenant TEXT, actor TEXT)",
        )
        check(client, "CREATE UNIQUE INDEX owner ON grants (tenant, actor DESC)")
        check(
            client,
            "INSERT INTO grants VALUES (1,'blue','Alice'),(2,'blue','Bob'),(3,'red','Carol')",
        )
        if mode != "wal":
            # The commit below must survive whether it lands in a checkpoint or its WAL tail.
            deadline = time.monotonic() + 10
            while not (tmp / "data/ranges/1/snapshot/current").is_file():
                if proc.poll() is not None or time.monotonic() >= deadline:
                    raise AssertionError(f"{mode} checkpoint not published")
                time.sleep(0.05)
        check(client, "CREATE TABLE readings (id INTEGER PRIMARY KEY, code INTEGER)")
        check(client, "CREATE UNIQUE INDEX codes ON readings(code)")
        reject_stale_writer(client)
        check(client, NONPOSITIVE_IDS)
        check(client, "BEGIN; INSERT INTO grants VALUES (5,'blue','Eve'); ROLLBACK")
        check(
            client,
            "BEGIN; DELETE FROM grants WHERE id=2; INSERT INTO grants VALUES (4,'blue','Dan');"
            " INSERT INTO readings SELECT n, -n FROM generate_series(1,12345) AS src(n); COMMIT",
        )
        proc.kill()
        if proc.wait(timeout=10) != -signal.SIGKILL:
            raise AssertionError("node exited before the crash")
    local = tmp / "data/ranges/1/runs"
    if mode in ("disk", "shared") and not any(local.glob("replicas/*/runs/*")):
        raise AssertionError("live data must stay on the replica volume")
    if mode == "shared":
        repo = tmp / "runs/ranges/1"
        if (repo / "replicas").exists() or not any(repo.glob("shared/snapshots/*")):
            raise AssertionError("the shared directory must hold only checkpoints")
    if mode == "memory" and local.exists():
        raise AssertionError("memory mode created sorted runs")
    with serve_node(bdb, node, client):
        check(client, NONPOSITIVE_IDS)
        check(
            client, "SELECT count(*), min(id), max(id) FROM readings", "12345|1|12345\n"
        )
        check(client, "SELECT id FROM readings WHERE code=-12345", "12345\n")
        check(client, "INSERT INTO readings VALUES (0,-1)", state="23505")
        check(client, READ, "1\n4\n")
        check(client, DUPLICATE, state="23505")
        check(client, "SELECT id FROM grants ORDER BY id", "1\n3\n4\n")
    print(f"{mode} passed", flush=True)


def main() -> None:
    target = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")).resolve()
    subprocess.run(["cargo", "build", "--locked", "--bin", "bdb"], cwd=ROOT, check=True)
    for mode in ("wal", "disk", "memory", "shared"):
        with tempfile.TemporaryDirectory(prefix="bdb-recovery-", dir="/tmp") as tmp:
            reopen(Path(tmp), target / "debug/bdb", mode)


if __name__ == "__main__":
    main()
