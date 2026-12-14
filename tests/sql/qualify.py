#!/usr/bin/env python3
# Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
# SPDX-License-Identifier: MIT
"""PostgreSQL qualification. Every required lane runs, including controls."""

import argparse
import hashlib
import json
import os
import secrets
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, contextmanager
from pathlib import Path
from urllib.parse import quote

import tomllib

ROOT = Path(__file__).resolve().parents[2]
PG = "postgresql-19.0"
DIGEST = "a89fd70efbad6a08c7dbed8d4872e3af30170d9e5ca9dc7906523be95b4e692d"
# Standalone upstream files. Run the same driver against the reference first.
REGRESSION = (
    "boolean",
    "uuid",
    "date",
    "time",
    "timestamp",
    "timestamptz",
    "bit",
    "interval",
)
HOST = "127.0.0.1"
SEEDS = 200
STEPS = 60


def corpus(tmp: Path) -> Path:
    archive = Path(os.environ.get("PG_SOURCE_ARCHIVE", tmp / f"{PG}.tar.bz2"))
    if "PG_SOURCE_ARCHIVE" not in os.environ:
        subprocess.run(
            [
                "curl",
                "-fsSL",
                "--max-time",
                "120",
                "-o",
                archive,
                f"https://ftp.postgresql.org/pub/source/v19.0/{PG}.tar.bz2",
            ],
            check=True,
        )
    with archive.open("rb") as file:
        if hashlib.file_digest(file, "sha256").hexdigest() != DIGEST:
            raise ValueError("PostgreSQL 19.0 source checksum mismatch")
    regress = Path(PG) / "src/test/regress"
    subprocess.run(["tar", "-xjf", archive, "-C", tmp, regress], check=True)
    return tmp / regress


@contextmanager
def servers(tmp: Path, bdb: Path):
    """Fresh, password-authenticated servers on loopback. No external URL inputs."""
    with ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(4)]
        for s in sockets:
            s.bind((HOST, 0))
        client, raft, bport, pport = (str(s.getsockname()[1]) for s in sockets)
    cfg = tmp / "cluster"
    subprocess.run(
        [
            bdb,
            "init",
            "--cluster",
            "qualification",
            "--host",
            HOST,
            "--client-port",
            client,
            "--raft-port",
            raft,
            "--data-dir",
            tmp / "data",
            "--out",
            cfg,
        ],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    node = cfg / "node-1.toml"
    node.write_text(node.read_text().replace("[node]", f"[node]\nsql_port = {bport}"))
    if tomllib.loads(node.read_text())["node"]["sql_port"] != int(bport):
        raise RuntimeError("SQL listener was not configured")
    token = tomllib.loads((cfg / "tokens.toml").read_text())["client_token"]
    pg = tmp / "pg"
    pwd = secrets.token_hex(32)
    (tmp / "password").write_text(pwd + "\n")
    ctl = ["pg_ctl", "-D", pg, "-w"]
    env = {
        "PATH": os.environ["PATH"],
        "HOME": str(tmp),
        "LC_ALL": "C",
        "PGSSLMODE": "disable",
        "PGHOST": HOST,
        "PGUSER": "reference",
        "PGDATABASE": "postgres",
        "PGCONNECT_TIMEOUT": "2",
    }
    subprocess.run(
        [
            "initdb",
            "-D",
            pg,
            "--locale=C",
            "-E",
            "UTF8",
            "-U",
            "reference",
            "-A",
            "scram-sha-256",
            "--pwfile",
            tmp / "password",
        ],
        env=env,
        check=True,
        stdout=subprocess.DEVNULL,
    )
    subprocess.run(
        [*ctl, "-l", tmp / "pg.log", "-o", f"-k {tmp} -h {HOST} -p {pport}", "start"],
        check=True,
        env=env,
        stdout=subprocess.DEVNULL,
    )
    try:
        with (tmp / "bdb.log").open("w") as log:
            proc = subprocess.Popen(
                [bdb, "start", "--config", node],
                cwd=tmp,
                env=env,
                stdout=log,
                stderr=log,
            )
            try:
                target = {**env, "PGPORT": bport, "PGPASSWORD": token}
                deadline = time.monotonic() + 20
                while True:
                    ping = subprocess.run(
                        ["psql", "-XwAt", "-c", "SELECT 1"],
                        text=True,
                        capture_output=True,
                        env=target,
                        check=False,
                        timeout=5,
                    )
                    if ping.returncode == 0 and ping.stdout.strip() == "1":
                        break
                    if proc.poll() is not None or time.monotonic() >= deadline:
                        raise RuntimeError(
                            "BasisDB SQL failed readiness: " + ping.stderr
                        )
                    time.sleep(0.1)
                yield target, {**env, "PGPORT": pport, "PGPASSWORD": pwd}
            finally:
                if proc.poll() is None:
                    proc.terminate()
                proc.wait(timeout=10)
    finally:
        subprocess.run(
            [*ctl, "-m", "fast", "stop"], env=env, check=True, stdout=subprocess.DEVNULL
        )


def uri(env: dict[str, str]) -> str:
    password = quote(env["PGPASSWORD"], safe="")
    return f"postgres://reference:{password}@{HOST}:{env['PGPORT']}/postgres?sslmode=disable"


def main(out: Path) -> int:
    out.mkdir(parents=True)
    results: dict[str, bool] = {}
    target_dir = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")).resolve()
    bdb = target_dir / "debug/bdb"
    checker = target_dir / "debug/bdb-sqlcheck"

    def lane(
        name: str,
        cmd: list[str | Path],
        *,
        env: dict[str, str] | None = None,
        timeout: int | None = None,
    ) -> bool:
        with (out / f"{name}.log").open("w") as stream:
            result = subprocess.run(
                cmd,
                cwd=ROOT,
                env=env,
                stdout=stream,
                stderr=subprocess.STDOUT,
                check=False,
                timeout=timeout,
            )
        passed = result.returncode == 0
        results[name] = passed
        print(name, "PASS" if passed else "FAIL", flush=True)
        return passed

    if not lane(
        "build", ["cargo", "build", "--locked", "--bin", "bdb", "--bin", "bdb-sqlcheck"]
    ):
        return 2
    lane(
        "sql",
        ["cargo", "test", "--locked", "-p", "basisdb-sql", "-p", "basisdb-sqltest"],
    )
    lane(
        "select",
        ["bash", "tests/sql/slt.sh", "--strict"],
        env={**os.environ, "SQLCHECK": str(checker)},
    )
    with tempfile.TemporaryDirectory(prefix="bdb-pg-", dir="/tmp") as path:
        tmp = Path(path)
        source = corpus(tmp)
        bindir = Path(
            subprocess.check_output(["pg_config", "--bindir"], text=True).strip()
        )
        pgxs = Path(subprocess.check_output(["pg_config", "--pgxs"], text=True).strip())
        runner = pgxs.parents[1] / "test/regress/pg_regress"
        with servers(tmp, bdb) as (basis, pg):
            for name, env in (("control", pg), ("regress", basis)):
                # Check both driver modes and an actual dump/load against
                # separate disposable databases, before running upstream DDL.
                table = f"probe_{name}"
                psql = [bindir / "psql", "-XwAtq", "-v", "ON_ERROR_STOP=1"]
                subprocess.run(
                    [
                        *psql,
                        "-c",
                        f"CREATE TABLE {table} (id BIGINT PRIMARY KEY, label TEXT NOT NULL)",
                        "-c",
                        f"INSERT INTO {table} VALUES (42, 'forty-two')",
                    ],
                    env=env,
                    check=True,
                )
                script = tmp / "probe.sql"
                script.write_text(
                    f"\\set k 42\nSELECT id FROM {table} WHERE id = :k \\gset\n"
                    "\\if :id != 42\nSELECT 1/0;\n\\endif\n"
                )
                lane(
                    f"{name}-prepared",
                    [
                        bindir / "pgbench",
                        "-n",
                        "-M",
                        "prepared",
                        "-t",
                        "2",
                        "-f",
                        script,
                    ],
                    env=env,
                    timeout=30,
                )
                dump = tmp / f"{table}.sql"
                if lane(
                    f"{name}-dump",
                    [
                        bindir / "pg_dump",
                        "--no-owner",
                        "--no-acl",
                        "-t",
                        table,
                        "-f",
                        dump,
                    ],
                    env=env,
                    timeout=60,
                ):
                    dest = {**pg, "PGDATABASE": f"restore_{name}"}
                    subprocess.run(
                        [bindir / "createdb", dest["PGDATABASE"]], env=pg, check=True
                    )
                    subprocess.run([*psql, "-f", dump], env=dest, check=True)
                    restored = subprocess.check_output(
                        [*psql, "-c", f"SELECT * FROM {table}"], env=dest, text=True
                    )
                    if restored != "42|forty-two\n":
                        raise RuntimeError(f"{table} changed during dump/restore")
                folder = out / name
                folder.mkdir()
                lane(
                    name,
                    [
                        runner,
                        "--use-existing",
                        f"--host={HOST}",
                        f"--port={env['PGPORT']}",
                        "--user=reference",
                        "--dbname=postgres",
                        f"--bindir={bindir}",
                        f"--inputdir={source}",
                        f"--expecteddir={source}",
                        f"--outputdir={folder}",
                        *REGRESSION,
                    ],
                    env=env,
                    timeout=120,
                )
            for name, profile, oracle in (
                ("postgres", "postgres", uri(pg)),
                ("shared", "shared", uri(pg)),
                ("sqlite", "shared", "sqlite"),
            ):
                # Keep credentials out of process arguments and command logs.
                connections = {
                    **os.environ,
                    "BDB_TEST_URL": uri(basis),
                    "BDB_TEST_ORACLE": oracle,
                }
                passed = 0
                with (out / f"{name}.jsonl").open("w") as stream:
                    for seed in range(1, SEEDS + 1):
                        r = subprocess.run(
                            [
                                checker,
                                "diff",
                                "--profile",
                                profile,
                                "--seed",
                                str(seed),
                                "--steps",
                                str(STEPS),
                                "--prefix",
                                f"q_{name}_{seed}",
                            ],
                            env=connections,
                            check=False,
                            text=True,
                            capture_output=True,
                            timeout=60,
                        )
                        row = json.loads(r.stdout)
                        print(json.dumps(row), file=stream, flush=True)
                        if (
                            r.returncode == 0
                            and row.get("seed") == seed
                            and row.get("steps") == STEPS
                            and row.get("tally", {}).get("queries", 0) > 0
                            and (profile != "postgres" or row["tally"]["refused"] == 9)
                        ):
                            passed += 1
                results[name] = passed == SEEDS
                print(name, f"{passed}/{SEEDS}", flush=True)
    (out / "results.json").write_text(json.dumps(results, indent=2) + "\n")
    return 0 if all(results.values()) else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "out", type=Path, help="new directory for logs, regression diffs and results"
    )
    sys.exit(main(parser.parse_args().out.resolve()))
