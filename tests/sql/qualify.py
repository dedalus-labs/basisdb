#!/usr/bin/env python3
# Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
# SPDX-License-Identifier: MIT
"""PostgreSQL qualification. Every required lane runs, including controls."""

import argparse
import hashlib
import json
import math
import os
import secrets
import signal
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
# Unmodified upstream files. Run the same driver against the reference first.
REGRESSION = (
    "boolean",
    "uuid",
    "date",
    "time",
    "timetz",
    "timestamp",
    "timestamptz",
    "bit",
    "interval",
    "int2",
    "int4",
    "int8",
    "varchar",
)
HOST = "127.0.0.1"
SEEDS = 200
STEPS = 60
ATTEMPTS = 3
# The node logs this once every listener is bound.
SERVING = "serving BasisDB KV API"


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


def regression_tables(source: Path) -> str:
    """Load the upstream table definitions and rows required by the type tests."""
    setup = (source / "sql/test_setup.sql").read_text()
    tables = []
    for name in ("INT2_TBL", "INT4_TBL", "INT8_TBL", "VARCHAR_TBL"):
        start = setup.index(f"CREATE TABLE {name}(")
        # These fixture blocks end with PostgreSQL's storage maintenance.
        # Use their original CREATE and INSERT on both disposable servers.
        end = setup.index(f"VACUUM {name};", start)
        tables.append(setup[start:end])
    return "\n".join(tables)


def free_ports(count: int) -> list[str]:
    """Ports the OS just reported free. Another process can still take one
    before a server binds it, so each caller retries its startup."""
    with ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(count)]
        for s in sockets:
            s.bind((HOST, 0))
        return [str(s.getsockname()[1]) for s in sockets]


def in_use(log: Path) -> bool:
    """Whether a server's log says a port it wanted was taken."""
    text = " ".join(log.read_text(errors="replace").split()).lower()
    return "address already in use" in text


def stop(proc: subprocess.Popen) -> None:
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            pass
        finally:
            # Also when the grace period is interrupted.
            if proc.poll() is None:
                proc.kill()
                proc.wait()


def start_postgres(tmp: Path, ctl: list[str | Path], env: dict[str, str]) -> str:
    """Start PostgreSQL, retrying only when its port was taken."""
    halt = [*ctl, "-m", "immediate", "stop"]
    for attempt in range(ATTEMPTS):
        (port, log) = (free_ports(1)[0], tmp / f"pg-{attempt}.log")
        try:
            started = subprocess.run(
                [*ctl, "-l", log, "-o", f"-k {tmp} -h {HOST} -p {port}", "start"],
                env=env,
                stdout=subprocess.DEVNULL,
                check=False,
                timeout=120,
            )
        except BaseException:
            subprocess.run(halt, env=env, capture_output=True, check=False)
            raise
        if started.returncode == 0:
            return port
        # pg_ctl -w can give up while the postmaster is still starting.
        subprocess.run(halt, env=env, capture_output=True, check=False)
        if not in_use(log):
            raise RuntimeError(f"PostgreSQL failed to start. See {log}")
    raise RuntimeError(f"PostgreSQL found no free port in {ATTEMPTS} attempts")


def ready(proc: subprocess.Popen, target: dict[str, str], log: Path) -> bool:
    """True once the node has bound its ports and answers SQL, false if it
    exits first. The node logs SERVING only after every bind succeeds, so an
    answer before then may come from another process on a taken port."""
    deadline = time.monotonic() + 20
    while True:
        try:
            ping = subprocess.run(
                ["psql", "-XwAt", "-c", "SELECT 1"],
                text=True,
                errors="replace",
                capture_output=True,
                env=target,
                check=False,
                timeout=5,
            )
            answered = ping.returncode == 0 and ping.stdout.strip() == "1"
            why = ping.stderr
        except subprocess.TimeoutExpired:
            # A stalled answer may come from whatever holds a taken port.
            answered, why = False, "SELECT 1 timed out"
        if proc.poll() is not None or in_use(log):
            return False
        if answered and SERVING in log.read_text(errors="replace"):
            return True
        if time.monotonic() >= deadline:
            raise RuntimeError("BasisDB SQL failed readiness: " + why)
        time.sleep(0.1)


class PortTaken(RuntimeError):
    """A server found one of its ports taken; a fresh attempt may succeed."""


def provision(tmp: Path, bdb: Path) -> tuple[Path, dict[str, str], str]:
    """Generate one local node, its psql settings and a separate control port.
    The ports were free a moment ago; whoever finds one taken provisions again."""
    client, raft, bport, pport = free_ports(4)
    tmp.mkdir(parents=True, exist_ok=True)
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
    return node, {**env, "PGPORT": bport, "PGPASSWORD": token}, pport


@contextmanager
def serve_node(bdb: Path, node: Path, target: dict[str, str]):
    """Start an already configured node, including on the same disk after a
    crash, and stop it on exit. Each start logs to a file of its own, so
    readiness never reads an earlier start's log."""
    tmp = node.parent.parent
    log = tmp / f"bdb-{len(list(tmp.glob('bdb-*.log')))}.log"
    with log.open("w") as stream:
        proc = subprocess.Popen(
            [bdb, "start", "--config", node],
            cwd=tmp,
            env={"PATH": os.environ["PATH"], "HOME": str(tmp)},
            stdout=stream,
            stderr=stream,
        )
    try:
        if not ready(proc, target, log):
            stop(proc)
            if in_use(log):
                raise PortTaken(f"BasisDB found a port taken. See {log}")
            raise RuntimeError(f"BasisDB exited before readiness. See {log}")
        yield proc
    finally:
        stop(proc)


@contextmanager
def basis(tmp: Path, bdb: Path):
    """A ready node, provisioned again with fresh ports, configuration, data
    and log whenever one of its ports was taken."""
    with ExitStack() as stack:
        for attempt in range(ATTEMPTS):
            node, target, _ = provision(tmp / f"node-{attempt}", bdb)
            try:
                stack.enter_context(serve_node(bdb, node, target))
            except PortTaken:
                continue
            yield target
            return
        raise RuntimeError(f"BasisDB found no free ports in {ATTEMPTS} attempts")


@contextmanager
def servers(tmp: Path, bdb: Path):
    """Fresh, password-authenticated servers on loopback. No external URL inputs."""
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
    pport = start_postgres(tmp, ctl, env)
    try:
        with basis(tmp, bdb) as target:
            yield target, {**env, "PGPORT": pport, "PGPASSWORD": pwd}
    finally:
        subprocess.run(
            [*ctl, "-m", "fast", "stop"], env=env, check=True, stdout=subprocess.DEVNULL
        )


def uri(env: dict[str, str]) -> str:
    password = quote(env["PGPASSWORD"], safe="")
    return f"postgres://reference:{password}@{HOST}:{env['PGPORT']}/postgres?sslmode=disable"


def archive_roundtrip(
    bin_dir: Path,
    tmp: Path,
    out: Path,
    name: str,
    source: dict[str, str],
    control: dict[str, str],
) -> bool:
    """Restore a whole custom archive in a separate PostgreSQL database."""
    psql = [bin_dir / "psql", "-XwAtq", "-v", "ON_ERROR_STOP=1"]
    archive = tmp / f"{name}.dump"
    database = f"archive_{name}"
    dest = {**control, "PGDATABASE": database}
    schema = """
        CREATE TABLE labels (tenant bigint, item integer, label text,
                             PRIMARY KEY (tenant, item));
        CREATE UNIQUE INDEX label_key ON labels (label);
        INSERT INTO labels VALUES (42,7,'Acme'), (15,1,'café'), (15,2,NULL),
                                  (42,3,'quote''s'), (49,1,'a\\b');
        CREATE TABLE samples (id integer PRIMARY KEY, code integer NOT NULL);
        CREATE UNIQUE INDEX sample_code ON samples (code);
        INSERT INTO samples SELECT n, -n FROM generate_series(1,8193) AS src(n);
        CREATE TABLE empty_table (flag boolean, token uuid UNIQUE);
        CREATE VIEW names AS SELECT label FROM labels WHERE tenant=15;
        CREATE TABLE reservations (id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY);
        CREATE TABLE unallocated (id smallserial PRIMARY KEY);
        INSERT INTO reservations DEFAULT VALUES;
    """
    check = """
        INSERT INTO reservations DEFAULT VALUES RETURNING id;
        INSERT INTO unallocated DEFAULT VALUES RETURNING id;
        SELECT id FROM reservations ORDER BY id;
        SELECT count(*), min(id), max(id), bool_and(code = -id) FROM samples;
        SELECT count(*) FROM empty_table;
        SELECT label FROM names WHERE label IS NOT NULL;
        SELECT pg_get_constraintdef(oid) FROM pg_constraint
          WHERE conrelid='empty_table'::regclass AND contype='u';
        SELECT tenant, item, coalesce(label, '<null>') FROM labels ORDER BY 1,2;
        SELECT pg_get_constraintdef(oid) FROM pg_constraint
          WHERE conrelid='labels'::regclass AND contype='p';
        SELECT indexdef FROM pg_indexes
          WHERE schemaname='public' AND indexname='label_key';
        SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute
          WHERE attrelid='empty_table'::regclass AND attnum > 0 ORDER BY attnum;
    """
    expected = (
        "3\n1\n1\n3\n101\n"
        "8193|1|8193|t\n"
        "0\ncafé\nUNIQUE (token)\n15|1|café\n15|2|<null>\n42|3|quote's\n42|7|Acme\n49|1|a\\b\n"
        "PRIMARY KEY (tenant, item)\n"
        "CREATE UNIQUE INDEX label_key ON public.labels USING btree (label)\n"
        "flag|boolean\ntoken|uuid\n"
    )
    with (out / f"{name}-archive.log").open("w") as log:
        for env, cmd in (
            (source, [*psql, "-c", schema]),
            # The reservation of 2 survives rollback, whereas inserting
            # 101 explicitly must leave the next generated value at 3.
            (
                source,
                [
                    *psql,
                    "-c",
                    "BEGIN; INSERT INTO reservations DEFAULT VALUES; ROLLBACK;",
                ],
            ),
            (source, [*psql, "-c", "INSERT INTO reservations VALUES (101)"]),
            (
                source,
                [bin_dir / "pg_dump", "-Fc", "--no-acl", "--no-owner", "-f", archive],
            ),
            (control, [bin_dir / "createdb", database]),
            (
                dest,
                [
                    bin_dir / "pg_restore",
                    "--exit-on-error",
                    "--no-owner",
                    "-d",
                    database,
                    archive,
                ],
            ),
        ):
            if subprocess.run(
                cmd, env=env, stdout=log, stderr=log, timeout=60, check=False
            ).returncode:
                return False
        result = subprocess.run(
            [*psql, "-c", check],
            env=dest,
            stdout=subprocess.PIPE,
            stderr=log,
            text=True,
            check=False,
            timeout=30,
        )
        log.write(result.stdout)
        return result.returncode == 0 and result.stdout == expected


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
            try:
                result = run_group(
                    cmd,
                    cwd=ROOT,
                    env=env,
                    stdout=stream,
                    stderr=subprocess.STDOUT,
                    timeout=timeout,
                )
                passed = result.returncode == 0
            except subprocess.TimeoutExpired:
                print(f"timed out after {timeout}s", file=stream)
                passed = False
            except OSError as error:
                print(f"could not run: {error}", file=stream)
                passed = False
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
                results[f"{name}-archive"] = archive_roundtrip(
                    bindir, tmp, out, name, env, pg
                )
                print(
                    f"{name}-archive",
                    "PASS" if results[f"{name}-archive"] else "FAIL",
                    flush=True,
                )
                subprocess.run(
                    psql,
                    input=regression_tables(source),
                    env=env,
                    text=True,
                    check=True,
                )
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
                        row, code = checker_run(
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
                            connections,
                            seed,
                        )
                        print(json.dumps(row), file=stream, flush=True)
                        if code == 0 and passes(row, seed, profile):
                            passed += 1
                results[name] = passed == SEEDS
                print(name, f"{passed}/{SEEDS}", flush=True)
    (out / "results.json").write_text(json.dumps(results, indent=2) + "\n")
    return 0 if all(results.values()) else 1


def run_group(
    cmd: list, *, timeout: float | None, **popen
) -> subprocess.CompletedProcess:
    """Run a command in its own process group, then kill what remains of the
    group, so neither a timeout nor a finished command leaves descendants
    such as regression clients running."""
    proc = subprocess.Popen(cmd, start_new_session=True, **popen)
    try:
        out, err = proc.communicate(timeout=timeout)
    finally:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        proc.wait()
    return subprocess.CompletedProcess(cmd, proc.returncode, out, err)


def checker_run(cmd: list, env: dict[str, str], seed: int) -> tuple[dict, int | None]:
    """One checker run's result row and exit code. A run that cannot start,
    hangs, or prints anything but one strict UTF-8 JSON object yields an
    error row, which fails its seed rather than the lane."""
    try:
        r = run_group(
            cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=60
        )
    except subprocess.TimeoutExpired:
        return {"seed": seed, "error": "timed out after 60s"}, None
    except OSError as error:
        return {"seed": seed, "error": f"could not run: {error}"}, None
    stderr = r.stderr.decode(errors="replace")[-2000:]
    try:
        # UnicodeDecodeError is a ValueError; so are oversized integers.
        row = json.loads(
            r.stdout.decode(), parse_constant=reject_constant, parse_float=finite
        )
    except (ValueError, RecursionError):
        return {"seed": seed, "error": f"exit {r.returncode}: {stderr}"}, r.returncode
    if not isinstance(row, dict):
        return {"seed": seed, "error": f"not an object: {row!r}"}, r.returncode
    return row, r.returncode


def reject_constant(name: str) -> None:
    """JSON has no NaN or Infinity; Python's decoder accepts them unless told."""
    raise ValueError(f"not JSON: {name}")


def finite(text: str) -> float:
    """A JSON number as a float, refusing one too large to be finite."""
    value = float(text)
    if not math.isfinite(value):
        raise ValueError(f"not finite: {text}")
    return value


def passes(row: dict, seed: int, profile: str) -> bool:
    """Whether a checker row reports a complete, error-free run. A row of
    any other shape fails its seed."""
    tally = row.get("tally")
    if "error" in row or not isinstance(tally, dict):
        return False
    queries = tally.get("queries")
    refused = tally.get("refused")
    # Exact types: `True == 1` and `9.0 == 9` in Python.
    return (
        type(row.get("seed")) is int
        and row["seed"] == seed
        and type(row.get("steps")) is int
        and row["steps"] == STEPS
        and type(queries) is int
        and queries > 0
        and (profile != "postgres" or (type(refused) is int and refused == 9))
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "out", type=Path, help="new directory for logs, regression diffs and results"
    )
    sys.exit(main(parser.parse_args().out.resolve()))
