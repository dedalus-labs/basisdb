#===----------------------------------------------------------------------===#
# Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
# SPDX-License-Identifier: MIT
#===----------------------------------------------------------------------===#

"""A live backup and a restore drill shared by the smoke and Hegel workloads."""

import base64
import json
import os
import socket
import subprocess
import sys
import time
import tomllib
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Lock

import hegel
import properties
from hegel import generators
from kv import ADMIN_TOKEN, MissingKey, Refused, Unavailable, leader, replicas, rpc
from versioned import digest

SOURCE = Path("/etc/basisdb-source.toml")
NAMESPACES = ("fault-test", "z-restore-smoke")
BODY = base64.b64encode(b"restored from object storage").decode()
REPOSITORY = "s3://backups/cluster"
TRANSIENT = (
    "unavailable",
    "deadline_exceeded",
    "not leader",
    "timed out",
    "connection refused",
)
BACKUP_LOCK = Lock()


def cli(action: str, config: Path, backup_id: str) -> object:
    response = subprocess.run(
        ["bdb", action, "--config", str(config), "--id", backup_id],
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
        env={**os.environ, "BASISDB_ADMIN_TOKEN": ADMIN_TOKEN},
    )
    if response.returncode:
        message = response.stderr.strip()
        if any(text in message.lower() for text in TRANSIENT):
            raise Unavailable(message)
        raise AssertionError(message)
    return json.loads(response.stdout)


def capture(backup_id: str, require_source_digest: bool) -> dict[str, object]:
    for namespace in NAMESPACES:
        key = namespace.encode() + b"\0"
        replica = leader(key=key).url
        session = rpc(
            replica, "RegisterSession", {"key": base64.b64encode(key).decode()}
        )
        rpc(
            replica,
            "Put",
            {
                "clientId": session["clientId"],
                "sequence": "1",
                "namespace": namespace,
                "key": backup_id,
                "body": BODY,
            },
        )
    backup = cli("backup", SOURCE, backup_id)
    assert isinstance(backup, dict)
    cuts = backup["ranges"]
    for cut in cuts:
        revision = int(cut.get("revision", 0))
        for url in replicas():
            try:
                expected = digest(url, revision, int(cut["rangeId"]))
            except (Unavailable, Refused):
                continue
            if revision != 0 or require_source_digest:
                assert expected == cut["digest"], (
                    "backup and source disagree at the cut"
                )
            break
        else:
            if require_source_digest:
                raise Unavailable("source cut is not readable")
    return {"id": backup_id, "cuts": cuts}


def config_for_restore(directory: Path, client: int, raft: int) -> Path:
    source = tomllib.loads(SOURCE.read_text())
    config = directory / "seed.toml"
    split_keys = json.dumps(source["cluster"]["split_keys"])
    encryption = os.environ.get("BASISDB_ENCRYPTION") == "1"
    runs = f'run_store_dir = "{directory}/runs"\n' if encryption else ""
    key = '[encryption]\nkey_file = "/keys/cluster.key"\n' if encryption else ""
    config.write_text(f"""
[node]
id = 1
host = "127.0.0.1"
client_port = {client}
raft_port = {raft}
[storage]
data_dir = "{directory}/seed"
backup_store = "{REPOSITORY}"
{runs}
[durability]
disk = "stable"
[cluster]
split_keys = {split_keys}
raft_key = "{"a5" * 32}"
peers = [{{ id = 1, host = "127.0.0.1", client_port = {client}, raft_port = {raft} }}]
[auth]
mode = "none"
{key}
""")
    return config


def available_ports() -> tuple[int, int]:
    with socket.socket() as client, socket.socket() as raft:
        client.bind(("127.0.0.1", 0))
        raft.bind(("127.0.0.1", 0))
        return client.getsockname()[1], raft.getsockname()[1]


def check_seed(config: Path, url: str, backup: dict[str, object]) -> None:
    node = subprocess.Popen(
        ["bdb", "start", "--config", str(config)], stdout=subprocess.DEVNULL
    )
    try:
        deadline = time.monotonic() + 20
        while node.poll() is None and time.monotonic() < deadline:
            try:
                for namespace in NAMESPACES:
                    found = rpc(
                        url, "Get", {"namespace": namespace, "key": str(backup["id"])}
                    )
                    assert found["body"] == BODY, (
                        "restored seed returned a different value"
                    )
            except Unavailable:
                time.sleep(0.1)
                continue
            except MissingKey:
                properties.always(
                    False,
                    "A restored store matches its revision",
                    {"backup": backup["id"]},
                )
                raise AssertionError(
                    "restored seed lost the acknowledged value"
                ) from None
            for cut in backup["cuts"]:
                actual = digest(url, int(cut.get("revision", 0)), int(cut["rangeId"]))
                matches = actual == cut["digest"]
                properties.always(
                    matches,
                    "A restored store matches its revision",
                    {"backup": backup["id"], "cut": cut, "restored": actual},
                )
                assert matches, "restored range digest differs from backup"
            properties.reachable("A backup was restored and checked")
            return
        if node.poll() is not None:
            raise AssertionError(f"restored seed exited with status {node.returncode}")
        raise Unavailable("restored seed did not serve before the deadline")
    finally:
        if node.poll() is None:
            node.terminate()
            try:
                node.wait(timeout=5)
            except subprocess.TimeoutExpired:
                node.kill()
                node.wait()


def restore(backup: dict[str, object], restart: bool) -> None:
    with TemporaryDirectory(prefix="basisdb-backup-") as temporary:
        client, raft = available_ports()
        config = config_for_restore(Path(temporary), client, raft)
        cli("restore", config, str(backup["id"]))
        url = f"http://127.0.0.1:{client}"
        check_seed(config, url, backup)
        if restart:
            check_seed(config, url, backup)


class BackupRules:
    @hegel.rule(weight=1)
    def backup_restore(self, case: hegel.TestCase) -> None:
        if os.environ.get("BASISDB_BACKUP") != "1" or not BACKUP_LOCK.acquire(
            blocking=False
        ):
            return
        try:
            backup_id = f"history-{case.draw(generators.integers(1, 2**63 - 1))}"
            backup = capture(backup_id, require_source_digest=False)
            properties.reachable("A live backup was published")
            restore(backup, restart=False)
        except (Unavailable, subprocess.TimeoutExpired):
            properties.reachable("A backup or restore was interrupted")
        finally:
            BACKUP_LOCK.release()


def check_after_faults() -> None:
    if os.environ.get("BASISDB_BACKUP") != "1":
        return
    try:
        restore(capture("settled", require_source_digest=True), restart=True)
    except (Unavailable, subprocess.TimeoutExpired) as error:
        properties.always(False, "A backup and restore finish after faults stop", {"error": str(error)})
    else:
        properties.always(True, "A backup and restore finish after faults stop")


def smoke() -> None:
    if sys.argv[1:] == ["capture"]:
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            try:
                backup = capture("smoke", require_source_digest=True)
                print(json.dumps(backup), flush=True)
                return
            except Unavailable:
                time.sleep(0.2)
        raise SystemExit("backup smoke did not capture a cut before the deadline")
    if len(sys.argv) == 3 and sys.argv[1] == "verify":
        restore(json.loads(sys.argv[2]), restart=True)
        return
    raise SystemExit("usage: backup.py capture | verify BACKUP")


if __name__ == "__main__":
    smoke()
