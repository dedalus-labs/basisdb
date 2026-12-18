#===----------------------------------------------------------------------===#
# Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
# SPDX-License-Identifier: MIT
#===----------------------------------------------------------------------===#

"""Checks on any replica at any revision it serves: every replica holds the
same keys at one revision, and each key's revisions and version agree with
its own history."""

import http.client
import re
import sys
import time
from threading import Lock
from urllib.request import Request, urlopen

import hegel
import properties
from hegel import generators
from kv import (
    CLIENT_TOKEN,
    Refused,
    Unavailable,
    replicas,
    rpc,
    span,
    spans,
    tls_context,
)
from versioned import EVERY_KEY, digest, progress, range_at, run, unb64

# Where a history check starts reading: the cycle, the fill keys, the
# stream, the v1 keys of the Hegel workload, or the first key of all.
HISTORY_STARTS = [b"cycle/", b"fill/", b"s/", b"fault-test\0", b"\0"]
MAX_HISTORY_KEYS = 64
# Long-horizon goals, so the fault-injection harness keeps branching deep timelines.
DEEP_APPLIED = 5_000
DEEP_RESTARTS = 3


def agree(revision: int, range_id: int = 1) -> dict[int, str]:
    """The digest of range `range_id` on every replica that serves revision, by node."""
    digests = {}
    for node, url in enumerate(replicas(), 1):
        try:
            digests[node] = digest(url, revision, range_id)
        except (Unavailable, Refused):
            continue
    return digests


def check_agreement(revision: int, digests: dict[int, str], message: str) -> None:
    details = {"revision": revision, "digests": digests}
    properties.always(
        len(set(digests.values())) == 1, "Replicas agree on the store at a revision", details
    )
    properties.reachable(message, details)


def ordered(kv: dict[str, str], revision: int) -> bool:
    """A key read at revision was created no later than its last write, and
    its version is 1 exactly when that write created it."""
    create, mod, version = (
        int(kv.get(name, 0)) for name in ("createRevision", "modRevision", "version")
    )
    return 0 < create <= mod <= revision and version >= 1 and (create == mod) == (version == 1)


def kv_at(url: str, key: bytes, revision: int) -> dict[str, str] | None:
    kvs = range_at(url, key, b"", revision).get("kvs", [])
    return kvs[0] if kvs else None


class CheckRules:
    """The replica and history checks, mixed into the driver's state machine."""

    def __init__(self) -> None:
        super().__init__()
        self.observed_lock = Lock()
        # Each node's last uptime and how many restarts it has shown.
        self.uptimes: dict[int, int] = {}
        self.restarts: dict[int, int] = {}
        self.leaders: dict[tuple[int, int], int] = {}
        self.timestamps: dict[int, tuple[int, int]] = {}
        self.timestamp_advanced = False

    def check_clock(self, node: int, url: str) -> None:
        """Compare committed positions across replicas, even if replies arrive out of order."""
        request = Request(
            f"{url}/metrics", headers={"Authorization": f"Bearer {CLIENT_TOKEN}"}
        )
        try:
            with urlopen(request, timeout=1, context=tls_context()) as response:
                metrics = response.read().decode()
            ranges = rpc(url, "Status", {}).get("ranges", [])
        except (OSError, http.client.HTTPException, Unavailable):
            return
        with self.observed_lock:
            for label, term in re.findall(
                r'basisdb_range_leader_term\{range="(\d+)"\} (\d+)', metrics
            ):
                if int(term):
                    prior = self.leaders.setdefault((int(label), int(term)), node)
                    properties.always(
                        prior == node,
                        "One leader per term",
                        {"range": label, "term": term, "node": node, "prior": prior},
                    )
            for entry in ranges:
                group = int(entry["rangeId"])
                index = int(entry.get("appliedIndex", 0))
                closed = int(entry.get("closedRevision", 0))
                if not index or not closed:
                    continue
                last, timestamp = self.timestamps.get(group, (0, 0))
                if last and index != last:
                    properties.always(
                        closed >= timestamp if index > last else closed <= timestamp,
                        "Timestamps stay monotonic per range",
                        {
                            "range": group,
                            "index": index,
                            "closed": closed,
                            "last": last,
                            "timestamp": timestamp,
                        },
                    )
                if last and index > last and closed > timestamp:
                    self.timestamp_advanced = True
                if index > last:
                    self.timestamps[group] = (index, closed)

    @hegel.rule(weight=1)
    def compare_replicas(self, case: hegel.TestCase) -> None:
        """Digest every replica at the leader's applied index or a drawn
        revision it still serves. Replicas that have not applied it sit out."""
        try:
            hosted = spans(replicas()[0])
        except Unavailable:
            return
        range_id, key, _ = case.draw(generators.sampled_from(hosted))
        try:
            at = run(0, lambda url: progress(url, key), key)
        except Unavailable:
            return
        if at.snapshot == 0:
            return
        revision = at.snapshot
        if case.draw(generators.weighted_booleans(0.5)):
            revision = case.draw(generators.integers(max(at.watermark, 1), at.snapshot))
        digests = agree(revision, range_id)
        if len(digests) > 1:
            check_agreement(revision, digests, "Replicas are compared at a revision")
        self.observe_nodes()

    def observe_nodes(self) -> None:
        """Note snapshot installs, restarts, which a smaller uptime than the
        last one shows, and how far the log has come."""
        for node, url in enumerate(replicas(), 1):
            try:
                at = progress(url)
            except Unavailable:
                continue
            self.check_clock(node, url)
            if at.installs and at.mode != "leader":
                properties.reachable("A follower installs a snapshot", at._asdict())
            with self.observed_lock:
                if at.uptime_ms < self.uptimes.get(node, 0):
                    self.restarts[node] = self.restarts.get(node, 0) + 1
                self.uptimes[node] = at.uptime_ms
                restarts = dict(self.restarts)
            details = {"node": node, "restarts": restarts, "applied": at.applied}
            properties.sometimes(
                restarts.get(node, 0) >= DEEP_RESTARTS,
                "A node restarts three times in one timeline",
                details,
            )
            properties.sometimes(
                at.applied >= DEEP_APPLIED, "The cluster has applied 5,000 entries", details
            )

    @hegel.rule(weight=1)
    def check_history(self, case: hegel.TestCase) -> None:
        """Read keys at a drawn revision on a drawn replica, check their
        revisions, then check one key against its own past."""
        url = replicas()[case.draw(generators.integers(0, len(replicas()) - 1))]
        start = case.draw(generators.sampled_from(HISTORY_STARTS))
        limit = case.draw(generators.integers(1, MAX_HISTORY_KEYS))
        try:
            at = progress(url, start)
            if at.snapshot == 0:
                return
            revision = case.draw(generators.integers(max(at.watermark, 1), at.snapshot))
            # Each range numbers its own revisions, so the read stays in start's range.
            _, end = span(url, start)
            kvs = range_at(url, start, end or EVERY_KEY, revision, limit).get("kvs", [])
            if not kvs:
                return
            for kv in kvs:
                details = {"url": url, "revision": revision, "kv": kv}
                properties.always(ordered(kv, revision), "A key's revisions are ordered", details)
            self.check_past(url, case.draw(generators.sampled_from(kvs)), at.watermark)
        except (Unavailable, Refused):
            return

    @staticmethod
    def check_past(url: str, kv: dict[str, str], watermark: int) -> None:
        """At its create revision a key is new. Just before its last write
        it held one version fewer of the same incarnation."""
        create, mod, version = (
            int(kv[name]) for name in ("createRevision", "modRevision", "version")
        )
        if create >= watermark:
            created = kv_at(url, unb64(kv["key"]), create)
            details = {"url": url, "kv": kv, "at_create": created}
            new = created is not None and created["modRevision"] == kv["createRevision"]
            new = new and created.get("version") == "1"
            properties.always(new, "A key reads as new at its create revision", details)
        if version > 1 and mod - 1 >= max(create, watermark):
            before = kv_at(url, unb64(kv["key"]), mod - 1)
            details = {"url": url, "kv": kv, "before": before}
            counted = before is not None and before["createRevision"] == kv["createRevision"]
            counted = counted and int(before.get("version", 0)) == version - 1
            properties.always(counted, "A key's version counts its writes", details)
            properties.reachable("A key is checked against its previous write", details)


if __name__ == "__main__":
    # Run alongside Jepsen, which does not run the state machine's rules.
    checks = CheckRules()
    # Allow for JVM startup before starting the observation window.
    deadline = time.monotonic() + 180
    started = False
    while time.monotonic() < deadline:
        for replica, endpoint in enumerate(replicas(), 1):
            checks.check_clock(replica, endpoint)
        if not started and checks.timestamp_advanced:
            deadline = time.monotonic() + int(sys.argv[1])
            started = True
        time.sleep(0.5)
    if not checks.leaders or not checks.timestamp_advanced:
        sys.exit("no leader terms or advancing timestamps observed during Jepsen")
