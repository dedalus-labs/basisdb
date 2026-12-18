#!/usr/bin/env python3
#===----------------------------------------------------------------------===#
# Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
# SPDX-License-Identifier: MIT
#===----------------------------------------------------------------------===#

"""Grow a range past its split threshold, then delete the temporary keys."""

import argparse
import os
import sys
import time
from collections.abc import Callable
from itertools import pairwise
from pathlib import Path
from typing import TypeVar

# The fault-injection harness invokes the installed command outside /driver.
if Path(__file__).name != "topology.py":
    sys.path.insert(0, "/driver")

import properties
from kv import Unavailable, replicas, spans
from versioned import b64, range_at, run, txn

T = TypeVar("T")
# Split between the two append stripes while leaving the lists themselves untouched.
PREFIX = "append/0/~topology/" if os.getenv("BASISDB_CROSS_RANGE") == "1" else "topology/"
KEYS = [f"{PREFIX}{index:03d}".encode() for index in range(32)]
VALUE = b"topology" * 256


def eventually(deadline: float, action: Callable[[], T]) -> T:
    last_error = None
    while time.monotonic() < deadline:
        try:
            return action()
        except (Unavailable, ValueError) as error:
            last_error = error
            time.sleep(0.15)
    raise TimeoutError("topology operation made no progress before the deadline") from last_error


def current_layout() -> list[tuple[int, bytes, bytes]]:
    for url in replicas():
        try:
            layout = spans(url)
        except Unavailable:
            continue
        if layout:
            return layout
    raise Unavailable("the directory is unavailable")


def check_layout(layout: list[tuple[int, bytes, bytes]]) -> None:
    valid = (
        layout[0][1] == b""
        and layout[-1][2] == b""
        and len({group for group, _, _ in layout}) == len(layout)
        and all(
            end and start < end and end == next_range[1]
            for (_, start, end), next_range in pairwise(layout)
        )
    )
    properties.always(valid, "Every key has exactly one owning range at every revision")
    if not valid:
        raise AssertionError(f"invalid published range directory: {layout!r}")


def wait_for_layout(
    deadline: float, check: Callable[[list[tuple[int, bytes, bytes]]], bool]
) -> None:
    def observe() -> None:
        layout = current_layout()
        check_layout(layout)
        if not check(layout):
            raise Unavailable("the requested topology has not published")

    eventually(deadline, observe)


def split_sentinels(layout: list[tuple[int, bytes, bytes]]) -> bool:
    return any(KEYS[0] < end <= KEYS[-1] for _, _, end in layout if end)


def mutate(key: bytes, value: bytes | None) -> None:
    if value is None:
        op = {"requestDeleteRange": {"key": b64(key)}}
    else:
        op = {"requestPut": {"key": b64(key), "value": b64(value)}}
    run(0, lambda url: txn(url, {"success": [op]}), key)


def exercise(deadline: float, cycle: int) -> bool:
    # An old copy of a sentinel must not satisfy a later cycle.
    value = str(cycle).encode() + VALUE
    wait_for_layout(deadline, lambda layout: not split_sentinels(layout))
    for key in KEYS:
        eventually(deadline, lambda key=key: mutate(key, value))
    wait_for_layout(deadline, split_sentinels)
    properties.reachable("A range splits under the workload")
    for key in KEYS[1:-1]:
        eventually(deadline, lambda key=key: mutate(key, None))
    wait_for_layout(deadline, lambda layout: not split_sentinels(layout))
    properties.reachable("A range merges under the workload")
    intact = True
    for key in (KEYS[0], KEYS[-1]):
        response = eventually(deadline, lambda key=key: run(0, lambda url: range_at(url, key, b""), key))
        found = [record["value"] for record in response.get("kvs", [])] == [b64(value)]
        intact &= found
        properties.always(
            found,
            "A split and merge preserve acknowledged values",
            {"key": key},
        )
    return intact


def main(seconds: int, cycles: int) -> None:
    intact = False
    try:
        deadline = time.monotonic() + seconds
        for cycle in range(cycles):
            if not exercise(deadline, cycle):
                raise AssertionError("range handoff lost an acknowledged value")
            print(f"completed split/merge cycle {cycle + 1}", file=sys.stderr, flush=True)
        intact = True
    finally:
        properties.always(intact, "A merge either completes or leaves both ranges serving")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("seconds", type=int, nargs="?", default=60)
    parser.add_argument("--cycles", type=int, default=2)
    args = parser.parse_args()
    if args.cycles < 1:
        parser.error("--cycles must be positive")
    main(args.seconds, args.cycles)
