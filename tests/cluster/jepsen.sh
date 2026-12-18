#!/usr/bin/env bash
#===----------------------------------------------------------------------===#
# Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
# SPDX-License-Identifier: MIT
#===----------------------------------------------------------------------===#

# Run Jepsen against the Compose cluster while killing and restarting a
# random voter, so it sees leader changes and lost connections. Run it by
# hand from any directory, one instance per Docker engine: the cluster's
# fixed subnet and container names admit only one. Its exit status is
# Jepsen's verdict.
#
#   $1         Seconds of workload, default 60.
#   BASISDB_CLOCK_SKEW_US   Signed offset on node 2, up to 100000 microseconds.
#   BASISDB_TLS   Set to 1 to exercise mutual TLS on both node ports.
#   BASISDB_TOPOLOGY   Set to 1 to run a delete-heavy split and merge workload
#                      alongside Jepsen and require both topology changes.
#   WORKLOAD   register (default) or append, as singleton_driver_jepsen takes.
#   BASISDB_CROSS_RANGE   Overrides the timestamped split layout, which append
#                        otherwise enables by default.
set -euo pipefail

# The directory that holds this script, build.sh and the Compose config.
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
readonly HERE

readonly SECONDS_OF_WORKLOAD=${1:-60}
# List-append exercises transactions across ranges. The register workload
# uses the standard split layout unless the caller overrides it.
if [[ "${WORKLOAD:-register}" == append ]]; then
  export BASISDB_CROSS_RANGE="${BASISDB_CROSS_RANGE:-1}"
fi

# Compose scoped to a project of its own, so cleanup removes only this run.
COMPOSE=(docker compose -p "basisdb-jepsen-$$" -f "$HERE/config/docker-compose.yaml")
# Enable mutual TLS on both node ports when this run requests it.
if [[ "${BASISDB_TLS:-0}" == 1 ]]; then
  COMPOSE+=(-f "$HERE/config/docker-compose.tls.yaml")
fi
# Mount the shared run store and request small topology thresholds.
if [[ "${BASISDB_TOPOLOGY:-0}" == 1 ]]; then
  COMPOSE+=(-f "$HERE/config/docker-compose.topology.yaml")
fi
readonly -a COMPOSE


# The replicas, the voters among them, and how often a voter is killed.
# node-4 boots outside the voter set, and nothing adds it during this run.
readonly -a REPLICAS=(node-1 node-2 node-3 node-4)
readonly -a VOTERS=(node-1 node-2 node-3)
readonly KILL_INTERVAL=5

# Kill a random voter every KILL_INTERVAL seconds and start it again, for
# as long as the script runs.
kill_replicas() {
  local node
  while true; do
    sleep "$KILL_INTERVAL"
    node=${VOTERS[RANDOM % ${#VOTERS[@]}]}
    "${COMPOSE[@]}" kill "$node" >/dev/null 2>&1 || true
    printf 'killed %s\n' "$node" >&2
    sleep 2
    "${COMPOSE[@]}" start "$node" >/dev/null 2>&1 || true
  done
}

# Stop the killer and remove the run's containers and volumes on any exit,
# showing the replica logs first when Jepsen failed.
cleanup() {
  local status=$?
  if [[ -n "${KILLER:-}" ]]; then
    kill "$KILLER" 2>/dev/null || true
  fi
  if [[ -n "${CLOCK_PID:-}" ]]; then
    kill "$CLOCK_PID" 2>/dev/null || true
  fi
  if [[ -n "${TOPOLOGY_PID:-}" ]]; then
    kill "$TOPOLOGY_PID" 2>/dev/null || true
  fi
  if (( status != 0 )); then
    "${COMPOSE[@]}" logs "${REPLICAS[@]}" >&2
  fi
  "${COMPOSE[@]}" down --volumes
}
trap cleanup EXIT

# Build the images, draw the nodes' storage limits, and start the cluster and
# the Jepsen container.
"$HERE/build.sh"
"${COMPOSE[@]}" run --rm --no-deps -T --entrypoint python driver knobs.py
"${COMPOSE[@]}" up -d --no-build "${REPLICAS[@]}" jepsen
if [[ "${BASISDB_TOPOLOGY:-0}" == 1 ]]; then
  "${COMPOSE[@]}" run --rm --no-deps -T --entrypoint python driver workload.py ready
fi

# Disrupt the cluster in the background while Jepsen runs.
kill_replicas &
KILLER=$!

# Exercise split and merge with temporary keys between the append stripes.
if [[ "${BASISDB_TOPOLOGY:-0}" == 1 ]]; then
  "${COMPOSE[@]}" run --rm --no-deps -T --entrypoint python driver \
    topology.py "$SECONDS_OF_WORKLOAD" &
  readonly TOPOLOGY_PID=$!
fi

# Sample the same safety properties as the state machine during skew runs.
if [[ "${BASISDB_CLOCK_SKEW_US:-0}" != 0 ]]; then
  "${COMPOSE[@]}" run --rm --no-deps -T --entrypoint python driver \
    checks.py "$SECONDS_OF_WORKLOAD" &
  readonly CLOCK_PID=$!
fi

# Run the same command the fault-injection harness runs.
"${COMPOSE[@]}" exec -T -e JEPSEN_TIME_LIMIT="$SECONDS_OF_WORKLOAD" \
  -e WORKLOAD="${WORKLOAD:-register}" jepsen \
  /opt/harness/test/v1/jepsen/singleton_driver_jepsen

# Require progress from the companion workload as well as a valid Jepsen history.
if [[ -n "${TOPOLOGY_PID:-}" ]]; then
  wait "$TOPOLOGY_PID"
fi
if [[ -n "${CLOCK_PID:-}" ]]; then
  wait "$CLOCK_PID"
fi
