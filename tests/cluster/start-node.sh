#!/usr/bin/env bash
#===----------------------------------------------------------------------===#
# Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
# SPDX-License-Identifier: MIT
#===----------------------------------------------------------------------===#

# Start node $BASISDB_NODE once the driver has written its storage limits to
# the shared knobs volume. The driver draws them after the timeline branches,
# so each timeline runs other limits. A restart reads the same file again.
#
#   BASISDB_NODE        Selects the storage settings for this replica.
#   BASISDB_CROSS_RANGE Set to 1 to spread workloads across timestamped ranges.
set -euo pipefail

# The driver writes these settings to the shared volume for this replica.
: "${BASISDB_NODE:?set BASISDB_NODE to the replica number}"
readonly KNOBS=/knobs/node-$BASISDB_NODE.toml
# The base configuration uses read-only mounts, so write overrides separately.
readonly CONFIG=/tmp/basisdb.toml
# Bound test time on the shared host and place append, bank and ring keys
# on both sides of their respective boundaries.
readonly CROSS_RANGE="${BASISDB_CROSS_RANGE:-0}"
readonly SPLITS='split_keys = ["append/1/", "bank/b", "cycle/", "cycle/16", "fault-test", "fill/", "s/"]'

# Wait for the driver to choose the same settings every time this node starts.
until [[ -s "$KNOBS" ]]; do sleep 0.1; done

# The base ends in [storage], so the driver settings extend that table.
if [[ "$CROSS_RANGE" == 1 ]]; then
  sed "s|^split_keys = .*|$SPLITS|" /etc/basisdb.toml > "$CONFIG"
  cat "$KNOBS" >> "$CONFIG"
else
  cat /etc/basisdb.toml "$KNOBS" > "$CONFIG"
fi

# Run every workload with bounded time. Only the test binary accepts skew.
if [[ "$BASISDB_NODE" == 2 && "${BASISDB_CLOCK_SKEW_US:-0}" != 0 ]]; then
  [[ "$BASISDB_CLOCK_SKEW_US" =~ ^-?[1-9][0-9]{0,5}$ ]] || exit 2
  printf '\n[time]\nmode = "test-skew"\noffset_us = %s\n' "$BASISDB_CLOCK_SKEW_US" >> "$CONFIG"
else
  printf '\n[time]\nmode = "test-bounded"\n' >> "$CONFIG"
fi

# Keep signal handling and the container's exit state with the node.
exec bdb start --config "$CONFIG"
