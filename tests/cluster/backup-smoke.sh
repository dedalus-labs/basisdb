#!/usr/bin/env bash
#===----------------------------------------------------------------------===#
# Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
# SPDX-License-Identifier: MIT
#===----------------------------------------------------------------------===#

# Back up a live Compose cluster to MinIO, wipe its volumes, and verify the
# backup on a new seed. Use one cluster test per Docker engine.
#
#   BASISDB_ENCRYPTION   Set to 1 to exercise encrypted backups and sorted runs.
set -euo pipefail

# The cluster images, driver, and Compose configurations.
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
readonly HERE
# The dedicated Compose project owns only the containers and volumes for this drill.
readonly PROJECT="basisdb-backup-$$"
COMPOSE=(docker compose -p "$PROJECT" -f "$HERE/config/docker-compose.yaml"   -f "$HERE/config/docker-compose.backup.yaml")
if [[ "${BASISDB_ENCRYPTION:-0}" == 1 ]]; then
  COMPOSE+=(-f "$HERE/config/docker-compose.encryption.yaml")
fi
readonly -a COMPOSE
# The source nodes and the driver that takes and verifies their backup.
readonly -a SOURCE=(node-1 node-2 node-3 node-4)
readonly -a DRIVER=("${COMPOSE[@]}" run --rm --no-deps -T --entrypoint python driver)

# Preserve logs on failure, then remove this project's resources.
cleanup() {
  local status=$?
  if (( status != 0 )); then
    "${COMPOSE[@]}" logs >&2
  fi
  "${COMPOSE[@]}" down --volumes
}
trap cleanup EXIT

# Start the object store and prepare the bucket before the source cluster starts.
"${COMPOSE[@]}" build node-1
"${COMPOSE[@]}" build driver
"${COMPOSE[@]}" up -d minio
"${COMPOSE[@]}" run --rm --no-deps -T minio-client ready target
"${COMPOSE[@]}" run --rm --no-deps -T minio-client mb --ignore-existing target/backups
"${DRIVER[@]}" knobs.py
"${COMPOSE[@]}" up -d --no-build "${SOURCE[@]}"

# Save the independently checked cut from the live cluster.
CUT=$("${DRIVER[@]}" backup.py capture | jq -ce 'select(has("cuts"))')
readonly CUT

# Erase the source's Raft, snapshot and run state while preserving MinIO and the key.
"${COMPOSE[@]}" rm -sf "${SOURCE[@]}"
for volume in "${SOURCE[@]}"; do
  docker volume rm "${PROJECT}_$volume"
done
if [[ "${BASISDB_ENCRYPTION:-0}" == 1 ]]; then
  docker volume rm "${PROJECT}_runs"
fi

# Restore and read a new cluster, including after its seed has restarted.
"${DRIVER[@]}" backup.py verify "$CUT"
