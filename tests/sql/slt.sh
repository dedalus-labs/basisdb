#!/usr/bin/env bash
#===----------------------------------------------------------------------===#
# Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
# SPDX-License-Identifier: MIT
#===----------------------------------------------------------------------===#

# Measure how much of the SQLite sqllogictest corpus BasisDB's SQL passes, and
# write the result to CONFORMANCE.md next to this script. Run it by hand from
# any directory. --strict checks the five required SELECT files instead of
# regenerating the report and fails on any missing coverage.
#
#   $1                 Use --strict for the gate or --all to print every file.
#   SLT_CACHE          Verified archive cache, under HOME by default.
#   SQLCHECK           Path to a built checker, otherwise build it here.
#   CARGO_TARGET_DIR   Cargo build output directory.
set -euo pipefail

if (( $# > 1 )) || [[ $# == 1 && $1 != --strict && $1 != --all ]]; then
  printf 'Usage: %s [--strict|--all]\n' "$0" >&2
  exit 2
fi

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
readonly HERE
ROOT=$(cd "$HERE/../.." && pwd)
readonly ROOT

# The corpus is public domain and too large to vendor, so it is fetched at a
# pinned commit and checked against this digest.
readonly COMMIT=c93ac416f05635ff5cc490009add936d9753d01d
readonly SHA256=0b02c1f4ab85a6c3fc69ace07bb05d24a2b256b99503f78700b2832fb1296b80
readonly URL=https://codeload.github.com/gregrahn/sqllogictest/tar.gz/$COMMIT
readonly CACHE=${SLT_CACHE:-$HOME/.cache/basisdb/slt}
readonly ARCHIVE=$CACHE/sqllogictest-$COMMIT.tar.gz
WORK=$(mktemp -d)
readonly WORK
trap 'rm -rf "$WORK"' EXIT
readonly CORPUS=$WORK/sqllogictest-$COMMIT/test

# The files measured, relative to the corpus's test directory.
readonly -a REQUIRED=(select1.test select2.test select3.test select4.test select5.test)
readonly -a FILES=("${REQUIRED[@]}" evidence index/between/1)

mkdir -p "$CACHE"
archive=$ARCHIVE
if [[ ! -f $archive ]]; then
  archive=$WORK/corpus.tar.gz
  curl -fsSL -o "$archive" "$URL"
fi
printf '%s  %s\n' "$SHA256" "$archive" | shasum -a 256 -c >/dev/null
if [[ $archive != "$ARCHIVE" ]]; then
  mv "$archive" "$ARCHIVE"
fi
if [[ ${1:-} == --all ]]; then
  tar -xzf "$ARCHIVE" -C "$WORK" "sqllogictest-$COMMIT/test"
else
  tar -xzf "$ARCHIVE" -C "$WORK" "${FILES[@]/#/sqllogictest-$COMMIT/test/}"
fi

if [[ -z ${SQLCHECK:-} ]]; then
  cargo build --release --locked -p basisdb-sqltest --bin bdb-sqlcheck --manifest-path "$ROOT/Cargo.toml"
  SQLCHECK="${CARGO_TARGET_DIR:-$ROOT/target}/release/bdb-sqlcheck"
fi
if [[ ${1:-} == --all ]]; then
  cd "$CORPUS"
  find . -type f -name '*.test' | LC_ALL=C sort > "$WORK/paths"
  files=()
  while IFS= read -r path; do
    files+=("${path#./}")
  done < "$WORK/paths"
  if (( ${#files[@]} != 622 )); then
    printf 'Expected 622 files in the pinned archive, found %s\n' "${#files[@]}" >&2
    exit 1
  fi
  "$SQLCHECK" slt --target in-process "${files[@]}"
  exit 0
fi
if (( $# )); then
  (cd "$CORPUS" && "$SQLCHECK" slt --strict "${REQUIRED[@]}")
  exit 0
fi
TABLE=$(
  cd "$CORPUS"
  find "${FILES[@]}" -name '*.test' | sort \
    | xargs "$SQLCHECK" slt --target in-process
)
readonly TABLE

cat > "$HERE/CONFORMANCE.md" <<EOF
# SQL conformance

BasisDB's SQL measured against the SQLite sqllogictest corpus, run on the
in-process session as the \`postgresql\` engine by \`tests/sql/slt.sh\`.
A record is refused when BasisDB answers SQLSTATE 0A000, or when it reads a
table that an earlier refusal left uncreated.

- Date: $(date -u +%Y-%m-%d)
- Corpus: gregrahn/sqllogictest at \`$COMMIT\`

$TABLE
EOF
printf 'Wrote %s/CONFORMANCE.md\n' "$HERE"
