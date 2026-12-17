#!/usr/bin/env bash
# searchbench entry point for Ravel: identity, then the shared driver.
set -euo pipefail
cd "$(dirname "$0")"
export ENGINE_NAME="Ravel"
export ENGINE_TAGS='["Rust","SQL","Object storage"]'
export SEARCHBENCH_QUERIES="${SEARCHBENCH_QUERIES:-queries.sql}"
exec ../lib/benchmark.sh "$@"
