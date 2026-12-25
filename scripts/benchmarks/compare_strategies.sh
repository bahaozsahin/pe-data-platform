#!/usr/bin/env bash
# Usage: compare_strategies.sh SCENARIO PRESET REPEATS OUTPUT_DIR [ROLLBACK_REPEATS]
# Prepare an eligible project pair, then alternate strategies from identical database copies.
set -euo pipefail
export MSYS_NO_PATHCONV=1  # Git Bash would rewrite container paths.
scenario=$1 preset=$2 repeats=$3 out=$4 rollbacks=${5:-0}
root=$(dirname "$0")/../..
commit=$(git -C "$root" rev-parse HEAD)
[ -z "$(git -C "$root" status --porcelain -- src scripts db docker docker-compose.yml)" ] || commit+=-dirty
mkdir -p "$out"

project() { echo "pe-verify-bench-$1-$preset-$scenario"; }
bench() {
  local target=$1; shift
  docker compose -p "$target" -f "$root/docker-compose.yml" -f "$root/scripts/benchmarks/compose.yml" "$@"
}
tool() { local target=$1 script=$2; shift 2; bench "$target" exec -T dagster-webserver python "scripts/benchmarks/$script" "$@"; }
admin() { local target=$1; shift; bench "$target" exec -T postgres psql -qU postgres -v ON_ERROR_STOP=1 "$@"; }
stop() { bench "$(project selective)" stop; bench "$(project full)" stop; }

prepare() {
  local target
  target=$(project "$1")
  bench "$target" up -d --build dagster-webserver
  tool "$target" datasets.py /tmp/run --preset "$preset" --scenario "$scenario"
  tool "$target" baseline.py prepare --target "$target" --dataset /tmp/run
  tool "$target" baseline.py verify --target "$target" --dataset /tmp/run --output /tmp/baseline.json
  bench "$target" cp dagster-webserver:/tmp/baseline.json "$out/$scenario-$1.json"
  admin "$target" -c "ALTER DATABASE warehouse RENAME TO baseline"
}
run() {
  local target
  target=$(project "$1")
  # A file copy keeps pages, transaction IDs and sequences. The checkpoint equalizes WAL.
  admin "$target" -c "DROP DATABASE IF EXISTS warehouse" \
    -c "CREATE DATABASE warehouse OWNER warehouse TEMPLATE baseline STRATEGY file_copy" -c CHECKPOINT
  tool "$target" strategy.py run --dataset /tmp/run --target "$target" --commit "$commit" \
    --strategy "$1" "${@:2}" >> "$out/runs.jsonl"
}

trap stop EXIT
prepare selective & first=$!
prepare full & second=$!
wait $first; wait $second
full=$(project full)
bench "$full" cp "$out/$scenario-selective.json" dagster-webserver:/tmp/peer.json
tool "$full" compare.py /tmp/peer.json /tmp/baseline.json
for ((i = 0; i < repeats + rollbacks; i++)); do
  extra=()
  [ "$i" -lt "$rollbacks" ] && extra=(--rollback)
  if ((i % 2)); then order=(full selective); else order=(selective full); fi
  for strategy in "${order[@]}"; do run "$strategy" "${extra[@]}"; done
done
