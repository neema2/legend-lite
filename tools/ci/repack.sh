#!/usr/bin/env bash
# REPACK THE PR SHARDS (the CI clean sheet, 2026-12-07, phase 1): each lane's tests from Bazel, the per-target times
# from a run's evidence, packed by tools/ci/shards.py into tools/ci/shards.json.
#   tools/ci/repack.sh <times.tsv> [count]     (count: the shard count, default the committed map's)
set -euo pipefail
cd "$(dirname "$0")/../.."
times=${1:?a times TSV (target TAB seconds, or the evidence TSV of a run)}
count=${2:-$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["count"])' tools/ci/shards.json)}
lanes=$(mktemp)
cpus=$(mktemp)
sharded=$(mktemp)
trap 'rm -f "$lanes" "$cpus" "$sharded"' EXIT
# the lanes are //gates:lanes' suites (each a test_suite of gates/BUILD.bazel)
for lane in $(bazel query 'kind(test_suite, deps(//gates:lanes, 1)) except //gates:lanes' 2>/dev/null | sed 's#^//gates:##'); do
  bazel query "tests(//gates:$lane)" 2>/dev/null | sed "s#^#$lane\t#" >> "$lanes"
done
# the tests that hold more than one core (a `cpu:N` tag): their time counts N times toward a shard's load
bazel query 'attr(tags, "cpu:[0-9]+", tests(//gates:lanes))' --output=label_kind 2>/dev/null | awk '{print $NF}' | while read -r t; do
  n=$(bazel query "$t" --output=build 2>/dev/null | grep -oE '"cpu:[0-9]+"' | head -1 | tr -dc 0-9)
  printf '%s\t%s\n' "$t" "$n"
done > "$cpus"
# the tests split by Bazel (a shard_count): a time is a shard's, and the target's N shards all run in its job
bazel query 'attr(shard_count, "^([2-9]|[1-9][0-9]+)$", tests(//gates:lanes))' 2>/dev/null | while read -r t; do
  n=$(bazel query "$t" --output=build 2>/dev/null | grep -oE 'shard_count = [0-9]+' | head -1 | tr -dc 0-9)
  printf '%s\t%s\n' "$t" "$n"
done > "$sharded"
python3 -I tools/ci/shards.py --lanes "$lanes" --times "$times" --count "$count" --cpus "$cpus" --shards "$sharded" > tools/ci/shards.json
echo "tools/ci/shards.json: $(python3 -I -c 'import json,sys; m=json.load(open(sys.argv[1])); print(len(m["shards"]), "shards,", sum(len(s["targets"]) for s in m["shards"]), "targets; longest estimate", m["shards"][0]["est_s"], "s; unmeasured", len(m["unmeasured"]))' tools/ci/shards.json)"
