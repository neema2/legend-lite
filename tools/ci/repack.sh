#!/usr/bin/env bash
# REPACK THE PR SHARDS (the CI clean sheet, 2026-12-07, phase 1): each lane's tests from Bazel, the per-target times
# from a run's evidence, packed by tools/ci/shards.py into tools/ci/shards.json.
#   tools/ci/repack.sh <times.tsv> [count]     (count: the shard count, default the committed map's)
set -euo pipefail
cd "$(dirname "$0")/../.."
times=${1:?a times TSV (target TAB seconds, or the evidence TSV of a run)}
count=${2:-$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["count"])' tools/ci/shards.json)}
lanes=$(mktemp)
trap 'rm -f "$lanes"' EXIT
# the lanes are //gates:lanes' suites (each a test_suite of gates/BUILD.bazel)
for lane in $(bazel query 'kind(test_suite, deps(//gates:lanes, 1)) except //gates:lanes' 2>/dev/null | sed 's#^//gates:##'); do
  bazel query "tests(//gates:$lane)" 2>/dev/null | sed "s#^#$lane\t#" >> "$lanes"
done
python3 -I tools/ci/shards.py --lanes "$lanes" --times "$times" --count "$count" > tools/ci/shards.json
echo "tools/ci/shards.json: $(python3 -I -c 'import json,sys; m=json.load(open(sys.argv[1])); print(len(m["shards"]), "shards,", sum(len(s["targets"]) for s in m["shards"]), "targets; longest estimate", m["shards"][0]["est_s"], "s; unmeasured", len(m["unmeasured"]))' tools/ci/shards.json)"
