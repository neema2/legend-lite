#!/usr/bin/env bash
# REPACK THE PR SHARDS (the CI clean sheet, 2026-12-07, phase 1): each lane's tests from Bazel, the per-target times
# from a run's evidence, packed by tools/ci/shards.py into tools/ci/shards.json.
#   tools/ci/repack.sh <times.tsv> [count] [count_late]     (the early and late shard counts, default the committed map's)
# A platform's own map (the nightly redesign, 2026-12-08): SHARDS_OUT=tools/ci/shards-macos.json SHARDS_PARALLEL=1
# SHARDS_PARALLEL_C=1 tools/ci/repack.sh <macOS times> 16 14
set -euo pipefail
cd "$(dirname "$0")/../.."
times=${1:?a times TSV (target TAB seconds, or the evidence TSV of a run)}
out=${SHARDS_OUT:-tools/ci/shards.json}
[ -f "$out" ] || cp tools/ci/shards.json "$out"
count=${2:-$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["count"])' "$out")}
count_late=${3:-$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1])).get("count_late", 0))' "$out")}
parallel=()
[ -z "${SHARDS_PARALLEL:-}" ] || parallel+=(--parallel "$SHARDS_PARALLEL")
[ -z "${SHARDS_PARALLEL_C:-}" ] || parallel+=(--parallel-c "$SHARDS_PARALLEL_C")
lanes=$(mktemp)
cpus=$(mktemp)
sharded=$(mktemp)
late=$(mktemp)
trap 'rm -f "$lanes" "$cpus" "$sharded" "$late"' EXIT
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
# the LATE tests (2026-12-08): every test that reads a piece of the build stage (tools/ci/builds.json) waits for it;
# the others start with it
heavy=$(python3 -I -c 'import json,sys; d=json.load(open(sys.argv[1])); print(" ".join([t for b in d["builds"] for t in b["targets"]] + d["product_heavy"]))' tools/ci/builds.json)
bazel query "tests(//gates:lanes) intersect rdeps(tests(//gates:lanes), set($heavy))" 2>/dev/null > "$late"
# what each late test waits for (knob 1, 2026-12-08): the build jobs whose pieces it reads, one query a job (the
# product job's are builds.json's product_heavy)
needs=$(mktemp)
groups=$(python3 -I -c 'import json,sys; d=json.load(open(sys.argv[1])); [print(b["key"] + "=" + " ".join(b["targets"])) for b in d["builds"]]; print("product=" + " ".join(d["product_heavy"]))' tools/ci/builds.json)
while IFS='=' read -r key targets; do
  bazel query "tests(//gates:lanes) intersect rdeps(tests(//gates:lanes), set($targets))" 2>/dev/null | sed "s#\$#\t$key#"
done <<< "$groups" | python3 -I -c 'import sys,collections; d=collections.defaultdict(list)
for l in sys.stdin:
    t,k=l.rstrip("\n").split("\t"); d[t].append(k)
[print(t + "\t" + ",".join(sorted(ks))) for t,ks in sorted(d.items())]' > "$needs"
python3 -I tools/ci/shards.py --lanes "$lanes" --times "$times" --count "$count" --cpus "$cpus" --shards "$sharded" \
  --late "$late" --count-late "$count_late" --needs "$needs" --builds tools/ci/builds.json "${parallel[@]}" > "$out"
rm -f "$needs"
echo "$out: $(python3 -I -c 'import json,sys; m=json.load(open(sys.argv[1])); print(len(m["shards"]), "shards,", sum(len(s["targets"]) for s in m["shards"]), "targets; longest estimate", m["shards"][0]["est_s"], "s; unmeasured", len(m["unmeasured"]))' "$out")"
