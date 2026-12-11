#!/usr/bin/env bash
# REPACK THE PR SHARDS (the CI clean sheet, 2026-12-07, phase 1): each lane's tests from Bazel, the per-target times
# from a run's evidence, packed by tools/ci/shards.py into tools/ci/shards.json.
#   tools/ci/repack.sh [<times.tsv> [count] [count_late] [count_c]]   (the early and late shard counts, and the early
#   C pool's share of the first, default the committed map's; a map naming no count_c splits by load)
# With no times, the PR map is packed from the last green run of gate.yml on main (tools/ci/run_times.py; 2026-12-09, so
# a contributor whose new test fails //tools/ci:shards_test runs one command, with nothing to fetch first).
# A platform's own map (the nightly redesign, 2026-12-08): SHARDS_OUT=tools/ci/shards-macos.json SHARDS_PARALLEL=1
# SHARDS_PARALLEL_C=1 tools/ci/repack.sh <macOS times> 12 12
# A platform's map holds the lanes of its platform's suite (tools/ci/platform_suites.bzl; CI where Bazel judges, PR 5,
# 2026-12-11): the PR map, Linux x86-64's, //gates:lanes'; macOS's, Windows' and Linux arm64's,
# //gates:lanes_every_platform's.
set -euo pipefail
cd "$(dirname "$0")/../.."
out=${SHARDS_OUT:-tools/ci/shards.json}
times=${1:-}
if [ -z "$times" ]; then
  [ "$out" = tools/ci/shards.json ] || { echo "a platform's or the night's map takes a times TSV of its own runs (above)" >&2; exit 2; }
  run=$(gh api 'repos/{owner}/{repo}/actions/workflows/gate.yml/runs?branch=main&status=success&event=push&per_page=1' \
    --jq '.workflow_runs[0].id // empty')
  [ -n "$run" ] || { echo "no green run of gate.yml on main to read times from" >&2; exit 1; }
  times=$(mktemp)
  fetched=$times
  python3 -I tools/ci/run_times.py "$run" > "$times"
  echo "times from main's last green run, $run: $(wc -l < "$times") targets"
fi
[ -f "$out" ] || cp tools/ci/shards.json "$out"
count=${2:-$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["count"])' "$out")}
count_late=${3:-$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1])).get("count_late", 0))' "$out")}
# the early C pool's share (CI where Bazel judges, PR 6, 2026-12-11: shards.py's --count-c says why), kept as the
# counts are
count_c=${4:-$(python3 -I -c 'import json,sys; c=json.load(open(sys.argv[1])).get("count_c"); print("" if c is None else c)' "$out")}
parallel=()
[ -z "$count_c" ] || parallel+=(--count-c "$count_c")
[ -z "${SHARDS_PARALLEL:-}" ] || parallel+=(--parallel "$SHARDS_PARALLEL")
[ -z "${SHARDS_PARALLEL_C:-}" ] || parallel+=(--parallel-c "$SHARDS_PARALLEL_C")
# THE NIGHT'S EXTRA MAP (§9.5): SHARDS_ROOT=//gates:nightly_extra SHARDS_OUT=tools/ci/shards-linux-nightly.json
# SHARDS_C_LANES=nightly_reports SHARDS_KEY_PREFIX=extra SHARDS_PARALLEL=2 SHARDS_PARALLEL_C=2 tools/ci/repack.sh <times> 2 1
# (the measurements and the scale tests alone since 2026-12-10: CI where Bazel judges, PR 5, moved the heavy correctness
# groups into the PR lanes)
# THE SUITE WHOSE LANES THE MAP HOLDS (CI where Bazel judges, PR 5, 2026-12-11): a platform's map, its platform's
# (tools/ci/platform_suites.bzl); the night's extra map, SHARDS_ROOT
suite=$(python3 -I tools/ci/shards.py --suite-of-map "$out")
if [ -n "$suite" ]; then
  [ -z "${SHARDS_ROOT:-}" ] || [ "$SHARDS_ROOT" = "$suite" ] || {
    echo "$out is a platform's map: it holds $suite (tools/ci/platform_suites.bzl), not SHARDS_ROOT=$SHARDS_ROOT" >&2
    exit 2
  }
  root=$suite
else
  root=${SHARDS_ROOT:?"$out is no platform's map (tools/ci/platform_suites.bzl): SHARDS_ROOT names its lanes' suite"}
fi
echo "$out: the lanes of $root"
[ -z "${SHARDS_C_LANES+x}" ] || parallel+=(--c-lanes "$SHARDS_C_LANES")
[ -z "${SHARDS_KEY_PREFIX:-}" ] || parallel+=(--key-prefix "$SHARDS_KEY_PREFIX")
lanes=$(mktemp)
cpus=$(mktemp)
sharded=$(mktemp)
late=$(mktemp)
trap 'rm -f "$lanes" "$cpus" "$sharded" "$late" ${fetched:+"$fetched"}' EXIT
# the lanes are the root's suites (each a test_suite of gates/BUILD.bazel)
# the lanes' tests, as one query expression: the union of each lane's (a manual suite inside the root, as the night's
# extra lanes are, is not expanded by tests() of the root)
lane_list=$(bazel query "kind(test_suite, deps($root, 1)) except $root" 2>/dev/null | sed 's#^//gates:##')
tests_expr=$(for l in $lane_list; do printf 'tests(//gates:%s) + ' "$l"; done | sed 's/ + $//')
[ -n "$tests_expr" ] || { echo "no lane under $root" >&2; exit 1; }
for lane in $lane_list; do
  bazel query "tests(//gates:$lane)" 2>/dev/null | sed "s#^#$lane\t#" >> "$lanes"
done
# the tests that hold more than one core (a `cpu:N` tag): their time counts N times toward a shard's load
bazel query "attr(tags, 'cpu:[0-9]+', ($tests_expr))" --output=label_kind 2>/dev/null | awk '{print $NF}' | while read -r t; do
  n=$(bazel query "$t" --output=build 2>/dev/null | grep -oE '"cpu:[0-9]+"' | head -1 | tr -dc 0-9)
  printf '%s\t%s\n' "$t" "$n"
done > "$cpus"
# the tests split by Bazel (a shard_count): a time is a shard's, and the target's N shards all run in its job
bazel query "attr(shard_count, '^([2-9]|[1-9][0-9]+)$', ($tests_expr))" 2>/dev/null | while read -r t; do
  n=$(bazel query "$t" --output=build 2>/dev/null | grep -oE 'shard_count = [0-9]+' | head -1 | tr -dc 0-9)
  printf '%s\t%s\n' "$t" "$n"
done > "$sharded"
# the LATE tests (2026-12-08): every test that reads a piece of the build stage (tools/ci/builds.json) waits for it;
# the others start with it
heavy=$(python3 -I -c 'import json,sys; d=json.load(open(sys.argv[1])); print(" ".join([t for b in d["builds"] for t in b["targets"]] + d["product_heavy"]))' tools/ci/builds.json)
bazel query "($tests_expr) intersect rdeps(($tests_expr), set($heavy))" 2>/dev/null > "$late"
# what each late test waits for (knob 1, 2026-12-08): the build jobs whose pieces it reads, one query a job (the
# product job's are builds.json's product_heavy)
needs=$(mktemp)
groups=$(python3 -I -c 'import json,sys; d=json.load(open(sys.argv[1])); [print(b["key"] + "=" + " ".join(b["targets"])) for b in d["builds"]]; print("product=" + " ".join(d["product_heavy"]))' tools/ci/builds.json)
while IFS='=' read -r key targets; do
  bazel query "($tests_expr) intersect rdeps(($tests_expr), set($targets))" 2>/dev/null | sed "s#\$#\t$key#"
done <<< "$groups" | python3 -I -c 'import sys,collections; d=collections.defaultdict(list)
for l in sys.stdin:
    t,k=l.rstrip("\n").split("\t"); d[t].append(k)
[print(t + "\t" + ",".join(sorted(ks))) for t,ks in sorted(d.items())]' > "$needs"
python3 -I tools/ci/shards.py --lanes "$lanes" --times "$times" --count "$count" --cpus "$cpus" --shards "$sharded" \
  --late "$late" --count-late "$count_late" --needs "$needs" --builds tools/ci/builds.json ${parallel[@]+"${parallel[@]}"} > "$out"
rm -f "$needs"
echo "$out: $(python3 -I -c 'import json,sys; m=json.load(open(sys.argv[1])); print(len(m["shards"]), "shards,", sum(len(s["targets"]) for s in m["shards"]), "targets; longest estimate", m["shards"][0]["est_s"], "s; unmeasured", len(m["unmeasured"]))' "$out")"
