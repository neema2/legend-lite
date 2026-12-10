#!/usr/bin/env bash
# REPACK THE PR SHARDS (the CI clean sheet, 2026-12-07, phase 1): each lane's tests from Bazel, the per-target times
# from a run's evidence, packed by tools/ci/shards.py into tools/ci/shards.json.
#   tools/ci/repack.sh [<times.tsv> [count] [count_late]]   (the early and late shard counts, default the committed map's)
# With no times, the PR map is packed from the last green run of gate.yml on main (tools/ci/run_times.py; 2026-12-09, so
# a contributor whose new test fails //tools/ci:shards_test runs one command, with nothing to fetch first).
# A platform's own map (the nightly redesign, 2026-12-08): SHARDS_OUT=tools/ci/shards-macos.json SHARDS_PARALLEL=1
# SHARDS_PARALLEL_C=1 tools/ci/repack.sh <macOS times> 16 14
# Every map holds only the tests Bazel runs on its platform (CI where Bazel judges, PR 3, 2026-12-10: below).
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
parallel=()
[ -z "${SHARDS_PARALLEL:-}" ] || parallel+=(--parallel "$SHARDS_PARALLEL")
[ -z "${SHARDS_PARALLEL_C:-}" ] || parallel+=(--parallel-c "$SHARDS_PARALLEL_C")
# THE NIGHT'S EXTRA MAP (§9.5): SHARDS_ROOT=//gates:nightly_extra SHARDS_OUT=tools/ci/shards-linux-nightly.json
# SHARDS_C_LANES=nightly_corpora,nightly_reports SHARDS_KEY_PREFIX=extra tools/ci/repack.sh <times> 4 4
root=${SHARDS_ROOT:-//gates:lanes}
[ -z "${SHARDS_C_LANES+x}" ] || parallel+=(--c-lanes "$SHARDS_C_LANES")
[ -z "${SHARDS_KEY_PREFIX:-}" ] || parallel+=(--key-prefix "$SHARDS_KEY_PREFIX")
# the platform the map is for, by its name: //tools/platforms's ci_<platform>, what Bazel is asked about below
case "$(basename "$out" .json)" in
  shards | shards-linux-nightly) platform=ci_linux ;;
  shards-linux-arm) platform=ci_linux_arm ;;
  shards-macos) platform=ci_macos ;;
  shards-windows) platform=ci_windows ;;
  *) echo "$out: no platform of //tools/platforms is known for this map (tools/ci/repack.sh's list)" >&2; exit 2 ;;
esac
lanes=$(mktemp)
cpus=$(mktemp)
sharded=$(mktemp)
late=$(mktemp)
answers=$(mktemp)
incompatible=$(mktemp)
trap 'rm -f "$lanes" "$cpus" "$sharded" "$late" "$answers" "$incompatible" ${fetched:+"$fetched"}' EXIT
# the lanes are //gates:lanes' suites (each a test_suite of gates/BUILD.bazel)
# the lanes' tests, as one query expression: the union of each lane's (a manual suite inside the root, as the night's
# extra lanes are, is not expanded by tests() of the root)
lane_list=$(bazel query "kind(test_suite, deps($root, 1)) except $root" 2>/dev/null | sed 's#^//gates:##')
tests_expr=$(for l in $lane_list; do printf 'tests(//gates:%s) + ' "$l"; done | sed 's/ + $//')
[ -n "$tests_expr" ] || { echo "no lane under $root" >&2; exit 1; }
for lane in $lane_list; do
  bazel query "tests(//gates:$lane)" 2>/dev/null | sed "s#^#$lane\t#" >> "$lanes"
done
# THE TESTS THE MAP'S PLATFORM RUNS (CI where Bazel judges, PR 3, 2026-12-10: docs/records/ci-bazel-judges-2026-12-10/
# PLAN.md section 6.6): Bazel's own answer for that platform (`bazel cquery --platforms`), over the tests that can be
# incompatible with one -- a target_compatible_with in the test or in anything it depends on; the rest run everywhere.
# One Bazel finds incompatible goes in no job of the map (shards.py), so no shard is left with nothing Bazel runs there
# (it would exit 4: no test to run). Bazel reads a test's own constraint before anything it depends on, so that much it
# answers from any machine. Analysing further for another platform than this machine's can fail (Python's wheels are
# resolved for this machine alone; no C toolchain here targets macOS or Windows): cquery says so and exits 1, expected
# here, and such a test stays in the map, where Bazel skips it if a dependency rules it out. //tools/ci:shards_test
# holds the map to this answer (tools/ci/BUILD.bazel's `constrained`, the same query).
constrained=$(bazel query "($tests_expr) intersect rdeps(($tests_expr), attr(target_compatible_with, '//', deps($tests_expr)))" \
  2>/dev/null | tr '\n' ' ')
if [ -n "${constrained// /}" ]; then
  set +e
  bazel cquery --platforms="//tools/platforms:$platform" --keep_going "set($constrained)" --output=starlark \
    --starlark:expr='str(target.label).removeprefix("@@") + ("\tincompatible" if "IncompatiblePlatformProvider" in (providers(target) or {}) else "\tcompatible")' \
    > "$answers" 2>/dev/null
  code=$?
  set -e
  [ "$code" = 0 ] || [ "$code" = 1 ] || { echo "bazel cquery for $platform failed (exit $code)" >&2; exit 1; }
  [ -s "$answers" ] || { echo "bazel cquery for $platform answered for no test" >&2; exit 1; }
  awk -F'\t' '$2 == "incompatible" {print $1}' "$answers" > "$incompatible"
  echo "Bazel, for $platform: $(wc -l < "$incompatible" | tr -d ' ') of the $(wc -w <<< "$constrained" | tr -d ' ') tests that can be incompatible are; $(( $(wc -w <<< "$constrained") - $(wc -l < "$answers") )) not analysable for it here"
fi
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
  --late "$late" --count-late "$count_late" --needs "$needs" --builds tools/ci/builds.json --incompatible "$incompatible" \
  ${parallel[@]+"${parallel[@]}"} > "$out"
rm -f "$needs"
echo "$out: $(python3 -I -c 'import json,sys; m=json.load(open(sys.argv[1])); print(len(m["shards"]), "shards,", sum(len(s["targets"]) for s in m["shards"]), "targets; longest estimate", m["shards"][0]["est_s"], "s; unmeasured", len(m["unmeasured"]), "; incompatible", len(m["incompatible"]))' "$out")"
