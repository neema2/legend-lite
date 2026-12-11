#!/usr/bin/env bash
# RECORD (2026-12-11): the compile-all benchmark's six runners (tools/compile-bench/run_all.sh's own commands) on one
# given model file, one runner at a time; each runner's output to OUT_DIR/studio-2401.<runner>.txt, then the table.
#
#   docs/records/studio-perf-model-2026-12-11/scripts/run.sh MODEL_FILE OUT_DIR [RUNS]
set -uo pipefail
M=$(cd "$(dirname "${1:?usage: run.sh MODEL_FILE OUT_DIR [RUNS]}")" && pwd)/$(basename "$1")
mkdir -p "${2:?usage: run.sh MODEL_FILE OUT_DIR [RUNS]}"
out=$(cd "$2" && pwd)
runs=${3:-10}
cd "$(dirname "$0")/../../../.."
bazel build //tools/compile-bench:wasm //tools/compile-bench:native \
  //tools/engine-runner:compile_all_bench //tools/reference:compile_all_bench || exit 1
bazel build -c opt //tools/compile-bench:native || exit 1
name=studio-2401
for r in lite-jvm lite-wasm lite-native lite-native-O2 engine pure; do
  echo "== $r $(date +%T)"
  case $r in
    lite-jvm) bazel run //tools/engine-runner:compile_all_bench -- lite --model "$M" --runs "$runs" ;;
    lite-wasm) bazel run //tools/compile-bench:wasm -- --model "$M" --runs "$runs" ;;
    lite-native) bazel run //tools/compile-bench:native -- --model "$M" --runs "$runs" ;;
    lite-native-O2) bazel run -c opt //tools/compile-bench:native -- --model "$M" --runs "$runs" ;;
    engine) bazel run //tools/engine-runner:compile_all_bench -- engine --model "$M" --runs "$runs" ;;
    pure) bazel run //tools/reference:compile_all_bench -- --model "$M" --runs "$runs" ;;
  esac > "$out/$name.$r.txt" 2> "$out/$name.$r.err"
  echo "   exit $? $(date +%T)"
done
python3 tools/compile-bench/summarize.py "$out"/*.txt
