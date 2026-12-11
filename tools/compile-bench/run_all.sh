#!/usr/bin/env bash
# Every runner of the compile-all benchmark (README.md), one at a time, over the common model and the nodeep one: the
# runs the record of 2026-12-11 made. Each runner's output goes to OUT_DIR/<model>.<runner>.txt, then summarize.py
# prints the table. On a quiet machine: it times things. About 25 minutes, most of it legend-pure's platform load.
#
#   tools/compile-bench/run_all.sh OUT_DIR [RUNS]
set -euo pipefail
mkdir -p "${1:?usage: run_all.sh OUT_DIR [RUNS]}"
out=$(cd "$1" && pwd)
runs=${2:-10}
cd "$(dirname "$0")/../.."

bazel build //tools/compile-bench:wasm //tools/compile-bench:native \
  //tools/engine-runner:compile_all_bench //tools/reference:compile_all_bench
for flavor in common nodeep; do
  name=model-2401
  if [ "$flavor" = nodeep ]; then name=model-2401-nodeep; fi
  echo "== $name $(date +%T)"
  bazel run //tools/engine-runner:compile_all_bench -- lite --flavor "$flavor" --runs "$runs" > "$out/$name.lite-jvm.txt"
  bazel run //tools/compile-bench:wasm -- --flavor "$flavor" --runs "$runs" > "$out/$name.lite-wasm.txt"
  bazel run //tools/compile-bench:native -- --flavor "$flavor" --runs "$runs" > "$out/$name.lite-native.txt"
  bazel run -c opt //tools/compile-bench:native -- --flavor "$flavor" --runs "$runs" > "$out/$name.lite-native-O2.txt"
  bazel run //tools/engine-runner:compile_all_bench -- engine --flavor "$flavor" --runs "$runs" > "$out/$name.engine.txt"
  bazel run //tools/reference:compile_all_bench -- --flavor "$flavor" --runs "$runs" > "$out/$name.pure.txt"
done
python3 tools/compile-bench/summarize.py "$out"/*.txt
