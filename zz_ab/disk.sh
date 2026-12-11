#!/bin/bash
# THROWAWAY (round 3): CI's builds with every action a remote cache hit, with and without the disk cache: the product
# job's build, and the warehouse lane's old images step (every output of its tests downloaded).
set -euo pipefail
OUT="$RUNNER_TEMP/ab"; mkdir -p "$OUT"
F=(--config=ci --repository_cache="$HOME/.cache/bazel-repo")
if [ "$DISK" = without ]; then F+=(--disk_cache=); fi
if [ "$CASE" = product ]; then
  python3 -I zz_ab/tsrun.py bazel build "${F[@]}" --profile="$OUT/prof.json.gz" --skip_incompatible_explicit_targets \
    //:java //:web //:wasm //:sites //datacube:app //datacube:app_package //warehouse:sqlapi_wasm //wasm:conformance_module \
    > "$OUT/console.txt" 2>&1 || true
else
  targets=$(jq -r '.whole_lanes[] | select(.key == "warehouse") | .targets | join(" ")' tools/ci/shards.json)
  # shellcheck disable=SC2086
  python3 -I zz_ab/tsrun.py bazel build "${F[@]}" --profile="$OUT/prof.json.gz" --skip_incompatible_explicit_targets \
    //native:compiler $targets > "$OUT/console.txt" 2>&1 || true
fi
grep -E 'Elapsed|processes|GAP' "$OUT/console.txt" | tail -4
