#!/bin/bash
# THROWAWAY (round 2): the product job's build as CI runs it (everything a cache hit), with and without the disk cache.
set -euo pipefail
OUT="$RUNNER_TEMP/ab"; mkdir -p "$OUT"
F=(--config=ci --repository_cache="$HOME/.cache/bazel-repo")
if [ "$DISK" = without ]; then F+=(--disk_cache=); fi
python3 -I zz_ab/tsrun.py bazel build "${F[@]}" --profile="$OUT/prof-product.json.gz" --skip_incompatible_explicit_targets \
  //:java //:web //:wasm //:sites //datacube:app //datacube:app_package //warehouse:sqlapi_wasm //wasm:conformance_module \
  > "$OUT/console-product.txt" 2>&1 || true
tail -6 "$OUT/console-product.txt"
