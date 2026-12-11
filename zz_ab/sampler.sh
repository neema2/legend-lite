#!/bin/bash
# THROWAWAY (the Bazel upload A/B, round 2): every 10 minutes for up to 5h45m, a fresh 40 MB output uploaded by 9.2.0
# and by 9.3.3, one after the other on this runner (each its own output base), with the gap and a gRPC log each.
set -uo pipefail
OUT="$RUNNER_TEMP/ab"; mkdir -p "$OUT"
F=(--config=ci --repository_cache="$HOME/.cache/bazel-repo" --lockfile_mode=update)
salt=$(printf '%s' "${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}-sampler" | cksum | cut -d' ' -f1)
deadline=$(( $(date +%s) + 345 * 60 ))
i=0
while [ "$(date +%s)" -lt "$deadline" ]; do
  i=$((i + 1)); t0=$(date +%s)
  if [ $((i % 2)) = 1 ]; then order="9.2.0 9.3.3"; else order="9.3.3 9.2.0"; fi
  for v in $order; do
    echo "s$i-$v-$salt" > zz_ab/seed.txt
    USE_BAZEL_VERSION=$v python3 -I zz_ab/tsrun.py bazel --output_base="$HOME/ob-$v" build "${F[@]}" \
      --experimental_remote_grpc_log="$OUT/grpc-$i-$v.log" //zz_ab:rnd40 > "$OUT/console-$i-$v.txt" 2>&1
    gap=$(sed -n 's/^GAP completed->exit: \([0-9.]*\) s.*/\1/p' "$OUT/console-$i-$v.txt")
    printf '%s\t%s\t%s\tgap=%s\n' "$i" "$(date -u +%H:%M:%S)" "$v" "${gap:-?}" | tee -a "$OUT/summary.tsv"
  done
  sleep $(( 600 - ($(date +%s) - t0) > 0 ? 600 - ($(date +%s) - t0) : 0 ))
done
