#!/bin/bash
# THROWAWAY (the Bazel upload A/B, 2026-12-11): one case on one Bazel version (USE_BAZEL_VERSION), every command
# with a gRPC log and a profile, and the gap from "Build completed successfully" to Bazel's exit. Never merged.
set -euo pipefail
OUT="$RUNNER_TEMP/ab"; mkdir -p "$OUT"
export USE_BAZEL_VERSION="$VERSION"
# 9.2.0 cannot read main's lock file under error mode ("Cannot fetch a file without a checksum in ENFORCE mode"): both
# versions run with update, so they differ in nothing else
F=(--config=ci --repository_cache="$HOME/.cache/bazel-repo" --lockfile_mode=update)
salt=$(printf '%s' "${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}-${VERSION}-${CASE}" | cksum | cut -d' ' -f1)
n=0
run() {  # run <tag> <bazel args...>
  local tag=$1; shift
  n=$((n + 1))
  local t0; t0=$(date -u +%H:%M:%S)
  set +e
  python3 -I zz_ab/tsrun.py bazel build "${F[@]}" --experimental_remote_grpc_log="$OUT/grpc-$n-$tag.log" \
    --profile="$OUT/prof-$n-$tag.json.gz" "$@" > "$OUT/console-$n-$tag.txt" 2>&1
  local code=$?
  set -e
  local gap el pr
  gap=$(sed -n 's/^GAP completed->exit: \([0-9.]*\) s.*/\1/p' "$OUT/console-$n-$tag.txt")
  el=$(sed -n 's/.*Elapsed time: \([0-9.]*\)s.*/\1/p' "$OUT/console-$n-$tag.txt" | tail -1)
  pr=$(sed -n 's/.*INFO: \([0-9]* processes.*\)/\1/p' "$OUT/console-$n-$tag.txt" | tail -1)
  printf '%s\t%s\t%s\t%s\t%s\tgap=%s\telapsed=%s\texit=%s\t%s\n' "$CASE" "$VERSION" "$n" "$tag" "$t0" "${gap:-?}" "${el:-?}" "$code" "$pr" \
    | tee -a "$OUT/summary.tsv"
  tail -5 "$OUT/console-$n-$tag.txt"
  return 0
}
probe() {  # a change to core no earlier run made: every action downstream of core runs again
  python3 - "$1" <<'PY'
import sys
p = 'core/src/main/java/com/legend/error/LegendCompileException.java'
s = open(p).read().rstrip()
assert s.endswith('}')
s = s[:-1] + '\n    /** THROWAWAY: the Bazel upload A/B. */\n    public static long abProbe() {\n        return %sL;\n    }\n}\n' % sys.argv[1]
open(p, 'w').write(s)
PY
  tail -6 core/src/main/java/com/legend/error/LegendCompileException.java
}
case "$CASE" in
  engine)
    probe "$salt"
    # as the build stage's image_engine job builds it (gates-run.yml, mode builds)
    run engine --remote_download_minimal --skip_incompatible_explicit_targets //native:engine
    ;;
  warehouse)
    probe "$salt"
    # as the warehouse lane's images step built them (gates-run.yml), with the warehouse job's targets (tools/ci/shards.json)
    targets=$(jq -r '.whole_lanes[] | select(.key == "warehouse") | .targets | join(" ")' tools/ci/shards.json)
    # shellcheck disable=SC2086
    run warehouse --skip_incompatible_explicit_targets //native:compiler $targets
    ;;
  blob)
    echo "warm-$salt" > zz_ab/seed.txt
    run warm //zz_ab:rnd //zz_ab:txt
    for i in 1 2 3; do
      for v in base nocomp nobes nodisk txt; do
        echo "$v-$i-$salt" > zz_ab/seed.txt
        case "$v" in
          base) run "$v" //zz_ab:rnd ;;
          nocomp) run "$v" --noremote_cache_compression //zz_ab:rnd ;;
          nobes) run "$v" --bes_backend= //zz_ab:rnd ;;
          nodisk) run "$v" --disk_cache= //zz_ab:rnd ;;
          txt) run "$v" //zz_ab:txt ;;
        esac
      done
    done
    ;;
esac
cp "$(bazel info "${F[@]}" output_base 2>/dev/null)"/java.log* "$OUT/" 2>/dev/null || true
{ echo '```'; cat "$OUT/summary.tsv"; echo '```'; } >> "$GITHUB_STEP_SUMMARY"
