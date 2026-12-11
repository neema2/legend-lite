#!/bin/bash
# THROWAWAY (round 2): an early shard's command as CI runs it, timed by phase, with a profile; VARIANT rrc* adds the
# remote repository contents cache (a startup option); TESTS=1 runs its tests too, after a change to core.
set -euo pipefail
OUT="$RUNNER_TEMP/ab"; mkdir -p "$OUT"
if [ "${VARIANT#rrc}" != "$VARIANT" ]; then printf 'startup --experimental_remote_repo_contents_cache\n' >> "$HOME/.bazelrc"; fi
targets=$(jq -r --arg k "$SHARD" '.shards[] | select(.key == $k) | .targets | join(" ")' tools/ci/shards.json)
noc=$(jq -r --arg k "$SHARD" '.shards[] | select(.key == $k) | .noc' tools/ci/shards.json)
F=(--config=ci --repository_cache="$HOME/.cache/bazel-repo")
if [ "$noc" = true ]; then F+=(--config=no-c); fi
echo "targets: $targets"
if [ "${TESTS:-0}" = 1 ]; then
  python3 - "$(printf '%s' "${GITHUB_RUN_ID}-${VARIANT}" | cksum | cut -d' ' -f1)" <<'PY'
import sys
p = 'core/src/main/java/com/legend/error/LegendCompileException.java'
s = open(p).read().rstrip()
s = s[:-1] + '\n    /** THROWAWAY: round 2. */\n    public static long abProbe() {\n        return %sL;\n    }\n}\n' % sys.argv[1]
open(p, 'w').write(s)
PY
fi
# shellcheck disable=SC2086
python3 -I zz_ab/tsrun.py bazel build "${F[@]}" --profile="$OUT/prof-analysis.json.gz" --remote_download_minimal \
  --skip_incompatible_explicit_targets --nobuild $targets > "$OUT/console-analysis.txt" 2>&1 || true
tail -4 "$OUT/console-analysis.txt"
if [ "${TESTS:-0}" = 1 ]; then
  # shellcheck disable=SC2086
  python3 -I zz_ab/tsrun.py bazel test "${F[@]}" --profile="$OUT/prof-test.json.gz" --remote_download_minimal --keep_going \
    --skip_incompatible_explicit_targets $targets > "$OUT/console-test.txt" 2>&1 || true
  tail -25 "$OUT/console-test.txt"
fi
