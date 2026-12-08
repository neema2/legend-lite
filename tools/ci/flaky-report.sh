#!/usr/bin/env bash
# THE FLAKY LEDGER (the CI clean sheet, 2026-12-07, phase 2; the user: "retry once"): a test that failed and then passed
# on its second try (--flaky_test_attempts=2) is reported FLAKY by Bazel. This names each in the job's summary and writes
# them to $RUNNER_TEMP/flaky.tsv (`date<TAB>job<TAB>target`), which the job uploads, so a flake is counted and fixed,
# never hidden by its retry.
#   tools/ci/flaky-report.sh <bazel output> <job name>
set -euo pipefail
out=$1
job=$2
ledger=${RUNNER_TEMP:-/tmp}/flaky.tsv
: > "$ledger"
# no FLAKY line is the usual case: grep's exit 1 then is not a failure (the third phase-1 trial, 2026-12-07: every green
# job went red on it, under pipefail)
{ grep -oE '^(//|@)[^ ]+ +FLAKY' "$out" || true; } | awk '{print $1}' | sort -u | while read -r t; do
  printf '%s\t%s\t%s\n' "$(date -u +%Y-%m-%d)" "$job" "$t" >> "$ledger"
  echo "::warning ::FLAKY (passed on its second try): $t"
done
if [ -s "$ledger" ] && [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  {
    echo "### Flaky tests (passed on their second try)"
    cut -f3 "$ledger" | sed 's/^/- /'
  } >> "$GITHUB_STEP_SUMMARY"
fi
