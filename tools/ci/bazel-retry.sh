#!/usr/bin/env bash
# BAZEL, RETRIED ONCE ON AN INFRASTRUCTURE FAILURE (the CI clean sheet, 2026-12-07, phase 2; PLAN.md section 1.3: three
# quarters of the red was noise, and people cleared it by hand).
#   tools/ci/bazel-retry.sh <bazel arguments...>
# Runs `bazel "$@"`, its output to the terminal and to $BAZEL_OUT (default $RUNNER_TEMP/bazel.out). It runs once more,
# and only once, when the first try failed for a reason that is not the code's:
#   exit 32 and 34 (the remote cache unreachable: REMOTE_ENVIRONMENTAL_ERROR, REMOTE_ERROR), 36 (a local environmental
#   issue), 37 (Bazel's internal error), 38 (a transient error publishing results), 39 (a remote cache blob lost); or a
#   download that failed (Bazel's own "Error downloading" / "Failed to fetch"). The codes are Bazel 9.2.0's own
#   (ExitCode, read from its server jar, 2026-12-09); 32 and 34 since that day, when one runner of the night could not
#   reach BuildBuddy ("Failed to query remote execution capabilities: ... Connection timed out", exit 34) and, not
#   retried, its build job's failure skipped every late Linux shard of the night.
# A test's own failure (exit 3) or a build error (exit 1) is never retried here: a flaky test has its own second try
# (--flaky_test_attempts=2, .bazelrc), reported FLAKY. The retry is announced as a warning, so it is counted.
set -uo pipefail
out=${BAZEL_OUT:-${RUNNER_TEMP:-/tmp}/bazel.out}
bazel "$@" 2>&1 | tee "$out"
code=${PIPESTATUS[0]}
case "$code" in
  32|34|36|37|38|39) why="bazel exited $code" ;;
  0|3) exit "$code" ;;
  *)
    if grep -qE 'Error downloading|Failed to fetch|error: download failed|java\.io\.IOException: Error downloading' "$out"; then
      why="a download failed (bazel exited $code)"
    else
      exit "$code"
    fi
    ;;
esac
echo "::warning ::infrastructure retry: $why; running the same command once more"
bazel "$@" 2>&1 | tee "$out"
exit "${PIPESTATUS[0]}"
