# shellcheck shell=bash
# THE BAZEL FLAGS OF A GATE LANE (.github/workflows/gates-run.yml), in one place: every step that runs Bazel for a
# lane sources this, so the steps build and test in one configuration and a later step reuses what an earlier one
# built (2026-10-08: the warehouse lane's builds became a step of their own, and their flags were the lane step's,
# copied). It reads the step's env -- LOW_MEMORY, PLATFORM, LINUX_ONLY_TESTS, NO_C, NIGHTLY, TEST_JOBS -- and defines three arrays for the
# step that sources it:
#   flags   every command's: the CI config and the repository cache;
#   qflags  the queries': taken before ci-small, a build-only config, which `query` refuses by name (the cold run of
#           L1e, macOS's product job, 2026-10-07);
#   tflags  the builds' and tests': the browser harnesses run on Linux only (their tag, gates/BUILD.bazel) -- the same
#           on every platform, and live-vs-snap already checks x86_64 against the arm64 desks; a desk still runs
#           them anywhere. The filter applies to the test command alone, with --build_tests_only, so a skipped
#           test's closure (the native image) is not built either; a dispatch with linux-only-tests=everywhere
#           lifts it.
# shellcheck disable=SC2034  # the arrays are the sourcing step's, not this file's
flags=(--config=ci --repository_cache="$HOME/.cache/bazel-repo")
# A BUILD'S EXIT, KEPT (CI where Bazel judges, 2026-12-10, its PR 2; the user: "Isn't the build the thing most likely to
# hit infra issue?"): a `bazel build` writes no event log, so `bazel build ... || bazel_exit $?` writes the code of the
# Bazel command that failed to $RUNNER_TEMP/bazel-exit/exit, which gates-run.yml uploads as the job's `exit=` artifact
# and tools/ci/rerun.py reads (one of Bazel's infrastructure exits: the job is rerun), and returns it, so the step ends
# with Bazel's own code; a step that reads the code first (the late shards' analysis) ends with `bazel_exit "$code"`.
# It changes no exit and decides nothing.
bazel_exit() {
  # a file that cannot be written never changes the exit
  { mkdir -p "$RUNNER_TEMP/bazel-exit" && echo "$1" > "$RUNNER_TEMP/bazel-exit/exit"; } || true
  return "$1"
}
# NO_C (the CI clean sheet, 2026-12-07, step 3): a lane that builds no C turns the hermetic C toolchain off
# (--config=no-c, tools/cc/BUILD.bazel), so it never fetches LLVM and its sysroot: 217 s of a cold Linux analysis
# to 13 s. Queries too, so a query and a build see one configuration.
if [ "${NO_C:-false}" = "true" ]; then flags+=(--config=no-c); fi
# NIGHTLY: every test run afresh and its result uploaded (--config=nightly: no cached result read; the PRs' and main's
# runs reuse what it writes)
if [ "${NIGHTLY:-false}" = "true" ]; then flags+=(--config=nightly); fi
qflags=("${flags[@]}")
if [ "$LOW_MEMORY" = "true" ]; then flags+=(--config=ci-small); fi
tflags=("${flags[@]}")
# TEST_JOBS (the nightly redesign, 2026-12-08): tests at once, where they wait on a database rather than the runner (the
# cloud's #TS tests: Snowflake compiles, the runner idles)
if [ "${TEST_JOBS:-0}" -gt 0 ]; then tflags+=(--local_test_jobs="$TEST_JOBS"); fi
if [ "$LINUX_ONLY_TESTS" != everywhere ]; then
  case "$PLATFORM" in linux*) ;; *) tflags+=(--test_tag_filters=-ci-linux-only --build_tests_only) ;; esac
fi
