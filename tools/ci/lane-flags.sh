# shellcheck shell=bash
# THE BAZEL FLAGS OF A GATE LANE (.github/workflows/gates-run.yml), in one place: every step that runs Bazel for a
# lane sources this, so the steps build and test in one configuration and a later step reuses what an earlier one
# built (2026-10-08: the warehouse lane's builds became a step of their own, and their flags were the lane step's,
# copied). It reads the step's env -- LOW_MEMORY, NO_C, NIGHTLY, TEST_JOBS -- and defines three arrays for the
# step that sources it:
#   flags   every command's: the CI config and the repository cache;
#   qflags  the queries': taken before ci-small, a build-only config, which `query` refuses by name (the cold run of
#           L1e, macOS's product job, 2026-10-07);
#   tflags  the builds' and tests'. The same on every platform: where a test runs is its own constraint
#           (target_compatible_with), which Bazel reads (CI where Bazel judges, PR 3, 2026-12-10: the browser harnesses
#           on Linux x86-64 alone; until then a tag this file filtered on macOS and Windows).
# shellcheck disable=SC2034  # the arrays are the sourcing step's, not this file's
flags=(--config=ci --repository_cache="$HOME/.cache/bazel-repo")
# A BUILD'S EXIT, KEPT (CI where Bazel judges, 2026-12-10, its PR 2; the user: "Isn't the build the thing most likely to
# hit infra issue?"): a `bazel build` writes no event log, so `bazel build ... || bazel_exit $?` writes the code of the
# Bazel command that failed to $RUNNER_TEMP/bazel-exit/exit, which gates-run.yml uploads as the job's `exit=` artifact
# and tools/ci/rerun.py reads (one of Bazel's infrastructure exits: the job is rerun), and returns it, so the step ends
# with Bazel's own code (the late shards' analysis too, a `bazel build --nobuild` since the plan's PR 3). It changes no
# exit and decides nothing.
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
# cloud's #TS tests: Snowflake compiles, the runner idles). --jobs with it (the cloud jobs within eight minutes,
# 2026-12-11): Bazel runs no more local tests at once than --jobs, the runner's four cores by default ("WARNING: High
# value for --local_test_jobs: 12. This exceeds the value for --jobs: 4", in every cloud job's log until then), so the
# twelve were four and the #TS job ran its eleven tests four at a time. Only the cloud's jobs set it; a local build
# action there still reserves its share of the runner's CPU and memory (--local_resources), and almost every action
# they need is a cache hit. A test is held by --local_test_jobs and by Bazel's memory budget: 9.3.3 counts each test's
# resources:memory tag (its memory_mb) against --local_resources=memory=HOST_RAM*.6 (.bazelrc), about 9.6 GB on a
# 16 GB runner, with --local_test_jobs set too (the audit of #232, round 2)
if [ "${TEST_JOBS:-0}" -gt 0 ]; then tflags+=(--local_test_jobs="$TEST_JOBS" --jobs="$TEST_JOBS"); fi
