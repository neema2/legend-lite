# Bazel's own event logs, for `tools/ci/bep.py`'s tests

Each file is a real `--build_event_json_file` written by Bazel 9.2.0 on 2026-12-10, running a throwaway package
(`//tmp_bep_probe`, deleted after) of `native_test`s: one passes, one fails, one fails then passes (flaky), one sleeps
past its timeout, one depends on a genrule that exits 1 (does not build), one names a label in a package that does not
exist (fails analysis), one reads a freshly built genrule (so its run must ask the remote cache), and one is incompatible
with every platform (`target_compatible_with = ["@platforms//:incompatible"]`).

Every run used CI's event-log flags: `--build_event_json_file=<file> --nobuild_event_json_file_path_conversion`, with
`--keep_going --nocache_test_results`.

| File | Run | Bazel's exit |
|---|---|---|
| `all_pass.json` | the passing test | 0 |
| `pass_fail_flaky.json` | passing, failing and flaky tests, `--flaky_test_attempts=2` | 3 |
| `timeout.json` | a passing test and one past `--test_timeout=3` | 3 |
| `build_and_analysis.json` | passing, failing, not-building and analysis-failing tests | 1 |
| `dead_cache.json` | the cache-reading test, `--remote_cache=grpc://127.0.0.1:1 --remote_download_minimal` (nothing listens there) | 34 |
| `dead_cache_fallback.json` | the same, plus `--remote_local_fallback --incompatible_remote_local_fallback_for_remote_cache` | 0 |
| `skipped.json` | the passing and the incompatible test, named one by one with `--skip_incompatible_explicit_targets`, as CI names a shard's (recorded later that day, for the audit of PR #188) | 0 |
| `no_tests.json` | an empty quarantine: a throwaway `test_suite` with `tests = []` in `gates/BUILD.bazel` (`//gates:empty_probe`, removed after), which holds no test, since that package has no test rule (recorded later that day) | 4 |

**Trimmed, nothing invented.** Only the events `bep.py` reads are kept, each as Bazel wrote it but without its
`children` list (but the `pattern` event, which keeps the targets it expanded to): `pattern`, `targetConfigured`, `configuredLabel`, `targetCompleted`, `testResult`, `testSummary`,
`buildFinished`, and any event carrying `aborted`. The event that carried Bazel's `lastMessage` keeps only its id and
that flag. Everything else (command lines, options, the workspace's status, progress text, metrics) is dropped.

**What the probes showed, which the design relies on:**
- A dead cache with no fallback ends the build with exit 34, and the test's summary and result are aborted with no
  status: no result, not a failure.
- Without `--nobuild_event_json_file_path_conversion`, Bazel uploads the files the log points at to the remote cache. A
  dead cache then fails the whole command with exit 38 (even with every test passing), or, with
  `--build_event_json_file_upload_mode=fully_async`, loses the log's last events.
- A successful build's exit code has no `code` field (protobuf's JSON leaves out zero).
- A test that does not build has its `testResult` announced and then aborted: an event with an id and no payload.
- `buildFinished` carried no `failureDetail` in any of these runs.
- A test skipped as incompatible has no summary: its `targetCompleted` is aborted with the reason `SKIPPED`, and Bazel
  exits 0. It is not a test that did not build.
