# Worker A, the front end's corpus measures: items A1 and A3

**Your branch:** `claude/heavy-a-corpus`. **Your items** (the brief's section 4, "A. The corpus"; read them there in full):

- **A1, `//spec:update_reference_lane_test`**: the reference lane's diff test. Generated (`<`) against committed (`>`): `our bodies FAILED` 962 vs 960, `reference typed, we FAILED` 799 vs 797, `AGREE` 74609 vs 74637, `ABSENT` 85224 vs 85244; two lines only in the generated file (`...boolean::tests::is::testIsEnum__Boolean_1_`, `...::testIsPrimitive__Boolean_1_`); `extractEnumValue` ABSENT 2083 vs 2100, `letFunction` 20280 vs 20283. First reading: a regression (read the diff's direction from the test's own message before you say better or worse). Also find what it was red for on 2026-11-26, and everything that has moved since: the known-red list hid every change in between.
- **A3, `//spec:manifest_world_census`**: `manifest-world load walls grew: 28 > 27` (pin at `spec/src/test/java/com/legend/generators/ManifestWorldCensusTest.java:369`). Find which file is the 28th wall, the commit that made it one, and why.

**Start with** `git log --since=2026-11-20 -- core/src/main/java/com/legend/compiler core/src/main/java/com/legend/parser`, and the logs of the runs the brief's section 6 names (job 148830621374 holds both). A1 and A3 may share a cause, and one bisect may serve both: if their breaking commits are the same, one report may cover both. Item A2 (the warehouse verdict) is another worker's (`claude/heavy-a2-warehouse`); if what you find touches the corpus's DuckDB rosters or the warehouse leg, tell the orchestrator.

The fix restores the agreements and the wall count where the cause is a regression; a baseline moves only for a change that is right, with its cause and the user's agreement where answers move (the brief's section 5).

## Who you are

You are a worker of the heavy-failures program, started by the orchestrator session `session_0195rQEnXwDHNqJoHBJgXKmP` ("Heavy failures orchestration"). The user approved five workers on 2026-12-10 and wants every failure fixed within the next few hours: speed matters, but the root cause still comes first. The user, 2026-12-10: "don't worry about cloud or token cost for now".

## Read first

1. `AGENTS.md`, and the rulings it links for your area (at least `docs/decisions/dev-loop-and-landing-2026-12-09.md`).
2. The brief, whole: `git fetch origin claude/heavy-failures-brief && git show origin/claude/heavy-failures-brief:docs/records/heavy-failures-2026-12-10/ORCHESTRATE.md`. Sections 1, 2, 3 (the report format), 6 and 7 bind you; your items are in section 4. Every reading in it is a hypothesis, never a conclusion.
3. `docs/CLOUD_SESSIONS.md`. Set up Bazel at once: `tools/cloud-distdir.sh <your targets>`, then `tools/cloud-maven-distdir.sh <your targets>`. There is no remote-cache key in a session, so the first build is cold: start it in the background as soon as you can and read while it builds.

## How you work

- **Root cause first, proven.** Reproduce with the narrowest runner (the target alone, `--test_filter`, `bazel run //spec:corpus_one -- <duckdb|h2> <test fqn>`). Find the breaking commit where one exists (`git bisect run` with the narrow command; old CI runs' logs can narrow the range before you build anything). Explain the mechanism.
- **Report each item to the orchestrator as soon as its cause is proven**, with `send_message` to `session_0195rQEnXwDHNqJoHBJgXKmP`, in the brief's format: 1. root cause in one paragraph; 2. evidence (the commands run, their output, the breaking commit); 3. the proposed fix; 4. what moves (tests whose answers change, baselines, register rows); 5. what needs the user's ruling. Then go on to your next item.
- **Do not start an item's fix until the orchestrator sends you "go" for it** (each report goes to the user first). If you run out of items to investigate while waiting, say so in a message and wait.
- **Never move a baseline** (a golden, a roster, a ledger, a census pin, the reference lane's file) without its cause; a re-record carries a dated note naming the cause and the commit.
- **Do not edit** `tools/ci/**`, `.github/workflows/**`, `.bazelrc`, `tools/ci/nightly_known_red.txt`, or the lane suites in `gates/BUILD.bazel`, and add no tags to tests. A CI problem found in passing goes in your report; do not fix it. When a fix lands, say in the PR and the report which known-red entries can come off: you never take them off.
- **One Bazel server in your container.** Subagents may read and research, never run a second Bazel. Long runs in the background. A heavy test `Killed`: rerun it alone with `--jobs=3 --local_test_jobs=2`. Postgres-backed tests: through a copy of `tools/postgres/as_unprivileged.sh` placed outside the workspace, given to `--run_under` (`docs/CLOUD_SESSIONS.md`).
- **Judge by Bazel's own exit code**, running the target directly; never by a night's green.
- **Your branch** is named below; push only there. Open a DRAFT pull request (`gh api` REST, mirror `.github/pull_request_template.md`) at the first commit worth checking: committing your first root-cause report as `docs/records/heavy-failures-2026-12-10/<item>-root-cause.md` is a fine first commit. Keep the PR description current with your reports. Ready-for-review, merging and anything on `main` are the user's word only. Never push to the PR while its CI runs, unless the push fixes that run's failure.
- **An independent audit per fix step** (a subagent given the diff and the rules, never your conclusion; high effort), its fixes in the next commit. **Before "fix ready": one at xhigh effort on the PR's whole final diff** (`git diff origin/main...HEAD`; AGENTS.md's dev loop: "high effort; xhigh before a landing"), its verdict in the PR's "Independent review" section and in the "fix ready" message; re-run after any code fix. No PR merges without it (corrected 2026-12-10 08:40: this line first left out the effort and the landing audit).
- **Every test whose answer moves, and every new difference from legend-engine**, goes in your report with its register row.

## Throwaway CI (the user, 2026-12-10)

"You should be able to run throw away CI specifically for platform or job that you want to run only - from a branch we have like 500 slots so feel free to iterate quickly on just the jobs you need to run". Dispatch from your own branch (the session's token may dispatch; checked):

```
gh api -X POST repos/neems2/legend-lite/actions/workflows/gate.yml/dispatches -f ref=<your branch> \
  -f 'inputs[gates]=<lanes>' -f 'inputs[platforms]=<platform>'
```

- `gate.yml`: `gates` is a comma-separated list of lanes of `gates/BUILD.bazel` (product, core, checks, corpus_duckdb, corpus_h2, pct_duckdb, pct_h2, pct_postgres, pct_channel_b, edge_net, parser_equivalence, stress, warehouse, datacube, ui, sdlc); `platforms` is linux, linux-arm, macos, windows or all.
- **What a dispatch costs (checked 2026-12-10, after the user's "I hope don't have to run whole platform for one job"):** a `gate.yml` dispatch runs ONE job per lane you name, on the platform you name, from the cache: cheap. But only the 16 per-push lanes can be named. The heavy groups (`nightly_corpora`, `nightly_reports`, `nightly_pct`, `nightly_servers`) and the cloud suites cannot: the only dispatch that reaches them is a `nightly.yml` trial, which runs a WHOLE platform afresh (or all four cloud suites, Snowflake's hour-long shards included). **Do not start a `nightly.yml` trial to see one target.** Run a heavy or cloud target in your own container (the narrow runner, with `--jobs=3 --local_test_jobs=2` for a heavy one; BigQuery with `tools/cloud-lane-credentials.sh bigquery`). Use CI only where your container cannot answer: another CPU (arm: `gate.yml` with `inputs[gates]=pct_postgres`, `inputs[platforms]=linux-arm`) or a CI runner's own timing; for those, ask the orchestrator first.
- Find your run: `gh api 'repos/neems2/legend-lite/actions/runs?branch=<your branch>&per_page=10'`. Read a job's log with `gh api repos/neems2/legend-lite/actions/jobs/<id>/logs` (strip the timestamp column); a test's output starts at `==================== Test output for //<target>:`.
- PR labels stay one-shot (the dev-loop ruling): iterate with dispatches, not labels.

## Talking to the orchestrator

Messages from the orchestrator arrive as turns from `session_0195rQEnXwDHNqJoHBJgXKmP`. Send it: each report; a short note when you are blocked or waiting; the draft PR's number when you open it; and "fix ready" with the PR's state when a fix is pushed and its CI is green.
