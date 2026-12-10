# Worker C, PCT channel B: items C3, C1 and C2

**Your branch:** `claude/heavy-c-pct`. **Your items, in this order** (the brief's section 4, "C. PCT channel B"; read them there in full):

- **C3, `//pct:pct_channel_b_mariadb`** (in `nightly_servers`). Off the known-red list since 2026-12-10 after three green nights; that may have been a mistake. On 2026-12-04 it failed in 6 of 6 runs, a different set each time: every failure the same elements in another order, and the expected side itself sometimes scrambled (commit `0998eb06e3`, `docs/records/edition-homework/one-edition-COMPREHENSIVE-LIST-2026-12-04.md`); the list's note: "channel B's batch orders rows by ROW_NUMBER() OVER () on MariaDB". Nothing in `pct/src` or the MariaDB dialect changed between 2026-12-04 and its first green night. **To find:** why it passes now, and whether the order is now defined (an `ORDER BY` that holds) or passing by luck. If luck, it is a latent flake: make the order defined (the equality rule: a list's order must be defined to be compared in order).
- **C1, `//pct:pct_channel_b_lite_postgres_standard`** (`pct/BUILD.bazel:688`): red on Linux arm64 only (night 48448374297, job 148818034556): `channel B postgres-lite Standard does not match its ledger (1): PASSES, ledgered as failing (remove it from the ledger): meta::pure::functions::math::tests::stdDev::testFloatStdDev`. The ledger is channel A's, `pct/src/test/java/org/finos/legend/lite/pct/Test_LegendLite_Postgres_StandardFunctions_PCT.java`. So it passes on arm and fails on x86. **To find:** why the answer differs by CPU (Postgres's float `stddev` itself, the embedded Postgres build per architecture, or how the answer is compared or printed), then options. **Needs the user's ruling** (a per-platform ledger entry, a comparison that does not depend on the platform's last digits, or something else); the tenets and the text rule bear on it (a Float's digits are upstream's runtime's format). Your container is x86: reproduce x86's answer locally (through `as_unprivileged.sh`), and get arm's from a `gate.yml` dispatch on your branch with `inputs[gates]=pct_postgres` and `inputs[platforms]=linux-arm` (the lane holds `//pct:pct_channel_b_lite_postgres`); a temporary debug line printing the raw values on your scratch branch is fine (never committed to the PR).
- **C2, `//pct:pct_channel_b_bigquery`** (a cloud database): only `pct_channel_b_bigquery_unclassified` fails (#178's run, job 148830615008), five errors: three `coalesce` cases (`coalesce_AllEmpty`, `coalesce2_AllEmpty`, `coalesce3_AllEmpty`: `Column 4 in UNION ALL has incompatible types: STRING, INT64`) and two Jaro-Winkler cases (`DialectCapability: JARO_WINKLER reached BigQuery: BigQuery has no Jaro-Winkler similarity`); also printed `[pct] bigquery: expected failures match by containing their text, NOT PINNED WHOLE YET`. First reading: the `coalesce` cases a dialect bug (an all-empty `coalesce` types one branch's NULL differently); Jaro-Winkler a capability BigQuery lacks, expected failures to ledger (the user's ruling). Also find where the other 14 of the list's "19 unledgered UNION ALL type errors" went. Credentials: `tools/cloud-lane-credentials.sh bigquery` with this environment's AWS key (`docs/CLOUD_SESSIONS.md`); or a `nightly.yml` trial with `inputs[platforms]=cloud`. The user said not to worry about cloud cost, but run what you need, not the world.

Report each item as soon as its cause is proven; do not wait to report all three together.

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
- **An independent audit per fix step** (a subagent given the diff and the rules, never your conclusion), its fixes in the next commit.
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
