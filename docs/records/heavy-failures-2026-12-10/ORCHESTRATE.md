# The heavy failures: the orchestrator's brief (2026-12-10)

**For:** a new session that orchestrates root-causing and fixing every test the nightly runs red. **Not for:** CI's
judging, which another session is rebuilding at the same time (section 7 says where the line is).

The user, 2026-12-10: "Do a detailed write up for another session to orchestrate all the heavy failures, so we can
exclusively focus on CI here without getting distracted", after "I think each one definitely needs a deeper dive to
make sure we have the real root cause instead of guessing".

**To start the session**, the user's prompt can be: *"Orchestrate the heavy failures: read
`docs/records/heavy-failures-2026-12-10/ORCHESTRATE.md` on the branch `claude/heavy-failures-brief` and follow it.
Start by reading what it says to read, then bring me your plan before starting any worker."*

**Since 2026-12-10, afternoon (PR #188, "Bazel judges", merged as 699b3993e2):** the known-red list
`tools/ci/nightly_known_red.txt` is gone. The known reds are two test suites in `gates/BUILD.bazel`,
`//gates:known_red` and `//gates:cloud_bigquery_known_red`, run only by the nightly, report-only. Every other job is
judged by Bazel's exit code alone. **A fix moves its test out of the suite and back to its group** (the
`nightly_*` or `cloud_*` group its dated note names), in the same PR; a PR never adds one. The night's report names a
known red that passed on every attempt as ready to come off. Where this brief says `nightly_known_red.txt`, read the
suites. The plan: `docs/records/ci-bazel-judges-2026-12-10/PLAN.md` on `main`.

## 0. Read first

1. `AGENTS.md` (the briefing), then the rulings it links for the areas you touch:
   `docs/decisions/dev-loop-and-landing-2026-12-09.md` (how a session works), the equality rule, the print rule and
   the text rule (several of these failures are about answers), and common mistake 12 (H2 has arrays).
2. `docs/CLOUD_SESSIONS.md`: Bazel in a cloud session.
3. `docs/records/ci-clean-sheet-2026-12-07/NIGHTLY-SIMPLE.md`: how the nightly runs and what it reports.
4. `tools/ci/nightly_known_red.txt` on `main`: the list these failures are on, with each entry's dated note.
5. This file, whole, before starting anything.

## 1. The goal, and what done means

For each failure in section 4:
1. **The root cause, proven.** Reproduce it with the narrowest runner. Find the commit that broke it where one exists
   (`git bisect run` with the narrow command), and explain the mechanism. A reading in this file is a **hypothesis**,
   never a conclusion: two of the first readings were already wrong (section 6).
2. **A written report to the user before any fix** (the format is in section 3).
3. **The fix**, in a draft PR, merged on the user's word.

An item is done when its test passes on `main` and on the next night, judged as section 2 says. It is also done when
the user rules that it stays as it is, with its cause written down.

The program is done when every item is done.

## 2. The ground rules (beyond AGENTS.md)

- **Root cause first.** No fix starts before its cause is written up and brought to the user.
- **Never make a test pass by moving its baseline** (a golden, a roster, a ledger, a census pin, the reference lane's
  file) without its cause. A re-record carries a dated note naming the cause and the commit (the guard-files rule).
  A baseline re-recorded "because the numbers moved" is how regressions got hidden here.
- **Judge by Bazel's own exit code, running the test directly** (`bazel test <target>`), never by the nightly's green.
  The nightly's verdict has known holes, being fixed by the CI session:
  - a known red in a job hides that job's other failures, including a test that fails analysis (Bazel does not list it
    at all);
  - the retry wrapper can overwrite a failure with a later pass.

  Until the CI session lands its fix, a green night is not evidence.
- **Do not edit:** `tools/ci/**`, `.github/workflows/**`, `.bazelrc`, `tools/ci/nightly_known_red.txt`, or the lane
  suites in `gates/BUILD.bazel`. Do not add tags to tests. Section 7 says why and what to do instead.
- **One Bazel build per container.** This project's builds hit the container's memory limit when two run at once
  (the dev loop: one Bazel server a container). Work in parallel only through separate cloud sessions, never
  through agents sharing one container.
- **The dev loop:**
  - the narrowest runner first;
  - never push to a PR while its CI runs;
  - labels are one-shot: `run-heavy` once on the final commit, and `run-cloud` only for the BigQuery item, which bills
    the user;
  - an independent audit per step;
  - every test whose answer moves, and every new difference from legend-engine, brought to the user with its register
    row.
- **The user's word only:** merges, ready-for-review, anything on `main`, and every ruling (section 5 lists the ones
  already known to be coming).

## 3. How to organize

**You, the orchestrator:**
- Bring the user a plan first: the four workers below, or doing the items yourself one at a time. Four sessions cost
  four times the tokens but finish in hours, not days; the user chooses.
- Then write each worker's brief from its section of this file, start the workers as separate cloud sessions
  (`create_session`, this repository, branch from `main`), and watch them (`get_session`, `list_events`).
- Review each root-cause report before it goes to the user: check the evidence supports the claim, and send it back if
  it does not.
- Keep the tracking table in `STATUS.md` beside this file, on your branch.
- Bring the user each report, each ruling needed, and each PR ready to merge, one at a time.

**Four workers, grouped by likely shared cause:**

| Worker | Items | Why together |
|---|---|---|
| A, the corpus | A1 reference lane, A2 warehouse roster, A3 manifest census | the front end's corpus measures; one history to read, possibly one bisect |
| B, DataCube | B1, B2 | one error on both, from one harness |
| C, PCT channel B | C1 arm stdDev, C2 BigQuery, C3 MariaDB | one harness (channel B and its ledgers), three databases |
| D, timing and memory | D1 Postgres replay, D2 small-heap benchmark | both about a runner's limits, not a wrong answer |

**Each worker:**
- Works on a branch `claude/heavy-<letter>-<slug>` with a draft PR.
- Reports to you (`send_message` to your session) and in its PR description.
- **The report format:**
  1. **Root cause** in one paragraph.
  2. **Evidence:** the commands run, their output, the breaking commit.
  3. **The proposed fix.**
  4. **What moves:** tests whose answers change, baselines, register rows.
  5. **What needs the user's ruling.**

## 4. The failures

Where each failure's evidence is, and how to read it, is in section 6. "Known red since" is the date of its entry in
`tools/ci/nightly_known_red.txt`.

### A. The corpus

**A1. `//spec:update_reference_lane_test`**
- **What it is:** a diff test (`spec/BUILD.bazel:445`, `update_reference_lane`). It compares the freshly generated
  report `spec/reference-lane/core_relational.txt` (the `<` side of its diff) with the committed
  `spec/src/test/resources/reference-lane/core_relational.txt` (the `>` side). `bazel run //spec:update_reference_lane`
  re-records it.
- **Known red since:** 2026-12-07 ("red at the last heavy attribution (2026-11-26), no later fix found").
- **What fails now** (#178's labelled run, job 148830621374):
  - `our bodies FAILED`: 962 generated, 960 committed.
  - `reference typed, we FAILED`: 799 against 797.
  - `AGREE`: 74609 against 74637.
  - `ABSENT`: 85224 against 85244.
  - Two lines present only in the generated file: `meta::pure::functions::boolean::tests::is::testIsEnum__Boolean_1_`
    and `...::testIsPrimitive__Boolean_1_`.
  - `extractEnumValue` ABSENT 2083 against 2100; `letFunction` 20280 against 20283.
- **First reading (verify):** **a regression.** Two more failures and 28 fewer agreements than the committed file. An
  earlier reading had this backwards and called it an improvement; it is not.
- **Also find:** what it was red for on 2026-11-26, and everything that has moved since. The known-red list hid every
  change in between.

**A2. `//spec:corpus_warehouse_verdict`**
- **What it is:** the warehouse leg of the relational corpus (`spec/BUILD.bazel`, about line 220): DuckDB as the
  warehouse's native server serves it, spoken to over JDBC. It commits no roster of its own: its passes check against
  DuckDB's committed rosters (`spec/src/test/resources/rcorpus/duckdb-fail-roster.txt` and
  `duckdb-accepted-roster.txt`).
- **Known red since:** 2026-12-07 (same entry as A1).
- **What fails now** (job 148831336529):
  - `[duckdb] fail roster != committed roster (full run): LOST 41 (fail now, not in the roster), GAINED 0`.
  - The 41 are in `warehouse-lost-41.txt` beside this file. By family:
    - aggregationAware `testRewriteAsNOP::nonAggregationAware`: 8
    - graphFetch `XStore::ordered`: 8
    - `testRewriteAsNOP::nonGroupBy`: 5
    - `testRewrite::objectGroupBy`: 4
    - `graphFetch::tests::resultSourcing`: 4
    - `XStoreUnion::inMemoryAndRelational`: 4
    - `XStore::milestoning`: 2
    - `XStore::inMemoryAndRelational`: 2
    - `query::simple`: 1
    - `loadCsv`: 1
- **First reading (verify):** probably **warehouse-only.** The PR lane `//spec:corpus_duckdb` checks the same rosters
  and passes on every PR. So these 41 likely fail only through the warehouse server, which points at a difference in
  the warehouse leg, not at the front end.
- **Check:** what the 41 have in common at the JDBC boundary, and when each started failing on this leg.

**A3. `//spec:manifest_world_census`**
- **What it is:** a census of loading legend-engine's whole manifest world (`spec/BUILD.bazel:745`). Its pin:
  `spec/src/test/java/com/legend/generators/ManifestWorldCensusTest.java:369`, at most 27 load walls.
- **Known red since:** 2026-12-07 (same entry as A1).
- **What fails now:**
  - `manifest-world load walls grew: 28 > 27`.
  - Its line: `core_relational: modules=27 files=1772 loadWalls=28 ok=16347 failed=928 walled=34
    byReason={kernel=36, normalize=50, other=584, overload=108, unknown-function=3, unknown-property=15,
    unknown-type=132}`.
- **To find:** which file is the 28th wall, the commit that made it one, and why.

**For A:** these may share a cause with each other, and with the front end's recent work. Read
`git log --since=2026-11-20 -- core/src/main/java/com/legend/compiler core/src/main/java/com/legend/parser` before
bisecting.

### B. DataCube

**B1. `//datacube:timeseries_sql_measure`** (a `js_test`, `datacube/BUILD.bazel:1098`) and
**B2. `//datacube:ts_examples_measure`** (`datacube/BUILD.bazel:1119`)
- **What they are:** both are measurements, not tests, by their own comments: the SQL a timeseries tile plans to and
  DuckDB's time to run it, and real #TS examples over the markets project, run on DuckDB-WASM.
- **Known red since:** 2026-12-08 ("the heavy measures ... red at the heavy attribution of 2026-11-26 or since").
- **What fails now** (jobs 148831336496 and 148831336529): every case of both (12 in the first) fails with
  `Error: DuckDB's connection was sent a statement outside a run: a statement is sent by a run (inRun, G4)`.
- **First reading (verify):** goal G4's run-time proof (`RunScope`: exec runs only the plan's statements) refuses a
  statement this harness sends directly, outside a planned run: a setup, a load, or a timing statement.
- **To find:** which statement, from which file, and the commit that put the guard on this path.
- **The fix is almost certainly the harness going through a run.** **Never weaken the guard:** G4 is a goal of record.

### C. PCT channel B

**C1. `//pct:pct_channel_b_lite_postgres_standard`** (a `java_test`, `pct/BUILD.bazel:688`)
- **Where it fails:** Linux arm64 only, on all three nights (arm's `shard-03`; night 48448374297's job 148818034556).
- **Known red since:** 2026-12-08 ("channel B's lite door on Postgres, red on Linux ARM in its first run there").
- **What fails now:**
  - `channel B postgres-lite Standard does not match its ledger (1): PASSES, ledgered as failing (remove it from the
    ledger): meta::pure::functions::math::tests::stdDev::testFloatStdDev`.
  - The ledger is channel A's:
    `pct/src/test/java/org/finos/legend/lite/pct/Test_LegendLite_Postgres_StandardFunctions_PCT.java`.
  - So the test passes on arm and fails on x86.
- **To find:** why the answer differs by CPU. Is it Postgres's float `stddev` itself, the embedded Postgres build per
  architecture, or how the answer is compared or printed? Then propose options.
- **Needs the user's ruling:** a per-platform ledger entry, a comparison that does not depend on the platform's last
  digits, or something else. The tenets and the text rule bear on it: a Float's digits are upstream's runtime's format.

**C2. `//pct:pct_channel_b_bigquery`** (a `test_suite`, `pct/BUILD.bazel:714`; a cloud database)
- **Known red since:** 2026-12-07 ("BigQuery's 19 unledgered UNION ALL type errors").
- **What fails now** (#178's labelled run, job 148830615008): only `pct_channel_b_bigquery_unclassified`, with five
  errors.
  - Three `coalesce` cases (`coalesce_AllEmpty`, `coalesce2_AllEmpty`, `coalesce3_AllEmpty`): `Column 4 in UNION ALL has
    incompatible types: STRING, INT64`.
  - Two Jaro-Winkler cases: `DialectCapability: JARO_WINKLER reached BigQuery: BigQuery has no Jaro-Winkler similarity`.
  - Also printed: `[pct] bigquery: expected failures match by containing their text, NOT PINNED WHOLE YET`.
- **First reading (verify):**
  - The `coalesce` cases look like a dialect bug: an all-empty `coalesce` types one branch's NULL differently.
  - The Jaro-Winkler cases are a capability BigQuery lacks: expected failures to ledger.
  - Find where the other 14 of the 19 went.
- **Runs need cloud credentials** and cost the user money. Use the `run-cloud` label once, on the final commit, or by
  hand: `tools/cloud-lane-credentials.sh bigquery` (`docs/CLOUD_SESSIONS.md`). Run only what you need.

**C3. MariaDB, `//pct:pct_channel_b_mariadb`** (a `test_suite`, `pct/BUILD.bazel:714`; in `nightly_servers`)
- **Status:** **off the known-red list since 2026-12-10**, after passing nights 48411288270, 48439320609 and
  48448374297. That may have been a mistake.
- **The history:**
  - On 2026-12-04 it failed in 6 of 6 runs, a different set each time: every failure was the same elements in another
    order, and the expected side was itself sometimes scrambled (commit `0998eb06e3`,
    `docs/records/edition-homework/one-edition-COMPREHENSIVE-LIST-2026-12-04.md`).
  - The list's note: "channel B's batch orders rows by ROW_NUMBER() OVER () on MariaDB".
  - Nothing in `pct/src` or the MariaDB dialect changed between 2026-12-04 and its first green night.
- **To find:** why it passes now, and whether the order is now defined (an `ORDER BY` that holds) or passing by luck.
- **If luck, it is a latent flake:** make the order defined. The equality rule says a list's order must be defined to be
  compared in order.

### D. Timing and memory

**D1. `//core:ts_replay_postgres_test`** (a `java_test`, `core/BUILD.bazel:1842`; in `nightly_pct`)
- **Known red since:** 2026-12-08 (with the heavy measures).
- **What fails now:** flaky, 1 of 3 nights.
  - The failing night (48448374297, job 148818044622): FAILED in 201.6 s. The others passed in 199.9 s and 153.7 s.
  - The message: `postgres sharpe A: refused: ERROR: canceling statement due to statement timeout`, then `every series
    answers as on DuckDB, or is listed in DIFFERS with why ==> expected: <[]> but was: <[postgres sharpe A]>`.
  - The timeout is set in `core/src/test/java/com/legend/integration/TsReplayTest.java`, about line 191 (Postgres's
    `statement_timeout`).
- **To find:** the "sharpe A" query's plan on Postgres (`EXPLAIN ANALYZE`) and its time over several runs. Is the SQL
  pathological on Postgres (a lowering problem: lean SQL is goal G3), or is the timeout too tight for a loaded runner?
- **Prefer fixing the SQL over raising the timeout**, if the SQL is the cause.
- Run it through `tools/postgres/as_unprivileged.sh` in a cloud session (the container runs as root).

**D2. `//core:seam_benchmark_small_heap`** (a `java_test`, `core/BUILD.bazel:1266`; size `enormous`; in
`nightly_reports`)
- **Known red since:** 2026-12-08.
- **What fails now** (job 148830621353, both attempts):
  - `h2 lazy 6 product runner, typed batches, no writer (again, beside 1') ==> expected: <drained> but was:
    <DataError: The database has been closed [90098-252]>`.
  - Before it: DuckDB `5 csv whole text in one value | SQLException: Invalid Error: Java heap space`.
  - Then H2 `Out of memory` in cases 4, 5 and 1'.
  - Then every later H2 case: `The database has been closed`.
- **First reading (verify):** in-process H2 shares the test's small heap. A case that builds a whole result as one value
  runs out of memory, H2 closes itself, and every later case fails on the closed database.
- **Needs the user's ruling on what the small-heap run is meant to show.** Find the benchmark's design record first. If
  it is "the product streams within a small heap", the "whole text in one value" cases may be expected to run out by
  design: they should be expected, or run apart, not allowed to close the database for the rest.

## 5. Rulings already known to be coming

| Item | The question |
|---|---|
| C1 | How a ledger holds an answer that differs by CPU |
| D2 | What the small-heap benchmark is meant to show |
| A1, A2, A3 | Any baseline re-recorded: its cause, and the user's agreement where answers move |
| C2 | The Jaro-Winkler cases as expected failures; any register row |

## 6. Where the evidence is, and what was learned the hard way

**The runs:**
- **The first three nights:**
  - 48411288270 (2026-12-09 21:37 UTC);
  - 48439320609 (2026-12-10 00:23);
  - 48448374297 (2026-12-10 01:26).
- **#178's labelled run, 48452043533** (`run-heavy` and `run-cloud`), by job:

  | Job | Holds |
  |---|---|
  | 148830621374 | the reference lane, the census |
  | 148831336529 | the warehouse verdict, `ts_examples_measure` |
  | 148831336496 | `timeseries_sql_measure` |
  | 148830621353 | the small-heap benchmark |
  | 148830615008 | BigQuery |
- **The night 48448374297:** job 148818034556 (arm, the stdDev ledger) and job 148818044622 (the Postgres replay).

**How to read a log:**
- `gh api repos/neems2/legend-lite/actions/jobs/<id>/logs`, then strip the leading timestamp column.
- Each failing test's output starts at `==================== Test output for //<target>:`.
- In a PR run a failing test prints twice: PRs try a failing test twice.

**Learned the hard way:**
- **A diff's direction:** read which file is which in the test's own message before saying better or worse (A1).
- **A known red hides new failures.** Check everything a listed test fails on today, not just its original reason
  (A1 to A3).
- **Three green nights is not a root cause** (C3).
- **The nightly's green is not evidence** until the CI session's fix lands (section 2).
- **H2 has arrays:** "H2 cannot" is never the answer (common mistake 12).
- **A heavy test killed at Bazel's default concurrency:** rerun it alone with `--jobs=3 --local_test_jobs=2`.

## 7. The line with the CI session

Another session, with the user, owns CI's judging. The known-red list file is being replaced by a `known-red` tag on
each test, plus Bazel's own `--test_tag_filters`.

**Gating** will be Bazel's exit code, the **report** Bazel's event log, and **reruns** decided from structured facts and
never when a test failed.

So:
- **Do not edit the list, and do not add tags.** When a fix lands, say in its PR and its report which list entries can
  come off. The CI session or the user takes them off, and the tags are put on whatever is left once this program's
  fixes have landed.
- **Do not change CI files** (section 2). If a fix seems to need one (a new suite, a moved lane, a flag), bring it to
  the user. Do not make it.
- **If you find a CI problem in passing**, write it down for the user; do not fix it.

## 8. The tracking table (copy to STATUS.md and keep it current)

| Item | Target | Worker | Root cause | Report to user | Fix PR | On main, next night |
|---|---|---|---|---|---|---|
| A1 | `//spec:update_reference_lane_test` | A | | | | |
| A2 | `//spec:corpus_warehouse_verdict` | A | | | | |
| A3 | `//spec:manifest_world_census` | A | | | | |
| B1 | `//datacube:timeseries_sql_measure` | B | | | | |
| B2 | `//datacube:ts_examples_measure` | B | | | | |
| C1 | `//pct:pct_channel_b_lite_postgres_standard` (arm) | C | | | | |
| C2 | `//pct:pct_channel_b_bigquery` | C | | | | |
| C3 | `//pct:pct_channel_b_mariadb` | C | | | | |
| D1 | `//core:ts_replay_postgres_test` | D | | | | |
| D2 | `//core:seam_benchmark_small_heap` | D | | | | |
