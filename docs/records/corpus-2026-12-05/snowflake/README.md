# The relational corpus on Snowflake (2026-12-05): what was run and what it says

Measure only. The orchestrator's brief of 2026-12-05 quotes the user: "let's ask duckdb and snowflake sessions to do
almost exact same on corpus now. For corpus would also like to try to capture big themes of failure so we have some
general explain".
- **Code:** `claude/lean-sql-duckdb-f4703r` at 648c4341.
- **Branch:** this record is on `claude/corpus-snowflake-f4703r`.
- **Nothing tracked was changed.** Both local changes below were made in the working tree, built, and reverted before
  any commit.

**The answer: the corpus cannot run on Snowflake today.** Its setup is legend-engine's H2 SQL text, and only DuckDB and
Postgres get it translated. Every test that ran failed in setup, and none sent a query. See `THEMES.md` for the three
layers (T1 mixed quoting, T2 keyword column names, T3 CREATE SCHEMA switching the session's schema), with statements,
errors, code paths and counts.

## How it was run

- **No Snowflake corpus lane exists**, and `//spec:corpus_on_postgres` does not carry Snowflake's driver.
- **The jar pool** (`tools/deps/jars_table.bzl`, `check_pool_use`) keeps `@snowflake_jdbc` to `//core` and `//pct`.
- **A LOCAL, uncommitted target, `//spec:corpus_on_snowflake`.** It is `corpus_on_postgres` without Postgres, plus
  `@snowflake_jdbc` and `--add-opens=java.base/java.nio`, written as a plain `java_binary` (loaded from `@rules_java`),
  so the pool check does not apply.
  - Run as `bazel run --script_path=...`, then the script directly: `<script> snowflake [<tests file>]`.
  - Credentials came from `tools/cloud-lane-credentials.sh snowflake` via `LEGENDLITE_PCT_CLOUD_PROPERTIES`.
  - Diagnostics: `-Dlegend.diagnostics=corpus-trace,sql-sizes,dump-sql`, plus JFR where stated.
- **The second local change, for the layer-2 runs only:** `QUOTED_IDENTIFIERS_IGNORE_CASE = TRUE` in
  `Snowflake.java:194`'s session setup. It is labelled in every table as a measurement under a non-product setting.

| Run | Setting | Tests | What happened |
|---|---|---|---|
| 1. The first 50 in corpus order (the timing sample) | product (FALSE) | 50 of 2,613, stopped there | ~20 s a test; projected 14.5 h for the corpus, so not run whole |
| 2. A 413-test subset: the 77-test cover of `docs/PRIMITIVE_COVERAGE_2026_10_12.md` (2 names gone), plus a seed-fixed sample in proportion by package | product | stopped at 53 on the orchestrator's word | only setup sends; one test run alone gave T1 |
| 3. The 77-test cover | TRUE (local) | stopped at 14; discarded | contaminated: a side JVM and probes ran beside it and touched the shared `PRODUCTSCHEMA` (T3) |
| 4. 5 covering tests, alone | FALSE (see the mishap) | 5 | all T1 |
| 5. The same 5 tests, alone | TRUE (verified) | 5 | all T2 |

`primitive_cover.py` could not make a fresh cover: the primitive census it reads was retired on 2026-11-09
(`tools/census/README.md` §3). The 200-test sample drawn for the flipped run (seed 5122026) was not run.

**The rebuild mishap, briefly.** After run 3 started, a `bazel run //spec:corpus_one` on DuckDB (a check that a passing
corpus test dumps its queries: 11 `[sql:other]` statements) rebuilt core from the reverted tree. The flipped launcher
then ran unflipped classes. Every session's own `ALTER SESSION` line showed `QUOTED_IDENTIFIERS_IGNORE_CASE = FALSE`,
which is how it was caught. Run 4 is that run. The flip was then rebuilt and checked in the compiled class, and no
Bazel command ran until the measurement ended.

## Timings and where they go

See `THEMES.md`, "Seed cost".
- **With the product setting:** about 20-33 s a test. 97% of the main thread's time is waiting on Snowflake while
  setup scripts are sent: 2.9-4.3 sends a test, about 2 s each.
- **With the setting flipped** (setup getting further): about 75 s a test, 8.6 sends a test, about 9 s each.
- **Queries and planning:** no query was ever sent, so no query timing or SQL exists for the corpus on Snowflake.
  Lite's own planning was not visible in the profile (well under 3%).

## The SQL

All of it is setup.
- **Run 1:** 146 setup sends and 532 KB over 50 tests, plus the system seed's 157 statements and 8.5 MB before the
  first test.
- **Runs 2 and 5:** per test in the tables below.
- **The largest single text** is the system seed. No query SQL exists to rank. The Snowflake-specific query shapes
  seen in PCT (REDUCE loops, VARIANT reads; `docs/records/pct-duckdb-2026-12-05/SNOWFLAKE.md`) could not be measured
  here.

## Files

| File | What |
|---|---|
| `THEMES.md` | the theme, its three layers, the code paths, the count, what a fix needs, the seed cost |
| `themes.tsv` | every listed corpus test: theme, class, on DuckDB's fail roster, the verdict where observed |
| `run1-sample-50-unflipped-per-test.tsv`, `run2-subset-53-unflipped-per-test.tsv`, `run3-five-flipped-per-test.tsv` | per test: statements, characters, setup sends, SQL statements in them (the "run3" file is run 5 of the table) |

## Snowflake account cleanup

Stopped runs skip a workspace's drop, and T3 puts tables in shared schemas. Ten schemas in `INTEGRATION_DB1` were
dropped. Each was owned by `INTEGRATION_ROLE1`, created between 05:51 and 07:00 PST on 2026-12-05 (this session's run
windows), and checked again in the same session before its drop:
- `BASE_VIEW`, `USER_VIEW_AGG`, `USER_VIEW_MULTI_AGG`, `FETCHDBMETADATATESTSCHEMA1`, `FETCHDBMETADATATESTSCHEMA2`,
  `LEGENDCALENDARSCHEMA`, `PRODUCTSCHEMA`. These are setup schemas, each named in this session's own setup logs.
- `LITE_WS_6CA378C5_...`, `LITE_WS_8CD92C5E_...`, `LITE_WS_B21AF448_...`. These are workspaces of the stopped runs.
  Their names are random, but their creation times fall inside runs 1, 2 and 3.

No table was created today in any other schema. Left alone, not this session's: `LITE_WS_0380D92C_...` and
`LITE_WS_C97F2942_...` (created 2026-11-27), and every older schema.
