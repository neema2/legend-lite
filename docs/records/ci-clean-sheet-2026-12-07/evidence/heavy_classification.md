# //gates:heavy, classified for a CI-is-the-full-gate redesign (read-only research, 2026-12-07, tree at 70861650)

Sources: gates/BUILD.bazel (comments beside each entry), each package's BUILD.bazel, tools/junit/defs.bzl (memory_mb ->
`resources:memory` tag and -Xmx), .github/workflows/*.yml, lane reports in docs/records/edition-homework/lanes/,
docs/records/pct-duckdb-2026-12-05/*timings*, docs/records/edition-homework/sweep-2026-12-04/, docs/TS_DECISIONS_2026_11_07.md,
docs/records/edition-plan-to-finish-stage-b-2026-11-25.md (the 2026-11-26 heavy-gate attribution: "83 of 150 passed;
36 need cloud credentials"; red on main then: corpus_warehouse_verdict, reference lane + pin, manifest census, line spike,
two DataCube measures, python lock, small-heap benchmark, scale measure, MariaDB channel B). Durations are wall seconds on
4-core cloud containers unless noted. "srv" = embedded server Bazel unpacks (no Docker). x86 = linux_x86_64-only build
pinned (skipped as incompatible on arm64/macOS/Windows).

Legend for placement: PR = every PR on Linux (x86_64; arm64 only where marked); NIGHTLY = main, Linux; WEEKLY = schedule +
dispatch (cloud/credentials, costly or long); DISPATCH = by hand / on a trigger, off the schedule.

| # | target (tests) | kind | needs | duration (source) | state (latest record) | placement | reason |
|---|---|---|---|---|---|---|---|
| 1 | //pct:pct_duckdb_lite (5) | GATE: PCT ch A, lite's door, ledger | in-process DuckDB; 4 GB/suite | 134-139 s wall, 264 s test (pct-duckdb-2026-12-05/timings-raw.txt) | green 2026-12-05 (honest-verdicts BUILD.md "96 of 96") | PR (x86+arm), in pct_duckdb lane | lowering change moves it; ruling said "per push if it fits pct_duckdb's lane" |
| 2 | //spec:door_parity_corpus_duckdb | GATE: plan-diff pins (planning only) | upstream trees; 4 GB; size enormous | 430 s (sweep-2026-12-04 full-run-red-targets.txt); comments say 9-16 min | re-pinned 2026-12-06 (3f6e6ed7); red 12-04 | PR (x86), in corpus_duckdb lane | door/planner change moves it; runs beside the host pass |
| 3 | //spec:door_parity_corpus_h2 | GATE: same | same | 237 s (same file); 6-10 min (comments) | re-pinned 2026-12-06 (6a2f5b4c) | PR (x86), in corpus_h2 lane | same |
| 4 | //spec:reference_lane | GATE: every disagreement class has a reason | ref dump (java_run 8 GB, cached build output), upstream jars | ~45 s once dump cached (GATES.md) | red on main 2026-11-26; no later fix recorded | PR (x86) once green, checks/core lane | front-end change moves it; went red unseen twice |
| 5 | //spec:update_reference_lane_test | GATE: golden diff of the report | as 4 | seconds after the report | as 4 | PR (x86) once re-blessed | as 4 |
| 6 | //spec:corpus_warehouse_verdict | GATE: corpus via warehouse JDBC vs DuckDB rosters | GraalVM native server (built in warehouse lane); 1 GB | unknown; a corpus pass is ~609 s on DuckDB (gates comment, edge_net) | red on main 2026-11-26: 41 unrostered failures | NIGHTLY (x86), warehouse job; fix first | builds the native image; a warehouse-only path |
| 7 | //spec:manifest_world_census | GATE (ceilings: walls<=27, failures<=928) + numbers | upstream trees; 4 GB | unknown | red on main 2026-11-26 | NIGHTLY (fix first) | ratchet on a whole module's typing; unmeasured time |
| 8 | //spec:phase3b_probes | PROBE (0 asserts) | upstream trees; 4 GB | unknown | passes if it runs | DISPATCH (ask: retire?) | Phase 3b homework (2026-10-09); judges nothing |
| 9 | //datacube:model_scale_measure | MEASUREMENT | node + wasm planner | unknown (size large) | one of "DataCube's two measures" red 11-26 | NIGHTLY report (artifact) | prints numbers |
| 10 | //datacube:timeseries_sql_measure | MEASUREMENT | node, DuckDB-WASM | unknown (large) | as 9 | NIGHTLY report | prints numbers |
| 11 | //datacube:ts_examples_measure | MEASUREMENT | node, DuckDB-WASM | unknown (large) | as 9 | NIGHTLY report | prints numbers |
| 12 | //core:ts_scale_measure | MEASUREMENT (+ budget pins: plan ms, SQL bytes) | 10M rows made by DB; 2 GB; enormous | unknown (enormous) | red on main 11-26 ("the scale measure") | WEEKLY report | timing pins are machine-dependent |
| 13 | //core:ts_scale_measure_postgres | MEASUREMENT | srv Postgres (non-root); Postgres backend memory uncounted | unknown | unknown | WEEKLY report | as 12; session memory notes in BUILD |
| 14 | //core:ts_island_snowflake_test | GATE | Snowflake creds (LEGENDLITE_PCT_CLOUD_PROPERTIES); external,local | >3,600 s: past its timeout (TS_DECISIONS 18b, 2026-11-09) | red by timeout 11-09 | WEEKLY/DISPATCH (raise timeout or split) | 99% Snowflake compile time; costs money |
| 15 | //core:ts_replay_snowflake_test | GATE | Snowflake creds | 2,017 s (TS_DECISIONS 18b) | 215/215 green 11-09 | WEEKLY/DISPATCH | 34 min, costs money |
| 16 | //core:ts_documents_snowflake_test | GATE | Snowflake creds | unknown (spec-13 130 s, spec-15 80 s compile alone) | unknown | WEEKLY/DISPATCH | as 15 |
| 17 | //core:ts_replay_clickhouse_test | GATE (answers vs DuckDB) | srv ClickHouse, x86 | 27.5-28.4 s (GATES.md) | green | PR (x86), servers job | cheap; lowering change moves it |
| 18 | //core:ts_documents_clickhouse_test | GATE | srv ClickHouse, x86 | 21.2 s (GATES.md) | green | PR (x86), servers job | cheap |
| 19 | //core:clickhouse_lambda_raise_test | GATE | srv ClickHouse, x86 | unknown (size medium) | unknown (added 2026-11-20) | PR (x86), servers job | dialect regression test |
| 20 | //core:ts_replay_postgres_test | GATE | srv Postgres (non-root) | 104.6-138.3 s (GATES.md); Sharpe A/B 53+52 s | green on Linux unprivileged; Windows hit 2-min bound | PR (Linux x86+arm), pct_postgres lane; NEEDS the user's word | "manual until the Sharpe plan is fixed" was a Windows timeout; Linux-only PR avoids it |
| 21 | //core:ts_line_spike_test | SPIKE (asserts) | in-process | unknown (medium) | red on main 11-26 | DISPATCH (ask: retire?) | 2026-10-31 evidence for a design doc |
| 22 | //core:frame_offset_probe_test | PROBE (0 asserts) | srv Postgres (non-root) | unknown (medium) | passes if it runs | DISPATCH (ask: retire?) | evidence for C1 |
| 23 | //datacube:tour_test | REPORT (gallery; checks = verify-*'s own) | pinned Chromium (Bazel), wasm | "a few minutes" (docs/DATACUBE_TOUR.md) | unknown | NIGHTLY (upload gallery) | duplicates datacube lane's checks |
| 24 | //parser-equivalence:diagnostics | MEASUREMENT battery | upstream trees + engine jars; 2 GB | unknown | diagnostics.yml: 2 failures in 21 days (compile errors) | NIGHTLY report; drop diagnostics.yml | DUPLICATE: already run by diagnostics.yml (path-filtered PR + main) |
| 25 | //core:seam_benchmark | BENCHMARK | in-process; 2 GB; enormous | 314 s (GATES.md) | passes | WEEKLY report | noisy on shared runners |
| 26 | //core:seam_benchmark_small_heap | BENCHMARK | 256 MB heap | unknown | red on main 11-26 | WEEKLY report | measurement |
| 27 | //scripts/corpus:engine_stress (16 shards) | GATE vs quarantine.py (legend-engine verdict) | legend-engine at pin; 7 GB/shard | ~6 runner-hours (engine-verdict.yml) | unknown | DISPATCH (engine-verdict.yml exists) | trigger: corpus/quarantine/engine bump, not lite code |
| 28 | //core:iq_corpus_test | COVERAGE measurement | out-of-repo licensed corpora (-Diq.corpus.root); fails without | unknown (enormous) | fails by design without inputs | DISPATCH, off public CI | corpora cannot be published |
| 29 | //core:pg_regress_corpus_test | COVERAGE measurement | PostgreSQL REL_16 regress dir (-Dsql.corpus.regress); srv Postgres | unknown (enormous) | fails by design without inputs | DISPATCH (NIGHTLY if the suite is pinned/fetched) | "manual, not a gate" |
| 30 | //pct:pct_channel_b_twice (6) | GATE: G10 determinism (plans+runs twice) | in-process DuckDB (5) + H2 relation | unknown (~3x channel B: est. 4-5 min) | green 11-30 (step 8 landing: "no G10 failure") | NIGHTLY | 3 runs a body; a superset of gate 9's DuckDB ch B (could replace it on PR) |
| 31 | //pct:pct_bc_date_probe_bigquery | PROBE (always passes) | BigQuery creds | unknown | n/a | WEEKLY with cloud lanes (ask: retire?) | "measure only, 2026-11-13" |
| 32 | //pct:pct_bc_date_probe_databricks | PROBE | Databricks creds | unknown | n/a | WEEKLY (ask) | same |
| 33 | //pct:pct_bc_date_probe_h2 | PROBE | in-process | seconds | passes | WEEKLY report (ask) | same |
| 34 | //pct:pct_bc_date_probe_snowflake | PROBE | Snowflake creds | unknown | n/a | WEEKLY (ask) | same |
| 35 | //pct:pct_bc_date_probe_sqlite | PROBE | in-process | seconds | passes | WEEKLY report (ask) | same |
| 36 | //core:answer_snapshot | MEASUREMENT (snap to diff two commits) | in-process; 3 GB | unknown | n/a | DISPATCH | only useful as a pair across a lowering change |
| 37 | //pct:update_ratchets_test | UPDATER's diff test (ch B discovery counts) | upstream trees; java_run 2 GB | unknown | unknown | NIGHTLY | DUPLICATE: its BUILD says gate 9 (pct_channel_b) holds the file |
| 38 | //tools/engine-runner:pure_v1_oracle_test | GATE: engine answers + lite-golden differences | legend-engine 4.145 jars (980 MB, fetched already for smoke_test) | ~16 s of actions (gates comment) | unknown | PR (x86), core lane | reads lite's pure/v1 goldens, so an edge change moves it; engine side cached |
| 39 | //tools/engine-runner:batteries_oracle_test | GATE: engine answers drift | legend-engine JVM per DB | unknown | unknown | NIGHTLY (+ on engine bump) | moves only on bump/seed; per-push half is //pct:batteries_test |
| 40 | //tools/python:requirements.test | GATE: lock re-resolves | NETWORK at test time (PyPI; requires-network) | unknown | red on main 11-26 | NIGHTLY + PR path filter tools/python/** (fix first) | offline half already in checks |
| 41 | //pct:pct_databricks (5) | GATE: PCT ch A | Databricks creds; external,local | 4m45-5m31 (round1-databricks.md; AGENTS.md ~5 min) | green (12-02 rounds) | WEEKLY | costs money |
| 42 | //pct:pct_snowflake (5) | GATE | Snowflake creds | 264-309 s (baselines-c06ebbab.md, snowflake-timings-raw.txt) | green 12-05 | WEEKLY | costs money |
| 43 | //pct:pct_bigquery (5) | GATE | BigQuery creds | 378 s incl. build (baselines) | green | WEEKLY | costs money |
| 44 | //pct:pct_sqlite (5) | GATE | in-process SQLite; 4 GB | 2m03s (baselines) | green 12-05 | PR (x86+arm) | in-process, cheap, dialect regressions |
| 45 | //pct:pct_mariadb (5) | GATE | srv MariaDB 11.4, x86 | ~140 s (baselines) | green (ch A) | PR (x86), servers job | dialect regressions |
| 46 | //pct:pct_mysql (5) | GATE | srv MySQL 8.4, x86 (libaio/libnuma carried) | ~140 s (baselines) | green | PR (x86), servers job | same |
| 47 | //pct:pct_trino (5) | GATE | srv Trino 483 (Java; 2 GB coordinator child uncounted; 852 MB tarball) | 256-265 s (round1-postgres-trino.md) | green | PR (x86), servers job, --local_test_jobs=2 | memory: 4 GB JVM + 2 GB child each |
| 48 | //pct:pct_clickhouse (5) | GATE | srv ClickHouse 25.8, x86 | ~140 s (baselines) | green | PR (x86), servers job | dialect regressions |
| 49 | //core:mongodb_plan_test | GATE (+ a differential measurement) | srv MongoDB 8.0, x86 | unknown (size medium) | green per GATES history | PR (x86), servers job | Mongo pipeline plan |
| 50 | //core:data_source_servers_test | GATE | srv MariaDB, MySQL, ClickHouse, Trino, MongoDB, x86 | unknown (size large) | 9/9 (compat-assert-records-progress.md) | PR (x86), servers job | data delivery per dialect |
| 51 | //pct:pct_mongodb (5) | GATE | srv MongoDB, x86 | 2m17s (baselines) | green | PR (x86), servers job | plan path on Mongo |
| 52 | //pct:pct_channel_b_h2 (1) | GATE: ch B legend-pure door, ledger | in-process H2 | ~17 s (lite twin, build-both-judges BUILD.md) | green 12-05 | PR (x86+arm), pct_h2 lane | not a duplicate of pct_channel_b_lite_h2 (other door) |
| 53 | //pct:pct_channel_b_postgres (5) | GATE | srv Postgres (non-root) | 31-32 s (round1-postgres-trino.md) | green (12-02) | PR (x86+arm), pct_postgres lane | not a duplicate of the lite twin |
| 54 | //pct:pct_channel_b_sqlite (5) | GATE | in-process | 28 s (baselines) | green 12-05 | PR (x86+arm) with pct_sqlite | cheap |
| 55 | //pct:pct_channel_b_mariadb (5) | GATE | srv MariaDB, x86 | ~42 s (baselines) | FLAKY RED: list order (ROW_NUMBER() OVER () in ch B's batch), open 12-04 | NIGHTLY until fixed, then PR | non-deterministic, cannot be fail-closed |
| 56 | //pct:pct_channel_b_mysql (5) | GATE | srv MySQL, x86 | ~42 s (baselines) | green since 11-30 | PR (x86), servers job | cheap |
| 57 | //pct:pct_channel_b_trino (5) | GATE | srv Trino | 213-224 s (round1-postgres-trino.md) | green | PR (x86), servers job | memory as 47 |
| 58 | //pct:pct_channel_b_clickhouse (5) | GATE | srv ClickHouse, x86 | ~42 s (baselines) | green | PR (x86), servers job | cheap |
| 59 | //pct:pct_channel_b_databricks (5) | GATE | Databricks creds | 3m26-4m06 (round1-databricks.md) | green | WEEKLY | costs money |
| 60 | //pct:pct_channel_b_snowflake (5) | GATE | Snowflake creds | 128 s; 350 s one target at a time (snowflake-timings-raw.txt) | green 12-05 | WEEKLY | costs money |
| 61 | //pct:pct_channel_b_bigquery (5) | GATE | BigQuery creds | 151 s (baselines) | RED: 19 unledgered "UNION ALL incompatible types" (open 12-04) | WEEKLY (fix or ledger first) | costs money |
| 62 | //core:identifier_escaping_cloud_probe | PROBE with asserts | creds + LEGENDLITE_PROBE_CLOUD (snowflake/databricks) | unknown | unknown | WEEKLY, one run per cloud | fails without its env |
| 63 | //core:product_raise_probe | PROBE with asserts | LEGENDLITE_PROBE_DATABASE (one of 5 srv x86, or a cloud + creds) | unknown | fails without its env | WEEKLY, one run per database | one database per run |
| 64 | //tools/guards:shrink_only_check | GATE (pins grow only with a note) | full git history; external,local | 5.7 s | runs per PR | already PR (gate.yml shrink-only job) | DUPLICATE: listed in heavy only for the lane guard |

## Counts

PR 25 (24 new + shrink_only_check already per PR): 1-5, 17-20, 38, 44-54 (not 55), 56-58, 64.
NIGHTLY 12: 6, 7, 9, 10, 11, 23, 24, 30, 37, 39, 40, 55.
WEEKLY 20: 12-16, 25, 26, 31-35, 41-43, 59-63.
DISPATCH 7: 8, 21, 22, 27, 28, 29, 36.
RETIRE: 0 by the sources' own words. Ask the user about 8 (phase3b_probes), 21 (ts_line_spike_test), 22
(frame_offset_probe_test), 31-35 (the before-Christ probes), and 37 (update_ratchets_test, a duplicate of gate 9).

## The other lists asked about

- //gates:local = core, checks, warehouse_jvm, datacube, ui, sdlc, //datacube:headless_test, //python:planned_test,
  //python:headless_test, //tools/guards:shrink_only_check. Every member is already in //gates:lanes (the last three
  are in the warehouse lane) except shrink_only_check, which gate.yml runs per PR. local adds nothing to CI.
- Manual test targets in no suite: none can exist on main. The product job's lane guard (gates-run.yml:257-260)
  fails if `tests(//...) except tests(//gates:lanes) except tests(//gates:heavy)` is non-empty, and `//...` in a query
  includes manual targets (not run here: no Bazel). Manual NON-test targets exist (//spec:eager_corpus_compile,
  //pct:ratchets, the update_* binaries): measurements and updaters, not tests.
- Heavy members WITHOUT the manual tag (`bazel test //...` on a desk runs them): door_parity_corpus_duckdb/_h2,
  ts_replay_postgres_test, ts_replay_clickhouse_test, ts_documents_clickhouse_test.
- Channel B double counting: //gates:pct_channel_b holds DuckDB's ch B (legend-pure door, 5) + lite door (5) + 4 unit
  tests; pct_h2 holds pct_channel_b_lite_h2; pct_postgres holds pct_channel_b_lite_postgres. Heavy's ch B targets are
  the other door or other databases: no overlap. Only pct_channel_b_twice re-runs gate 9's DuckDB tests (as a superset).

## Extra PR cost of the PR set (estimate)

In existing lanes, test-seconds: pct_duckdb_lite 264, door parity 430 + 237, reference ~45 (+ report if core changed),
pct_sqlite ~250 + ch B 28, ch B h2 ~17, ch B postgres ~32, ts_replay_postgres ~105-138, pure_v1 oracle ~16: about 25
test-minutes, about 12-15 wall-minutes spread over five parallel lanes (longest: door parity DuckDB, ~7 min, beside the
~10 min host pass). New "servers" job (x86 only): ch A ~820 s, ch B ~300 s, server tests ~2-5 min: ~24 test-minutes,
~13 min wall at two test jobs plus ~6-10 min fetch/build, so one ~22 min job or two ~14 min shards. Total about
+40-50 runner-minutes per PR on Linux x86_64 and +1-2 jobs against the 20-job cap; arm64 adds ~8-10 (only 1, 20, 44,
47/57, 52-54 are arm-compatible and worth running there; planning-only 2-5 and 38 are platform-independent: x86 only).
