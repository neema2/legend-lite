# 2026-10-29 — T-b's gate, measured at 9ca7482f: RED on one target that did not build; the rest green

The chain the T-b entry above names, run as root in the cloud container after the commit, and CI on PR
neema2/legend-lite#80 at the same head:

1. **Green:** `//core:core_tests`, `//core:guardrails`, `//core:census`, `//pct:pct_discipline`,
   `//core:mongodb_plan_test` 29 of 29; `//spec:judge_lanes`, `//gates:corpus_duckdb`, `//gates:corpus_h2` 12 of 12 (the
   rosters regenerated and unchanged, both judges); the PCT lanes 21 of 21 (channel B x5 on DuckDB, `//pct:pct_h2`,
   channel A x5 on DuckDB, SQLite and MongoDB: every one re-run, the main code having changed); eight of the nine
   Postgres targets as the unprivileged user; `//datacube:python_execute_test`.
2. **Red:** `//core:store_writes_postgres_test` FAILED TO BUILD, locally and in CI (`linux / core`, `windows / core`
   on the PR): `SqlWritesExecutionTest` and `StoreWritesExecutionTest`, rewritten onto `Lean.run` in T-b, are compiled by
   that target's own `srcs` with `:core` and `:test_backends` as deps, where `testing/Lean.java` lived in
   `core_tests_lib`'s glob alone. The local gate did not catch it: the Postgres targets run in the chain's last group,
   after the commit (the T-a pattern). Fixed with T-b2 (the entry that follows): the twin's reader joins `:test_cases`,
   the helpers library every per-lane target depends on, and that target depends on it.
3. **Not measured:** the lanes.
