# 2026-10-29 — Track D: the old door deleted; `ExecutionResult` is `TypedSide`, `StatementExecutor` is `BodyDriver`

The result boundary program's track D (docs/RESULT_BOUNDARY_START_HERE.md, track D; the decisions log D48; the plan
path program's step 11, its status noted there).

1. **Built:** `Execution.execute` (five overloads), `Execution.executeResolved` (four) and the query service's three
   materialized `execute` entries deleted; `exec/ExecutionResult` renamed `exec/TypedSide` (the judges' collected side,
   39 files; counted 2026-10-29 at T-d2 as the files the two track D commits changed that named it -- at
   `132a4ff2`, 114 more, history and records, keep the old name; 113 at `e767c57b`); `StatementExecutor` renamed
   `BodyDriver` (42 files by the same count; 167 keep it at `132a4ff2`, 170 at `e767c57b`, which restores the name in
   five guard files' history notes; `tools/native-axes.py`, a BUILD comment); the guards'
   entries moved with dated notes (`JavaEvalLedgerTest`'s carriage register and the body driver's path pin at the same
   count, 2273; `ArchitectureTest`'s exec register; `ErrorShapeGuardrailTest`); the one materialized-execute call the
   compiler found (`DuckDBIntegrationTest`, the service's qualified name across a line break) moved to `Lean.run`;
   AGENTS.md (step K, the entry-point table, the body-driver sentence, the layer table) and core/README.md (step K,
   the sealed list) corrected. `python3 -I docs/result-boundary-homework/probes/oldpath_census.py.txt` reads zero for
   every step-7 symbol.
2. **Measured locally before the commit** (as root; the Postgres targets as the unprivileged user): `//json:tests`,
   `//core:core_tests`, `//core:core_tests_lanes`, `//core:guardrails`, `//core:census`, `//pct:pct_discipline`,
   `//core:mongodb_plan_test`, the four DuckDB parity lanes 36 of 36; the nine Postgres targets 9 of 9;
   `//spec:judge_lanes`, `//gates:corpus_duckdb`, `//gates:corpus_h2` 12 of 12; the 21 PCT lanes 21 of 21;
   `//datacube:python_execute_test` passes; the product job's unlaned-tests guard empty.
3. **Not measured:** CI's lanes.
4. **Commits:** `6f4f654b` (the deletions and the renames) missed four renamed files (`spec/`, `pct/`, `core/README.md`),
   completed by `132a4ff2`; the generated claims register (`native-claims.tsv`, whose rows name `BodyDriver` now) was
   not regenerated with them, so `//:generated` was red on both: regenerated with T-d2 (the track D audit).
