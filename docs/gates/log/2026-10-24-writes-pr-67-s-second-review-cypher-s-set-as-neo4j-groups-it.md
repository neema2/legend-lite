# 2026-10-24 — writes: PR #67's second review, Cypher's SET as Neo4j groups it and the `#SQL` write path probed

Branch `claude/keen-noether-v5mis0`, `main` merged in (the DataCube PRs #64, #68-#71; no conflict); the record is
`docs/PR67_REVIEW_2026_10_22.md` §6.
- **Cypher:** a SET written in Neo4j's groups (measured: a run of one variable's property items reads the graph before
  it, any other item after the items before it); every variable naming a written element read again after a write;
  rows where one row writes what another reads refused by name as the statement runs (the corpus's one FAIL gone); a
  native store whose ids are no key refuses CREATE and MERGE. Six lite cases snapped from the local Neo4j.
- **`#SQL`:** an independent reviewer's 15 findings, each reproduced as a `dml.yaml` case snapped from Postgres 16 (31
  cases: 13 BUG, 9 FAIL, 4 ERROR before the fixes): UPDATE ... FROM and DELETE ... USING read at one level; each
  written value cast to its column's type as Postgres assigns it; RETURNING's clause rules and its snapshot before the
  write; varchar(n); ON CONFLICT DO UPDATE's key once, its key compared as stored, `excluded` as the target's alias;
  Postgres's assignment casts and VALUES typing; an ORDER BY of an output name; the harness's USING list.
- **The lanes,** in update mode: Cypher (5,081 cases) DuckDB and Postgres PASS 4267, BOTH_ERROR 766, REFUSED 48; the
  native store PASS 4297, BOTH_ERROR 771, REFUSED 13; no FAIL, no openCypher TCK case moved. `#SQL` write cases (87)
  on both lanes: PASS 56, BOTH_ERROR 21, REFUSED 10; no FAIL, BUG or ERROR; no earlier case moved but
  `insert_returning_every_column` (PASS to REFUSED: a column the INSERT does not write).
- **The write stack** on DuckDB, H2 and Postgres 16: `SqlWrites*` (ON CONFLICT's new checks), `StoreWrites*`,
  `WritePlans*`, `ClassWritesExecutionTest`, `CypherWritePlansTest`, `CypherDomainWrites*`; the translator's 608 tests.
- **Local gate** on `a8382b0b5`: `//gates:local` under `tools/postgres/as_unprivileged.sh`, 417 of 420 passed, one
  skipped; `//datacube:upload_test` and `//engine-client:model_data_test` fail only under the wrapper (EACCES writing
  their runfiles) and pass without it.
- **A second round** of `#SQL` probes (45 `dml.yaml` cases snapped from Postgres 16: SET of a row or DEFAULT, a write
  under WITH, quoted and upper-case names, booleans and dates from text, values past their types, NaN, JSON, a SET
  computed only for the rows its WHERE keeps, self-reading subqueries, NULL in IN lists, windows and groups into a
  table): no FAIL or BUG; four ERROR, three fixed -- a date or date-time the database computes (`d + 1`, `ts::date`,
  `ts + interval`) is Pure's Date, now cast to its column's StrictDate or DateTime at the write -- and the fourth the
  probe's own check (a `json::text` read, refused by name; the check reads `->>`). `#SQL` write cases (132) on both
  lanes: PASS 87, BOTH_ERROR 28, REFUSED 17; no FAIL, BUG or ERROR; no earlier case moved.
