# The relational corpus on Snowflake: failure themes (2026-12-05)

**The corpus does not run on Snowflake today.** Every test this session ran on Snowflake failed in its setup, before
sending a single query. Snowflake was never asked a corpus question. So there is one theme, and it has three layers:
fixing one exposes the next. The orchestrator stopped the work there (2026-12-05 ~15:00 UTC): "Do not add a local
Snowflake arm. Extending the harness translation to one more database is the opposite of where we are heading: piece
3(a) moves that translation into the product's own SQL writers for every database."

How the counts were made is in `README.md`. The per-test table is `themes.tsv`: test, theme, class, whether the test is
on DuckDB's fail roster, and the verdict where one was observed.

## The theme: legend-engine's H2 setup text, unadapted for Snowflake (H)

**Count.** 2,063 of the 2,441 corpus tests listed in `spec/src/test/resources/edge/corpus_duckdb_host_judge-host.tsv`
(85%) sit under a `<<test.BeforePackage>>` setup that reaches `meta::relational::tests::createTablesAndFillDb()`. That
setup holds all three layers, so all three block the same 2,063 tests, and the first layer a test reaches is the one
that fails it.

**Method.** A name-based closure over legend-engine's `.pure` sources at the pinned release, run without Snowflake.
It may slightly over-include, where two functions share a short name. 47 of the 2,063 are on DuckDB's fail roster for
reasons of their own.

**The other 378 tests** were not measured: none of them ran to a verdict before the work stopped.

**Class (H), harness deviation.** The setup is legend-engine's own SQL text, written for H2. The corpus harness
translates it for DuckDB and Postgres only:
- `compatibility/test-harness/src/main/java/com/legend/compat/HarnessText.java:51-59` (`writer`) returns the harness's
  own DuckDB and Postgres. For every other database it returns `Databases.dialect(type, settings)`, the product's own
  dialect, whose `raw` sends the text as written.
- The translation is `RawSqlBoundary.translated(...)` in
  `compatibility/test-harness/src/main/java/com/legend/compat/RawSqlBoundary.java:110-141`. It quotes keyword column
  names, maps H2's type names, and applies a bare-name rule (Postgres: lower case).

All three layers are **Snowflake's own**. DuckDB passes these setups, and its 276-test fail roster fails for other
reasons. Postgres gets the translation for layer 2. Layers 1 and 3 have not been checked on Postgres here.

### T1. Mixed quoting: a quoted mixed-case CREATE, then an unquoted INSERT

- **Statement** (inside `createTablesAndFillDb`'s setup script):
  ```
  Drop table if exists "addressTable";;
  Create Table "addressTable"("ID" INTEGER NOT NULL, "TYPE" INTEGER NULL, ..., PRIMARY KEY("ID"));;
  insert into addressTable (id, type, name, street, comments) values (1,1,'Hoboken', null, 'A comment with a % in the middle');
  ```
  The quoted `Create Table` appears to be generated from the `###Relational` table definition. The inserts are raw
  text.
- **Error** (`tds::groupBy::simpleGroupByAverage`, and every test run with the product's setting):
  `setup failed: setup meta::relational::tests::createTablesAndFillDb() => JavaScript execution error: Uncaught
  Execution of multiple statements failed on statement "insert into addressTable (id, ..." (at line 10, position 0). |
  SQL compilation error: | Table 'ADDRESSTABLE' does not exist or not authorized.`
- **Setting.** Lite's Snowflake session sets `QUOTED_IDENTIFIERS_IGNORE_CASE = FALSE`
  (`core/src/main/java/com/legend/sql/dialect/Snowflake.java:194`). Snowflake keeps a quoted name's case
  (`addressTable`) and folds a bare name to upper case (`ADDRESSTABLE`), so the two are different tables.
  - H2, the setup's own database, works on legend-engine's connection settings.
  - DuckDB does not distinguish the two spellings.
- **Proved directly.** A JDBC probe in its own schema ran a quoted mixed-case create, then a bare insert. It fails
  with the setting FALSE and passes with TRUE.

### T2. Unquoted keyword column names

- **Statement:** `Create Table testTable(quantity INT, Class VARCHAR(200), boolean INT, abstract INT, ..., do INT,
  double INT, else INT, enum INT, ...)`.
- **Error** (all 5 tests run with the setting flipped to TRUE, locally): `setup failed: setup
  meta::relational::tests::createTablesAndFillDb() => SQL compilation error: | syntax error line 2 at position 207
  unexpected 'else'. | syntax error line 3 at position 131 unexpected 'else'. ...`
- **Why.** `ELSE` is reserved in Snowflake and H2 accepts it as a column name. For DuckDB and Postgres,
  `RawSqlBoundary.translated` quotes keyword column names. For Snowflake nothing does.

### T3. CREATE SCHEMA switches the session's schema, out of the test's workspace

- **Statement** (the third setup send): `Drop schema if exists productSchema cascade; Create schema productSchema;`
  followed by `Create Table productSchema.ProductTable(...)`.
- **Behaviour.** In Snowflake, `CREATE SCHEMA` also makes the new schema the session's current schema; H2's does not.
  Replayed alone, the session's current schema moves from the test's own `LITE_WS_<uuid>` (made per test by
  `SnowflakeBackend.openWorkspace`, `core/src/test/java/com/legend/testbackend/SnowflakeBackend.java:51-58`) to
  `PRODUCTSCHEMA`. Every later unqualified `Create Table` then lands in one schema the whole account shares.
- **The isolation risk.** Two runs at once in the same account drop and recreate each other's tables. This happened
  once in this session: a one-test JVM beside a running pass. The pass's later failure, "Table 'TRADETABLE' does not
  exist", came from it. The same send replayed alone, and sends 1-4 replayed in order, all succeed. That pass was
  stopped and discarded. A workspace dropped at a test's end also no longer holds that test's tables, so shared
  schemas are left behind (cleaned up here, see `README.md`).
- **Not proved.** Whether T3 alone fails any test once T1 and T2 are fixed and the run is serial. It was never reached
  in a clean run.

## What a real fix needs (none of it done here)

1. **The setup text written by the product's dialects** (piece 3(a)), so no database gets legend-engine's H2 text as
   written, and no harness keeps a per-database translation.
2. **A bare-name rule per database:** Snowflake folds bare names to upper case and Postgres to lower case, while H2's
   setup assumed neither mattered. T1 is this rule meeting a quoted mixed-case name.
3. **Snowflake's CREATE SCHEMA handled so the session stays in its workspace.** For example, `USE SCHEMA <workspace>`
   after a setup's `CREATE SCHEMA`, or the setup's schemas made inside the workspace's namespace. Without it, tests in
   one account are not isolated.

## Seed cost (measured; the lever is recorded, not approved)

Every test re-sends its setup scripts before its query, and on Snowflake each script is a multi-statement round trip.

| Run (Snowflake, one JVM) | Tests | Time per test | Setup sends per test | SQL statements in them | Main thread waiting on Snowflake |
|---|---|---|---|---|---|
| Product setting, first 50 in corpus order | 50 | ~20 s | 2.9 | ~108 | 97% (JFR: 982 s of socket reads in ~1,010 s; 482 reads of ≥10 ms under `PlanRunner.sendStatement`, ~2.0 s each) |
| Product setting, start of the 413-test subset | 53 | ~27 s | 4.3 | ~154 | (not profiled separately) |
| Setting flipped locally (T1 passes), 5 covering tests | 5 | ~75 s | 8.6 | ~271 | ~9 s per setup send |

Before the first test, the system metamodel seed is 157 statements and 8.5 MB, about 25 s. "Seed once, copy per
package", the lever the DuckDB session found, would remove most of this. It is recorded here as a measured cost only.
