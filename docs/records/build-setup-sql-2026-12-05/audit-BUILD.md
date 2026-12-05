# Setup SQL (piece 3(a), step 2b): the independent audit of the build

2026-12-05. Auditor: an independent subagent given the diff and the rules, not the author's conclusion.
Subject: `origin/claude/build-setup-sql-f4703r` at `b8279aec` against `main` at `837c14a5`. Committed code only: the
S181 experiment diff in the worker's tree was excluded.

**Verdict: land after fixes.** M2, S1 and S2 are fixed and the SQLite and Snowflake lanes are run. M1 and M3 need the
user's rulings (the form of item 7, the COUNT(*) label row and the roster, the contract pin).

## Numbers

- Main code: 22 files, +1,376/-467. That includes the reader (+667), `ForeignSql` (+99) and the replay tool (+454).
  `HarnessText` (-106) and `RawSqlBoundary` (-222) are deleted.
- `CoreContractLedgerTest`: 1,368 -> 1,399 (+31), doors 253 -> 254 (+1). The pin is not moved, so
  `//compatibility/test-runner:guardrails` fails as the branch would land.
- One-seam ledger (the old measure): hook types 25 -> 22, calls from outside 216 -> 95, "what am I" methods 18 -> 6.
  This is real deletion.
- DuckDB corpus: 1 test goes from pass to fail, so the roster test fails. The committed fail roster differs from main's
  by exactly that one test (the COUNT(*) label).
- H2 corpus: unchanged.
- `//spec:corpus_on_postgres` (manual, no roster): 622 -> 0 passes as committed (M1).

## Checks

1. **Routing is by data. PASS for setup, NOTE for reads.**
   - `ForeignSql.java:43-57` routes by data only: `writtenFor.equals(target.name())`, then `READ="H2"` (an input
     language), else a refusal by name. There is no try/catch fallback.
   - Setup steps are converted before they are planned (`TestKinds.java:429`). PlanMaker's targets always equal the
     declared type (`Compiler.executesOn` gives `Declared(type)`), so no `Step.Sql` reaches a foreign database.
   - The one path that still sends unread H2 text to another database is a raw read: `SqlSource.RawSql` is appended as
     written (`AnsiSqlRenderer.java:678`). This follows B4(ii)/S447 and the spike audit's recommendation 3, but S471 is
     not yet ruled. `RawSql.writtenFor` is now read by no renderer, so a read written in another language is not
     refused the way a setup statement is.
   - No flag or hook was found.
2. **The reader is complete or refuses. PARTIAL.**
   - The reader is target-independent.
   - It refuses by name: DROP without IF EXISTS, DROP SCHEMA without CASCADE, CREATE TABLE IF NOT EXISTS, TIME
     columns, TIMESTAMP(p<6) and column options.
   - Partial reads remain (S1).
3. **The dialects' new arms. PARTIAL.**
   - The new arms are clean: MariaDB's drop, Snowflake's createSchema, SQLite's refusal, the exhaustive `isoCheck`.
     None has a `default ->` and none reads the edition.
   - The LongRowsFramesAsRanges fix is correct: `above()` makes a column of the subselect's alias DERIVED.
   - The Snowflake fold is not D8's exact shape (M2). Its own javadoc (`Snowflake.java:316`) says a CTE name stays as
     written, while `cteName` (`:359`) folds it.
4. **The deletions. PASS.**
   - `HarnessText`, `RawSqlBoundary`, `SqlDialect.raw`, `AnsiSqlRenderer.raw` and
     `PlanStyle.Writers`/`PRODUCTS`/`withWriters` are gone, and no regex translator remains in main code.
   - `RawSqlLedgerTest`'s pattern catches the old names.
   - The new `ArchitectureTest.noDialectIsExtendedOutsideItsPackage` has a bite test.
5. **The replay tool. PASS with blind spots.**
   - The comparison is by typed value, and every difference it reports is real.
   - Three blind spots:
     - Tables filled with `now()` are called equal on their row count alone (`SetupReplay.java:324`); 2 capture
       statements.
     - REAL is compared by `floatValue` (`:375`), which would hide a double stored in a REAL column. The capture has
       no REAL column.
     - The product's own statements are rebuilt from their H2 spelling, not taken from what the product sends.
   - Nothing reported clean is actually different in the committed outputs.
6. **The contract and the seams. PASS, with a note.**
   - The +31 is mostly inherent to design B: the test runner authors the core's tree, and a core "tree from parts"
     entry would only move the reach.
   - About 5 could go honestly:
     - the four `SqlDdl.Column` accessors (`SetupTextReader.java:373`), by setting key flags before the columns are
       built;
     - `Scalar.TIME`, which goes with S1.
   - The one-seam fall is real: `HarnessText`'s DuckDb and Postgres were the only dialect implementations outside the
     dialects' package. The 120 calls to `SqlDialect`/`AnsiSqlRenderer` are reclassified, not removed.
7. **The one moved test. PASS.**
   - On main, `RawSqlBoundary`'s regex aliased `count(*)` to "COUNT(*)" in reads (main `RawSqlBoundary.java:113-114`,
     through `raw()` on `RawSql`). The build sends the text as written.
   - Main's `H2VERSION()` and `CURRENT_TIMESTAMP()` rewrites of reads are gone too, and no other roster line moves.

## MUST-FIX

- **M1. S181 and the user's item 7.**
  - Part 3 reads H2's `TIMESTAMP(9)` as `TIMESTAMP_NS` (`SetupTextReader.java:479-486`). The Postgres, MariaDB and
    MySQL dialects then refuse the column's declaration in every edition.
  - That contradicts the user's ruling for legend-engine's edition (send the value whole), which is the edition the
    corpus runs in. It also contradicts the correction that S181 rules on values, not declarations.
  - It zeroes the Postgres corpus (622 -> 0) and stops MariaDB and MySQL setups at `createTablesAndFillDb`.
  - Build the ruled form, or land this only on the user's explicit word.
- **M2. The Snowflake fold misses D8 in `SelectMerge` and `SelectLayers`.**
  - `Snowflake.java:232-233` still passes `identity` as `bareLabel`, where Postgres passes `toLowerCase`
    (`Postgres.java:330-331`) and H2 passes `toUpperCase` (`H2.java:166,168`).
  - With the fold, a bare stored column `id` is written `ID`. `SelectMerge.namedAs` (`SelectMerge.java:245`) still
    treats it as labelled `id` and drops the alias. Where the projection has no declared output, the label becomes
    `ID` and an outer `"id"` misses. That is the same class of bug as the LongRowsFramesAsRanges miss.
  - Pass `toUpperCase` in both. The upper-case fold will also expose places where a stored column above a subselect
    keeps its store origin, which Postgres's lower-case fold hides for lower-case names. The Snowflake lanes must
    judge it.
- **M3. The branch lands red without rulings.** The `CoreContractLedger` pin (+31/+1), and the DuckDB roster with the
  label row, need the user's word before any landing.

## SHOULD-FIX

- **S1. Partial reads in the reader.**
  - A CAST's precision is read and dropped (`SetupTextReader.java:648-652`): `TIMESTAMP(9)`, `VARCHAR(n)`, `FLOAT(n)`.
  - `TIMESTAMP '...'` literals and CASTs are written as a microsecond cast (`:613-622`). A value of 7 to 9 fraction
    digits is cut on DuckDB even into a `TIMESTAMP_NS` column, which bypasses the S181 refusal for literals.
  - `CAST AS TIME` is accepted (`:640`), although TIME columns and literals are refused for the fraction reason.
  - `TIMESTAMP(7|8)` is widened to 9 digits (`:481`), and `GLOBAL TEMPORARY` is read as local (`:272-276`).
  - None of these occurs in the corpus capture; refuse them all.
- **S2. The referee no longer gets the author's text for seeds.**
  - `RefereeCopy.of` now receives the steps after `ForeignSql` (`TestKinds.java:429-433`).
  - So on non-H2 lanes the referee replays lite's H2 rendering of a connection's setup SQL, against `RefereeCopy`'s
    own contract.
  - Pass it the original steps; the step counts match either way.
- **S3. Product DDL changes whose lanes are still owed.**
  - SQLite's `isoCheck` (`SQLite.java:3407`) adds a CHECK to every SQLite date and date-time column. The CHECK
    requires seconds and a space, so a minute-precision DateTime, or a date-time stored in a DATE column, is now
    refused. Run `//pct:pct_sqlite`; BUILD.md lists only DuckDB PCT and channel B.
  - Snowflake's CREATE SCHEMA block also applies to the product's own schemas (`CsvSeed.java:181`, `Ddl.java:103`),
    so its lanes are owed there too.

## NOTE

- An executeInDb statement declared for H2 and outside the 5 kinds (UPDATE, ALTER) is now refused on non-H2 plans at
  every door, lite's included. Main sent it as written. This is right by invariant 4, but the user is told.
- StarExcept names are written as given and never folded (`AnsiSqlRenderer.starExceptName`, `Pivots.java:61`). Check
  them on the Snowflake lane.
- Snowflake's CREATE SCHEMA block leaves the session in the new schema when `CURRENT_SCHEMA()` was null.
- Guard rows grew without the user's word, each with a dated justification:
  - `SystemSqlTextRatchetTest` gains a `SetupTextReader` row of 3 (a net +3, since `RawSqlBoundary` was exempt);
  - `SystemJavaEvalLedgerTest` and `SystemDatabaseOwners` rows replace the deleted ones.
- A `NumberFormatException` escapes unnamed on a malformed number or size (`SetupTextReader.java:431, 591`). The
  statement is not sent, but it is not refused by name either.
- `ForeignSql.tree` returns `Object` and dispatches with `default ->` (`ForeignSql.java:84, 96`). A sealed result type
  would let javac check it.
- `SetupReplay` calls `SetupTextReader.read` directly (`:113`) from `//pct`, outside the reach of
  `theReaderOfSetupTextIsTheTestPlannersAlone`.

## What the orchestrator did with it

- **M1** was already in hand. On the user's item 7 (`RULINGS.md`), the worker is building the engine form: the
  value is sent whole and the database holds it as it does. Lite and legend-pure's edition refuse a cut value, never
  a declaration.
- **M2, S1, S2 and the notes** were sent to the worker as fixes:
  - `ForeignSql`'s sealed result;
  - the `NumberFormatException` refusal by name;
  - a raw read written for neither the target nor H2 refused by name;
  - the five honest contract reductions;
  - the replay tool's `now()` and REAL blind spots named in its output.
- **S3:** the SQLite lanes, and the Snowflake lanes last, run on the final commit.
- **M3** goes to the user once the fixes are in, with the final contract number.
