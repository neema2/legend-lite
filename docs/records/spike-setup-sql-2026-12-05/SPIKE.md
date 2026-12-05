# Spike: the corpus's H2 setup SQL on every database (2026-12-05)

A measurement with scratch code. **Nothing from it lands.** Branch `claude/spike-setup-sql-f4703r`, from `main` at
837c14a5. The orchestrator's brief: measure two designs for running legend-engine's H2-written setup SQL on the lane's
database, and judge neither in advance.

- **(A)** build 8 (`origin/claude/build-raw-sql-f4703r`, four commits): the harness's regular-expression adaptation
  (`compat.RawSqlBoundary`) moved unchanged into the product as `sql.dialect.H2Text`, applied by DuckDB's and Postgres's
  `raw`. Every other database gets the text as written.
- **(B)** each statement read into the product's own DDL/DML tree (`SqlDdl`, `SqlDml`) by a small reader of H2's
  grammar (`sql.dialect.H2Reader`, scratch), then written by the database's own dialect through its existing
  `render(SqlDdl)` and `render(SqlDml)`. No text rules.

## The answer in one table

Setup replay: the corpus's 119,847 captured setup statements (2,057 distinct) replayed in capture order on each
database, by each design, in lockstep with H2 (lite's H2 2.5.252 on legend-engine's session settings) running the
original text. After each test's statements, every table they made or filled is read on both sides and compared by
typed value. Snowflake: the distinct statements only, in one `LITE_WS_` workspace. ClickHouse: the first 60 tests in
capture order (a full replay ran past 11 minutes for one design).

"Tests whose setup ran" is an approximation (see "How tests were counted"): a corpus test is counted as blocked when
the setup segment it ran under had a statement that failed on that database and not on H2. "Rosters" and "corpus pass
time" are the real corpus lanes, run whole.

| Database | Design | Distinct statements handled (of 2,057) | Sends failed (of 119,847) | Tests whose setup ran (of 2,613) | Rosters unchanged | Corpus pass time |
|---|---|---|---|---|---|---|
| DuckDB (today: 85 s, 84 s) | A | 2,057 | 0 | 2,613 | yes | 84 s |
| DuckDB | B | 2,057 | 0 | 2,613 | **no: 1 test moves** (`ddl::dropAndCreateTable`) | 80 s |
| H2 (today: 52 s, 55 s) | A | 2,057 | 0 | 2,613 | yes | 54 s |
| H2 | B (as written on H2) | 2,057 | 0 | 2,613 | yes | 53 s |
| H2 | B, rendered on H2 too | 2,057 | 0 | 2,613 | yes | 54 s |
| SQLite | A | 1,878 | 19,758 | 150 | (no lane) | |
| SQLite | B | 2,057 | 28 | 2,598 | (no lane) | |
| Postgres | A | 2,033 | 34 | 2,548 (nanoseconds silently rounded in 2,413) | (not run) | |
| Postgres | B, TIMESTAMP(9) strict | 1,991 | 9,792 | 135 | (not run) | |
| Postgres | B, TIMESTAMP(9) as TIMESTAMP | 2,033 | 34 | 2,548 (rounded as A) | (not run) | |
| MariaDB | A | 1,865 | 18,522 | 84 | (no lane) | |
| MariaDB | B | 1,969 | 12,056 | 123 | (no lane) | |
| MySQL | A | 1,831 | 18,957 | 83 | (no lane) | |
| MySQL | B | 1,969 | 12,056 | 123 | (no lane) | |
| ClickHouse (first 60 tests) | A | 783 of 965 | 2,891 of 12,537 | 10 of 60 segments | (no lane) | |
| ClickHouse (first 60 tests) | B | 859 of 965 | 2,643 of 12,537 | 12 of 60 segments | (no lane) | |
| Snowflake (distinct only) | A | 1,636 | 421 of 2,121 | (distinct mode: not counted) | (no lane) | |
| Snowflake (distinct only) | B | 1,907 | 150 of 2,121 | (distinct mode: not counted) | (no lane) | |
| Snowflake (distinct, first 60 tests) | B + bare names folded to upper case | 963 of 965 (the other 2 fail on H2 too) | 2 of 977 | | | |

Snowflake's three failures, by design:

| Failure (the Snowflake record's T1-T3) | A | B | B + the bare-name fold |
|---|---|---|---|
| T1 mixed quoting: the product's DDL quotes a table or column, keeping its case; the raw text names it bare | **not cleared**: 414 distinct statements fail | **not cleared**: 126 fail (the table names now agree; columns written in another case than the store declares still fail) | **cleared**: 0 on the 965 statements of the first 60 tests (A failed 70 of them, B 47) |
| T2 a bare column name Snowflake reserves (`else INT`) | not cleared (1 CREATE, 4 inserts after it) | **cleared** | cleared |
| T3 CREATE SCHEMA moves the session out of its workspace | not cleared: 17 of 17 schema creations moved the session | **cleared** by a block the Snowflake dialect writes (17 of 17 stayed) | cleared |

## Recommendation

**Design B, with three decisions for the user** (below). The reasons, from the numbers:

1. **B handles at least as many statements as A on every database measured, and many more where A has no rules.**
   Equal on DuckDB, H2 and (with one decision) Postgres. More on SQLite (2,057 against 1,878), MariaDB and MySQL
   (1,969 against 1,865 and 1,831), ClickHouse (859 against 783 of 965) and Snowflake (1,907 against 1,636).
2. **What B still fails is the product's own DDL on that database**, which the product hits for its own tables too:
   `DROP SCHEMA ... CASCADE` on MariaDB, MySQL and ClickHouse; schemas on ClickHouse and SQLite; a name longer than
   MariaDB's 64 characters; Snowflake's and ClickHouse's case-sensitive names. Each is fixed once, in its dialect,
   for the product and the corpus together. What A fails needs a new text rule per database per feature: on
   Snowflake, a `raw` arm of its own with type and name lambdas (CLOB, keyword columns, bare names in Snowflake's case)
   and a new rule turning CREATE SCHEMA into the block below. (With decision 2's fold, A's bare names would agree with
   the product's on Snowflake too, since Snowflake folds unquoted text the same way; that was not measured, and A's T2,
   T3 and CLOB failures remain without the new rules.)
3. **The corpus lanes:** A keeps both rosters exactly. B keeps the H2 roster exactly, also when B writes the H2
   text through the H2 dialect (so B needs no "am I H2?" check), and moves one DuckDB test (below). Pass times
   do not differ beyond the noise: DuckDB 85 and 84 s today, A 84, B 80; H2 52 and 55 today, A 54, B 53, B on H2 54.
4. **The rules:** B writes no SQL text from SQL text. It adds one reader of H2's grammar to the dialect package and
   no hook, flag or "what am I" method. A puts 222 lines of regular expressions into the product's dialect package,
   with per-database lambdas, which grows with every database it is asked to serve.
5. **Cost:** B's reader is 586 lines of code (632 with comments) against A's 120 (222 with comments); both delete the
   harness's dialects (`HarnessText`, 106 lines), `RawSqlBoundary` (222) and the style's writers hook
   (`PlanStyle.Writers`).

### Decisions for the user

1. **H2's `TIMESTAMP(9)` (3 distinct CREATE statements, 974 sends, in `createTablesAndFillDb`'s `tradeTable`).** H2
   keeps nanoseconds. Read as the product's nanosecond column (`TIMESTAMP_NS`), Postgres, MariaDB and MySQL refuse
   it by name (register S181: a date-time finer than its column is refused, never cut or rounded), which blocks
   `createTablesAndFillDb` there: 2,478 tests on Postgres. Read as the database's own TIMESTAMP, those databases
   round `15:22:23.123456789` to `15:22:23.123457`, as A does today on Postgres without saying so (2,413 tests sit on
   a table whose rows differ from H2's).
2. **Snowflake's and ClickHouse's bare names.** Lite's Snowflake dialect writes every name quoted with its case kept,
   so a bare name is case-sensitive there. On H2, DuckDB and Postgres a bare name is not. The store declares
   `addressTable(ID, TYPE, ...)` and the setup writes `insert into addressTable (id, type, ...)`. Folding a bare name
   to upper case on Snowflake, as Snowflake and H2 do (decision D8 did this for Postgres, in lower case), cleared
   every remaining Snowflake failure in the 60-test sample. It changes the product's Snowflake SQL, so it is the
   user's ruling. ClickHouse has no case folding of its own (`No such column id in table addressTable`).
3. **The reads `executeInDb` sends (`SELECT`), outside the setup subset.** 6 distinct, 22 sends on the DuckDB lane,
   carried as a raw source inside a query (`SqlSource.RawSql`, rendered through `raw`). B leaves them as written. A
   rewrites an unaliased `count(*)` to `count(*) AS "COUNT(*)"`, H2's JDBC label, which `ddl::dropAndCreateTable`
   reads (`.value('COUNT(*)')`); DuckDB labels it `count_star()`. That is the one DuckDB roster move under B. The
   choices: leave it (the test fails, a register row), read SELECT into the query tree (a query reader, much larger),
   or keep this one alias rule in the reader.

## The inventory (task 1)

Captured from one full DuckDB corpus pass (`bazel run //spec:corpus_one -- duckdb`, 2,613 tests, 100 s) with scratch
code that appends every setup statement to a file: `SpikeCapture`, called at the two places raw text enters a plan
(`testplan.EffectPlanner`, an `executeInDb`; `setup.CsvSeed.Step.Sql.runOn`, a connection's setup SQL) and, for the
replay's state, the product's own DDL and rows written in H2's spelling (`EffectPlanner.ddl`, `CsvSeed.planned`). The
capture is `capture-duckdb.tsv.gz` (test, site, declared database, statement). A third place raw text enters, a
SELECT an `executeInDb` reads inside a query (`SqlSource.RawSql`, written through the same `raw`), was not captured; B's
corpus run found it (decision 3). `inventory.txt` is
`tools/inventory.py`'s output.

- **123,690 lines: 119,847 raw** (119,709 from `executeInDb`, 138 from connections' setup SQL), **3,843 written by the
  product** (its DDL from a store's declaration, its CSV rows). Every raw statement's connection declares H2.
- **428 of the 2,613 tests send setup**; a package's setup runs once, under the test running when it does.
- **2,057 distinct raw statements**, five kinds and nothing else:

| Kind | Distinct | Total |
|---|---|---|
| INSERT INTO ... VALUES | 1,484 | 80,195 |
| CREATE TABLE | 316 | 17,900 |
| DROP TABLE | 239 | 17,861 |
| CREATE SCHEMA | 10 | 1,951 |
| DROP SCHEMA | 8 | 1,940 |

  No ALTER, CREATE VIEW, UPDATE, DELETE, INSERT ... SELECT or CREATE ALIAS reaches the corpus's setup. (legend-engine's
  `.pure` sources hold a few, statically: 2 `create alias`, 7 `select`; none is sent by a corpus test that runs.)

- **H2-specific or notable features** (distinct / total):

| Feature | Distinct | Total |
|---|---|---|
| schema-qualified table | 160 | 17,816 |
| PRIMARY KEY | 53 | 445 |
| multi-row VALUES | 50 | 278 |
| NOT NULL | 39 | 307 |
| a quoted name | 35 | 2,448 |
| a bare column name a target database reserves | 3 (Snowflake, DuckDB, Postgres, ClickHouse) to 12 (MariaDB) | 1,446 to 1,458 |
| type FLOAT (H2: an 8-byte double) | 10 | 2,515 |
| typed DATE / TIMESTAMP literal | 6 | 13 |
| CREATE SCHEMA without IF NOT EXISTS | 4 | 1,931 |
| type TIMESTAMP(9) | 3 | 974 |
| type DOUBLE | 3 | 513 |
| CURRENT_TIMESTAMP() in VALUES | 2 | 18 |
| type CLOB | 1 | 5 |
| DROP SCHEMA x IF EXISTS (H2's word order) | 1 | 1 |

- **Column types used** (distinct CREATE statements): VARCHAR(n), INT, INTEGER, DATE, TIMESTAMP, BIGINT, FLOAT,
  TIMESTAMP(9), DOUBLE, CHAR(3), CLOB, BOOLEAN. **Values:** literals only (strings, numbers, NULL, TRUE/FALSE, typed
  DATE/TIMESTAMP), and `CURRENT_TIMESTAMP()` twice.
- **Names:** 249 bare table names in raw CREATEs, 203 of them mixed case. 72 tables made by the product's DDL are
  filled by a raw INSERT naming them bare.
- **Reads outside the setup:** `executeInDb` SELECTs, 6 distinct, 22 sends (seen on B's DuckDB lane, decision 3).

**Parser:** none in the build reads this, and no third-party SQL parser is in the build. The product's one SQL reader
is the SQL island's (`protocol.sql.SqlParser`, 1,776 lines: Postgres's grammar, a query or an INSERT, UPDATE or
DELETE, into `SqlAst` on the way to Pure); it refuses CREATE and DROP, and it reads toward Pure, not toward the
`SqlDdl`/`SqlDml` tree the dialects write. The
subset is small enough that a hand-written reader covers all of it: `H2Reader`, a tokenizer plus a recursive reader for
the five statement kinds, 632 lines with comments. It reads 2,057 of 2,057 distinct statements and every
product-written one.

## How each name and type maps (B)

- **Names.** H2's rule: a quoted name is its text, a bare one folds to upper case. The reader keeps each name's text
  and whether it was quoted (`NameQuoting`, `SqlDdl.Column.declaredQuoted`, `SqlDml.InsertValues.quotedColumns`), the
  same facts a store declaration carries. The dialect then writes it as it writes a store's name: `storedName` (a
  declared-quoted name delimited, case kept; a bare one by `physicalName`). So the setup and the product's queries name
  one table by construction: DuckDB writes a bare name bare (case-insensitive), Postgres folds it to lower case (D8),
  Snowflake quotes it with its case kept (decision 2 above), SQLite writes `schema.table` as one quoted name.
- **Keywords as names** are quoted by each dialect's own reserved-word list (`ident`), so T2 needs nothing new.
- **Types** map to the store's declared vocabulary (`SqlDdl.ColumnType`): INT and INTEGER to INTEGER; FLOAT, FLOAT8,
  DOUBLE to DOUBLE (H2's FLOAT is a double; FLOAT(n<=24) to REAL); BIT and BOOLEAN to BIT; TIMESTAMP(p>6) to
  TIMESTAMP_NS (or TIMESTAMP, decision 1); CLOB to VARCHAR; VARCHAR(n), CHAR(n) and DECIMAL(p,s) sized as written.
- **Values** keep their own token's type (an integer, a decimal, a string, NULL, a boolean, a typed date): the database
  casts each into its column, as H2 does. `CURRENT_TIMESTAMP()` is `SqlFn.NOW`.

## The failures, database by database

Every count below is from `replay/<database>-<design>/summary.txt` (each kind with one example, the statement, what the
design wrote and the database's error). Kinds marked "[ref failed too]" also failed on H2 and are not the design's.

**DuckDB.** A and B: every statement runs. Both leave one cell different from H2 in 2,450 tests' tables:
`PersonNameParameter.lastNameFirst` is VARCHAR and filled with `true`; H2 stores `'TRUE'`, DuckDB `'true'` (an
implicit cast each database spells its own way). Both designs: one test's table holds `CURRENT_TIMESTAMP()`, compared
by row count. B with TIMESTAMP(9) read as TIMESTAMP loses nanoseconds DuckDB keeps (A and strict B keep them).

**H2.** A, B and B rendered through H2's dialect: every table equal in all 428 segments.

**SQLite.** A: 19,758 sends fail: SQLite has no schemas (`Drop schema ...`, `unknown database productSchema`, then
every `productSchema.X`). B: 28 fail. 26 are `table "base_view.SalesTable" already exists`: the setup drops the schema
with CASCADE and creates the table again, and lite's SQLite dialect (schemas as name prefixes) drops nothing for a
DROP SCHEMA. 2 follow from it (a duplicate key). Rows: SQLite keeps `'2015-8-15 00:00:00'` as text where H2 parses a
date-time (31 tests' tables), and stores `true` as 1 in a text column.

**Postgres.** A: 34 sends fail. 24 are `Currency.VALUE`: the store declares the column quoted, `"VALUE"`; the setup
writes it bare, `Value`, which H2 folds to `VALUE` and Postgres to `value`. 10 are `0`/`1` into a BOOLEAN column, which
Postgres refuses. Both are the same in B. A's `TIMESTAMP(9)` is sent as written: Postgres keeps 6 digits and rounds the
value without an error (2,413 tests' tables differ from H2's). B strict refuses the column by name (974 writes), so
`tradeTable` is never made and 9,758 inserts fail.

**MariaDB and MySQL** (the dialect's session statements sent first, as a plan's run does: `ANSI_QUOTES` and the rest).
A, on MariaDB: `Drop schema ... cascade` refused (3,509 syntax errors), CREATE SCHEMA of a schema already there (1,927),
`TIMESTAMP(9)` (974: "Maximum is 6"), a 68-character table name (285: the limit is 64), and H2's `TIMESTAMP` sent as
written, which is MariaDB's 1970-2038 TIMESTAMP, so `'9999-12-31 00:00:00'` and `'1900-01-01 00:00:00'` are refused
(about 400; on MySQL 1,739 plus 114 overflows); then the inserts into the tables never made. B: the product's own DDL
`Drop schema if exists "x" cascade` is refused (1,940: there is no CASCADE there), the same 68-character name (285),
`TIMESTAMP_NS` refused by name (974), a 3,072-byte key limit on the product's own table (2). B's TIMESTAMP is the
dialect's date-time type, so no date-time value is refused. Every B failure is the product's MariaDB DDL, which the
product also sends for its own tables (`dropAndCreateSchemaInDb`).

**ClickHouse** (first 60 tests). A: no schemas (`Drop schema`, `Create schema` are not ClickHouse syntax), a non-ISO
date-time literal ClickHouse will not parse (251), and case-sensitive columns (`No such column id`). B: the product's
`Create Schema` and `Drop schema` are not ClickHouse syntax (412: ClickHouse has databases), and the same
case-sensitive columns.

**Snowflake** (distinct statements, one workspace). A: 414 T1, 5 T2, 1 CLOB, 1 H2-order DROP SCHEMA; 17 of 17 new
schemas moved the session. B: 126 T1 (the column-case variant; the table names agree); no T2; T3 cleared. B plus the
upper-case fold: 963 of 965 on the first 60 tests, the 2 others failing on H2 too.

## What keeps a Snowflake session in its workspace (T3), probed

`SnowflakeSchemaProbe`, each probe in a fresh `LITE_WS_` workspace, every schema it made named `LITE_SPIKE_<run>_<n>`
and dropped at the end:

| Probe | Session after |
|---|---|
| a. `CREATE SCHEMA x` | moved to x |
| b. `CREATE SCHEMA IF NOT EXISTS x`, x already there | stayed |
| c. `CREATE SCHEMA db.x`, qualified by the database | moved |
| d. `CREATE SCHEMA` inside an anonymous block | moved |
| e. a block: `DECLARE s VARCHAR DEFAULT CURRENT_SCHEMA(); BEGIN CREATE SCHEMA IF NOT EXISTS x; EXECUTE IMMEDIATE 'USE SCHEMA "' \|\| :s \|\| '"'; END;` | **stayed** |
| f. `SET v = '<workspace>'`, CREATE SCHEMA, `USE SCHEMA IDENTIFIER($v)` | stayed (needs the workspace's name) |
| g. CREATE SCHEMA, then a bare CREATE TABLE | the table lands in the new schema |
| h. DROP SCHEMA of the current schema | current schema becomes null |
| `SHOW PARAMETERS LIKE '%SCHEMA%' IN SESSION` | no parameter turns the switch off |

Probe e is one statement the dialect can write knowing nothing of the workspace. B's Snowflake dialect writes
`CreateSchema` that way (scratch, `Snowflake.render(SqlDdl)`, 8 lines); in the distinct replay 17 of 17 creations
stayed in the workspace. A has no tree to hang it on: it would need a Snowflake text rule for CREATE SCHEMA.

## The corpus lanes (task 3)

| Run | Code | DuckDB pass | H2 pass |
|---|---|---|---|
| baseline | `12c16a57` (main + the capture, off unless `SPIKE_CAPTURE` is set) | 2,282 / 276 / 5, rosters pass | 2,153 / 411 / 5, rosters pass |
| A | `main` + build 8's four commits cherry-picked (local branch `spike-a-tmp`, not pushed: the brief allows one branch) | 2,282 / 276 / 5, rosters pass | 2,153 / 411 / 5, rosters pass |
| B | `8645f1ab` | 2,281 / 277 / 5, `update_rcorpus_duckdb_0_test` FAILS: + `ddl::dropAndCreateTable` | 2,153 / 411 / 5, rosters pass |
| B rendered on H2 too | `d1da8479` (`-Dspike.b.h2=true`; the timing round ran `4e3532b7`, which adds only an off-by-default Snowflake switch) | | 2,153 / 411 / 5, rosters pass |

(pass / fail / skipped. B printed 22 `[spike-B] unread` lines on DuckDB, all SELECT reads, decision 3; none on H2.)

**Timing** (`tools/timing.sh`: each lane alone, nothing else running, the pass made to run again; the pass's own
"in N s", 2,613 tests, 4 cores; the baseline first and last for the noise):

| Run | DuckDB pass | H2 pass |
|---|---|---|
| baseline, first | 85 s | 52 s |
| A | 84 s | 54 s |
| B | 80 s | 53 s |
| B rendered on H2 too | | 54 s |
| baseline, last | 84 s | 55 s |

Reading every setup statement into the tree and writing it again costs nothing measurable: about 120,000 statements a
DuckDB pass, against the 3-second spread of the baseline's own two runs. (The first runs of each, taken while the
replays ran, gave 96-99 s and 59-77 s: contention, not the designs.)

## What each design costs the product (task 5)

| | A (build 8) | B (this spike) |
|---|---|---|
| Lines added to the product | `sql.dialect.H2Text`, 222 (120 code): regular expressions; `DuckDb.raw`, `Postgres.raw` overrides with their lambdas, about 30 | `sql.dialect.H2Reader`, 632 (586 code): a tokenizer and a reader; `AnsiSqlRenderer.raw`, about 12; per-dialect DDL arms where a database needs one (Snowflake's CREATE SCHEMA, 8 here) |
| Where | the dialect package, two dialects | the dialect package; every dialect, through the base class |
| Names a database outside a dialect | no (`H2Text` names H2, the text's language) | no (`raw` reads text whose connection declares H2: the text's language, data) |
| New hook or flag | none; `raw` stays a spelling arm | none, if B writes H2 text through H2's dialect too (measured: H2's roster unchanged). The scratch `raw` keeps text as written on H2 with a `product()` comparison, a "what am I" check: not needed |
| Databases served | DuckDB, Postgres; every other database as written | every dialect; the misses are the dialect's own DDL gaps |
| Text rewriting in the product | yes, 13 patterns | none |
| Harness deviations deleted | item 15 (moved into the product, not deleted) | item 15 |
| Deleted from main code | `HarnessText` (106), `RawSqlBoundary` (moved), `PlanStyle.Writers`, `PRODUCTS`, `withWriters` | the same, and `RawSqlBoundary` deleted, not moved |
| Not touched by either | the referee mirror's second DDL rendering (`EffectPlanner.ddl` writes each product DDL in H2's spelling for the replay referee, item 4.2); the referee's own row comparison | the same |

Build 8's own measure of A: 12 main files, +112 / -235 lines of main code (`git diff --shortstat origin/main --
'*/src/main/*'` on the cherry-picked branch), 40 test files changed (guards re-homed).

## PlanStyle, build 8's part 2 (task 6, read only)

On `main`, `com.legend.database.PlanStyle` is `record PlanStyle(List<Setting> settings, String
objectReferenceConnection, Writers writers)`: 76 lines, 75 references in 20 main files. `Writers` is the one hook in
it, a function from a database and its settings to a new dialect, there only so the harness can hand in its own DuckDB
and Postgres (`HarnessText.HARNESS_CONNECTION = PureText.EDGE_CONNECTION.withWriters(HarnessText::writer)`).

- **Either design deletes `Writers`, `PRODUCTS` and `withWriters`** (build 8's part 1 already does; with B the
  harness's writer has nothing left to do either). What remains is `record PlanStyle(List<Setting> settings, String
  objectReferenceConnection)`: 14 code lines, 63 references in 24 main files after build 8. Both fields are connection
  data the user ruled (legend-engine's H2 session settings; the connection a reference names).
- **Part 2 is then a rename-and-fold, not a deletion of behaviour:** the record is connection data, and "style" is the
  last trace of the per-door styles build 4 removed. Neither design removes more of it than the other.

## How tests were counted

`tools/unblocked.py`: each corpus test, in run order (`corpus2-elapsed.txt` of the capture pass), takes the setup
segment it ran under: the latest segment captured at or before it in its own package, else the latest before it in
the run. It is blocked when that segment had a statement that failed on the database and not on H2; its tables differ
when a table that segment made or filled holds other typed values than H2's. It is a proxy: a test may read none of the
failed tables, or tables of an earlier package. The rosters are the real answer, for DuckDB and H2 only.

**Comparison by typed value:** each cell read through JDBC and turned into the value its declared column type (from the
setup's own CREATE) means: an integer's and a decimal's number, a float's double, a bit's boolean, a date's and a
date-time's ISO value (trailing zero digits of a second dropped), text as text. Rows compared as multisets.

## How to re-run

Setup, once: `export PATH=/root/.local/bin:$PATH; tools/cloud-distdir.sh //spec:corpus_duckdb //spec:corpus_h2
//spec:corpus_one //spec:corpus_on_postgres`.

1. The capture: `bazel run --script_path=/tmp/corpus_one.sh //spec:corpus_one`, then
   `SPIKE_CAPTURE=/tmp/capture.tsv bash /tmp/corpus_one.sh duckdb` (`capture-duckdb.tsv.gz` here is ours).
2. The replay binary: `bazel build //pct:spike_setup_replay`; copy `bazel-bin/pct/spike_setup_replay` and its
   `.runfiles` (`cp -rL`) to a directory the unprivileged user can read (the embedded servers refuse root).
3. Each database and design: `tools/run_replays.sh` (`DESIGNS`, `SUFFIX`, `SPIKE_FLAGS` as in `tools/round.sh`):
   `spike_setup_replay <capture> <out dir> <DuckDB|H2|SQLite|Postgres|MariaDB|MySQL|ClickHouse> <A|B|B-H2> [max tests]`,
   run as the unprivileged user with `TEST_TMPDIR` set. `-Dspike.ts9=plain` reads `TIMESTAMP(9)` as TIMESTAMP.
4. Snowflake: `tools/cloud-lane-credentials.sh snowflake`; `export LEGENDLITE_PCT_CLOUD_PROPERTIES=$HOME/.legendlite/
   cloud-pct.properties`; `tools/run_snowflake.sh` (`<capture> <out> Snowflake <A|B> - distinct`, with
   `-Dspike.nocompare=true`); the probe: `spike_setup_replay probe`; the upper-case fold: `-Dspike.snowflake.upper=true`
   and `60` as the max tests.
5. The corpus lanes: `tools/run_corpus.sh <label> duckdb h2` at each commit (`tools/timing.sh` runs the round). The
   pass is a cached build action: its outputs are removed and the disk cache refused (`--disk_cache=`) so it runs again.
6. Tests-unblocked: `python3 tools/unblocked.py runs/capture-duckdb/corpus2-elapsed.txt <(zcat replay/<run>/tests.tsv.gz)`; Snowflake's classes:
   `python3 tools/snowflake_classify.py <capture> replay/Snowflake-<d>/statements.tsv tools/reserved.json`.

Files here: `inventory.txt`; `capture-duckdb.tsv.gz` (the replay's input); `replay/<database>-<design>/` with
`summary.txt` (counts, then each failure kind with one statement, what the design wrote and the error; ClickHouse's
gzipped, its first 60 lines in `summary-head.txt`), `tests.tsv.gz` (each setup segment: ok, setup-failed and the first
failure, or rows-differ and which table) and `statements.tsv.gz` (each distinct statement: its outcome, the H2 text,
what the design wrote); `runs/<label>/` (each corpus lane's commit, Bazel log, fail roster, and its pass line and
`[spike-B]` lines extracted from the pass log; `runs/capture-duckdb/corpus2-elapsed.txt`, the run order);
`snowflake/` (the probe, both runs' and the sample's output, the failure classes, the schemas after); `tools/`.

**Not run:** the corpus on Postgres (`//spec:corpus_on_postgres`) under A and B. The setup replay answers the setup
question there; the lane would also judge every query, and B strict would fail `createTablesAndFillDb` by decision 1
before any query ran.

## Snowflake account cleanup

Snowflake time used: about 32 minutes (A 11.2, B 13.2, the sample 6.4, the probe about 1).

- Every replay opened one workspace (`SnowflakeBackend.openWorkspace`, `LITE_WS_<uuid>`), dropped on close.
- Each replay listed the database's schemas before it started (20) and, at the end, dropped only the schemas that
  were not there before and were not its workspace: A dropped 17 (`BASE_VIEW`, `CONCATENATE`, `ENTITY`,
  `LegendCalendarSchema`, `OLAP`, `PRODUCTSCHEMA`, `SCHEMAA`, `SCHEMAB`, `SIMPLE`, `TEST_SCHEMA`, `TRADE`,
  `USER_VIEW_AGG`, `USER_VIEW_MULTI_AGG`, `fetchDbMetaDatatestSchema1`, `fetchDbMetaDatatestSchema2`,
  `productSchema`, `schemaB`), B 14, the sample 7.
- The probe dropped its 8 `LITE_SPIKE_25318DBE_<n>` schemas.
- **Checked afterwards** (`SHOW SCHEMAS`, `snowflake/snowflake-schemas-after.txt`): no schema created on 2026-12-05
  remains but `INFORMATION_SCHEMA`. The two `LITE_WS_` schemas of 2026-11-27 and every older schema are not this
  session's and were left alone. (Each run's "20 schemas before" counted its own workspace, made before the listing.)
