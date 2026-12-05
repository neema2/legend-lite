# The setup-SQL build (design B), 2026-12-05

Branch `claude/build-setup-sql-f4703r`, from main `837c14a5`, one commit per part. It builds design B of the spike
(`docs/records/spike-setup-sql-2026-12-05/SPIKE.md` on `claude/spike-setup-sql-f4703r`) as its audit
(`audit-SPIKE.md` on `claude/c07-wip-z7trsb`, `666730a8`) asked. A raw statement written for H2 is read into the
product's DDL/DML tree in the test planner, and each database's own dialect writes it. Nothing is translated by regex,
and nothing falls back to the text as written.

## The numbers

| Measure | main `837c14a5` | this build | Moved |
|---|---|---|---|
| `//spec:corpus_duckdb`: pass / fail / skipped of 2,613 | 2,282 / 276 / 5 | 2,281 / 277 / 5 | **1 test, pass to fail: `ddl::dropAndCreateTable`** (case 1 below); the roster test `update_rcorpus_duckdb_0_test` fails on that line alone; the roster is not moved |
| `//spec:corpus_h2` | 2,153 / 411 / 5, rosters | the same, every roster byte-identical | none |
| `//spec:corpus_on_postgres` (measured only, no roster) | **does not finish**: `OutOfMemoryError` in Postgres's list rendering (`Postgres.listTransform` -> `unnest`), one statement's text past Java's largest array (`Required array length 2147483642 + 74`) at 4 GB and again at 9 GB, before any verdict is printed (a host assert's side, `JudgePlans.rowsPlan`). Last recorded whole run: 1,883 / 716 / 14 on main `86bbe71e` (docs/GATES.md) | 0 / 2,613 / 0: every test's package setup refuses H2's `TIMESTAMP(9)` (S181, part 3), so no test reaches the statement that overflows | every test that passed on Postgres now fails at setup (part 3's cost) |
| `//core:core_tests` | green | 23 of 23 pass | none |
| `//pct:pct_duckdb` (5 suites), `//pct:pct_channel_b` (every suite, ledgers, guards) | green | all pass | none |
| `//core:guardrails`, `//test-runner:guardrails` | green | green | none |
| `//compatibility/test-runner:guardrails` | green | **one failure: `CoreContractLedgerTest`**, count 9 = 1,399 against its pin 1,368 (+31), count 5's doors = 254 against 253 (+1). **The pin is reported, not moved** (case 2 below) | everything else green, `OneSeamLedgerTest` included |
| The one-seam ledger (`OneSeamLedgerTest`, the old measure: hook types and their calls from outside the hook's place; what-am-I methods) | 25 hook types, 216 calls; 18 what-am-I | **22 hook types, 95 calls; 6 what-am-I** | down: `PlanStyle$Writers` (1, honestly 7), `AnsiSqlRenderer` (10), `SqlDialect` (110) and twelve dialect capability questions are no longer hooks, because the harness's dialect subclasses (`compat.HarnessText`) are deleted |
| Main code (`*/src/main`, the replay tool included) | | 22 files, **+1,376 / -467** | the reader +667, `ForeignSql` +99, the replay tool +454; `RawSqlBoundary` -222, `HarnessText` -106, `PlanStyle` +15/-43 |
| Tests, guards and BUILD files | | 51 files, +586 / -599 | |

Replay counts per database before (the spike's B) and after (this build). The replay sends the corpus's 119,847
captured setup statements (2,057 distinct) as the test planner writes them, and compares every table a test touched
with H2's by typed value. The after column uses a stricter comparison than the spike's: a statement counts by its
worst outcome over every send, every touched table is compared, and tables of segments whose setup partly failed are
included.

| Database | Spike's B: distinct handled / sends failed / tests whose setup ran (approx.) | This build: distinct OK / refused / failed | Sends refused / failed | Segments (of 428) clean / stored the same | Tests whose setup ran clean (approx., of 2,613) |
|---|---|---|---|---|---|
| H2 | 2,057 / 0 / 2,613 | 2,057 / 0 / 0 | 0 / 0 | 428 / 428 | 2,613 |
| DuckDB | 2,057 / 0 / 2,613 | 2,057 / 0 / 0 | 0 / 0 | 428 / 89 (only `PERSONNAMEPARAMETER`, below) | 2,613 (2,450 of them with that one cell) |
| SQLite | 2,057 / 28 / 2,598 | 1,815 / 8 / 234 | 1,940 / 2,941 | 78 / 78 | 122 |
| Postgres | 1,991 / 9,792 / 135 | 1,991 / 3 / 63 | 974 / 9,792 | 85 / 85 | 135 |
| MariaDB | 1,969 / 12,056 / 123 | 1,976 / 3 / 78 | 974 / 10,088 | 77 / 77 | 123 |
| MySQL | 1,969 / 12,056 / 123 | 1,976 / 3 / 78 | 974 / 10,088 | 77 / 77 | 123 |
| ClickHouse (first 60 tests) | 859 of 965 / 2,643 of 12,537 / 12 of 60 | 859 / 0 / 106 of 965 | 0 / 2,643 | 12 / 10 of 60 | (not counted) |

MariaDB and MySQL are shown after part 4b. It took the failed sends from 13,983 to 10,088, and no table outlives
its schema's drop any more. It made no segment clean, because those segments stop first at the `TIMESTAMP(9)`
refusal (part 3).

The fall on SQLite is part 4 at work, not a regression. The spike's B stored SQLite's dates as whatever text was
written, and its `DROP SCHEMA` sent nothing and reported success. Both now stop by name (below).

## Part 1: no fallback, and routing by where the statement stands (the audit's M1)

The catch that ran unread text as written is gone. So are `SqlDialect.raw` and `AnsiSqlRenderer.raw` (part 6). A
test's raw setup statement goes through `testplan.ForeignSql`, which compares two pieces of data:

- **`writtenFor`**: the database the statement's connection declares (decision D2; connection data the plan already
  holds).
- **The target**: the database the body's plan runs on (`program.target().database().type()`, plan data).

The routes:

1. **The two are equal:** the statement is sent as written. This is B4 (ii).
2. **`writtenFor` is H2, the one language read here (`ForeignSql.READ`), and the target is another database:** the
   statement is read into `SqlDdl`/`SqlDml` (`SetupTextReader`) and written by the target's dialect.
3. **Anything else:** refused by name (`NotImplementedException`). This covers text in another language for another
   database, and a statement the reader does not read (its reason is named, then the statement).

**What B4 (ii) rules, exactly.** It is the javadoc of the deleted `SqlDialect.raw` on main:

> A raw statement as this session runs it: AS WRITTEN, on every database (Phase 6's B4 (ii), 2026-11-17, ruled by the
> orchestrator under the user's "match engine": legend-engine sends executeInDb's text untranslated -- legend-pure
> 5.99.0's interpreted ExecuteInDb.java:127 takes the text and :191 runs statement.execute(sql); legend-engine
> 4.145.0's relationalExtension.pure:31-33 hands it there).

So it rules that legend-engine's `executeInDb` text is sent untranslated, as legend-pure's interpreter runs it. It
does not rule what happens when that text meets a database it was not written for. On main, that case was the
harness's (`compat.HarnessText` translated H2's text for DuckDB and Postgres "the product and the edge never"). Piece
3 of the one-edition close-out ("okay") gives it to the target's writer: "declared by executeInDb and by a
connection's setup SQL, adapted by the target database's SQL writer, the planner only carrying". This build keeps B4
(ii) whole where it applies: text written for the database it runs on is sent byte for byte. It replaces only the
harness's translation with the reader and the dialect.

**No "am I H2".** `ForeignSql` asks no door, no style, no edition and no session what it is. Its one comparison is
`writtenFor.equals(target.name())`: connection data against plan data. Its one constant, `READ = "H2"`, names the
language `SetupTextReader` reads (an input language, registered as such with `SystemDatabaseOwners`, `INPUT_LANGUAGE
H2`). It is not the asker's identity. `OneSeamLedgerTest` finds no new hook or what-am-I method: hook types went from
25 to 22, and what-am-I methods from 18 to 6.

**The six `executeInDb` SELECT reads** (`SqlSource.RawSql`, an `executeInDb` whose rows the body reads) are queries,
not setup. They are sent as written on every database (B4 (ii)), and their labels are each database's own (S447: a
label is the statement's own; lite never promises upstream's SQL text, CP-4). One of them moves a test.

### Case 1, for the user to rule: `meta::relational::tests::ddl::dropAndCreateTable` on DuckDB

- Source: `testDdlGeneration.pure:54`, `executeInDb('select count(*) from bar_t', $c)`, then `.value('COUNT(*)')`.
- Upstream (legend-engine on H2): H2 labels the column `COUNT(*)`, and the test passes.
- Main: `RawSqlBoundary`'s regex aliased `count(*)` to `"COUNT(*)"` on DuckDB, rewriting the statement's text, which B4
  (ii) forbids.
- This build: the text is sent as written. DuckDB labels the column `count_star()`, so the read of `"COUNT(*)"`
  fails: `Binder Error: Referenced table "t1" not found! ... t1."COUNT(*)"`.
- **Proposed register row S471** (representation; drafted for the user's word): "A raw `executeInDb` read's column
  labels are the database's own. legend-engine runs the text on H2 and reads H2's label (`COUNT(*)`). Lite sends the
  text as written on every database (B4 (ii)) and reads the label that database gives (`count_star()` on DuckDB).
  A test that reads a label of H2's from a read on another database fails there. Evidence:
  `ddl::dropAndCreateTable`, DuckDB corpus roster +1. Never patched by rewriting the text."
- The alternative is to keep a text rewrite for this one label. That is a second SQL translator, which B4 (ii) and
  invariant 4 refuse.

## Part 2: the reader's place (SHOULD-KNOW)

`SetupTextReader` (the spike's `H2Reader`, renamed in part 6 because the dialect-leak guard forbids a database's name
in a class's name) lives in `test-runner/src/main/java/com/legend/testplan/`. That is where the statements enter.

- `EffectPlanner` plans an `executeInDb`'s statements: 119,709 of the corpus's 119,847 sends.
- `TestKinds.seed` plans a connection's setup SQL: the other 138.

**No product path needs it.**

- A product door refuses raw SQL (S307).
- A product plan runs a connection's setup SQL on the database that connection declares, as written: B4 (ii), route 1
  above.

So it is not registered with the core's parse guard. `ArchitectureTest.isParseEntry` judges the core's jars, which
cannot hold a test-runner class. It is held instead by:

- `SetupTextReader.read`, which asks the run's wall first (`RunScope.planning`), as the parse doors do;
- `TestRunnerArchitectureTest.theReaderOfSetupTextIsTheTestPlannersAlone`: the reader is reached through
  `ForeignSql` alone, and `ForeignSql` only from `EffectPlanner` and `TestKinds`.

It is not a second SQL parser beside the SQL island's. It reads only H2's DDL and DML (CREATE/DROP TABLE and SCHEMA,
INSERT ... VALUES, DELETE) into the product's MIR. It refuses everything else by name: a SELECT, ALTER, a TIME
column, a time zone, a constraint, a column option, INSERT ... SELECT, and any function but `CURRENT_TIMESTAMP`, `NOW`,
`LOCALTIMESTAMP` and `CAST`. Its 3 refusal sites are registered with `SystemSqlTextRatchetTest`.

## Part 3: `TIMESTAMP(9)` is settled by S181 ("refused, never cut", ruled 2026-11-10)

The reader reads H2's `TIMESTAMP(p>6)` as the product's `TIMESTAMP_NS`. Postgres's, MariaDB's and MySQL's dialects
refuse that column by name ("a TIMESTAMP_NS column: <database> keeps microseconds"). DuckDB, H2, ClickHouse, Trino and
Snowflake write their own nanosecond type. `ForeignSqlTest` pins both.

**Its cost per database:**

| Database | What `TIMESTAMP(9)` blocks |
|---|---|
| Postgres, the corpus lane, exact | **every test: 0 of 2,613 pass** (main does not finish, see the numbers; its last whole run passed 1,883). The corpus's shared `createTablesAndFillDb` declares `tradeTable.settlementDateTime TIMESTAMP(9)`, and a package's setup stops at its first refusal. 1,428 tests fail at that setup alone, and the rest at it and their own package's setup. |
| Postgres, the replay | 342 of 428 segments' first failure; 974 refused sends, with 9,758 `relation "tradetable" does not exist` after them. With `TIMESTAMP(9)` read as a plain `TIMESTAMP` (the spike's variant, which cuts the digits S181 refuses to cut), the approximate count of tests whose setup ran went from 135 to 2,548. Counting the segments that stop first at the refusal as clean gives an upper bound of 2,588. |
| MariaDB, the replay | 342 of 351 failed segments stop first at the refusal (the other 9 at a name longer than MariaDB's 64 characters). Lifting it would let at most 2,576 tests' setup run (upper bound, against 123 now). |
| MySQL, the replay | As MariaDB's, number for number: 342 of 351 failed segments stop first at the refusal; at most 2,576 tests' setup would run if it were lifted. MySQL's refusal is MariaDB's, its parent dialect, and names "MariaDB" (a wording nit). |

What would lift it is S181's own feature-list item ("refuse for now and put this on feature list", its cost ruling of
2026-11-11): a nanosecond column where the database has none. It is not built here.

## Part 4: "handled" means "stored the same" (the audit's M3)

`//pct:setup_replay` (`pct/setup_replay/SetupReplay.java`) is a measurement tool in the test planner's package, never
on a product road.

- It replays the captured statements on a database exactly as `ForeignSql` writes them, in lockstep with H2 running
  the original text.
- After every test, whatever failed in it, it reads every table the test made, filled or emptied on both sides, and
  compares them by typed value.

It ran in-process on H2, DuckDB, SQLite, Postgres, MariaDB, MySQL and ClickHouse (the first 60 tests; the whole
capture runs past an hour there).

**Fixed in the product's dialect:**

- **SQLite, part 4.**
  - A `DROP SCHEMA` was `SELECT 1`, and the schema's tables outlived it (`SCHEMAB.PERSONTABLE`, still there in 35
    tests). It is now refused by name: a schema is a prefix of its tables' names, and the tables it drops are no one
    statement's.
  - A DATE or date-time column now checks that its text is ISO-shaped (`GLOB`). Before, `'2015-8-15'` was kept as text
    that sorts and compares wrongly. Now the database refuses it where it is stored.
- **MariaDB and MySQL, part 4b, found by this replay.** H2's `DROP SCHEMA ... CASCADE` was written with `cascade`,
  which their grammars refuse.
  - Each drop failed as a syntax error (1,940 sends), the schema's tables outlived it (`SCHEMAB.PERSONTABLE` in 35
    tests), and the next `CREATE SCHEMA` failed with "database exists" (1,927 sends).
  - Their dialect now writes `Drop schema if exists <name>;`. A schema is a database there, and dropping it drops what
    it holds, which is CASCADE's meaning.

**Not stored the same, and why** (every table in `tables-*.txt`, by verdict and first sample):

| Database | Table | Verdict | Why; what happens |
|---|---|---|---|
| every database but H2 | `PERSONNAMEPARAMETER` (339 segments) | `TRUE` into a VARCHAR column: H2 stores `TRUE`, DuckDB and Postgres `true`, SQLite, MariaDB and MySQL `1` | An implicit cast of a Boolean to text, in each database's own spelling. The reader cannot know the column's type, because the INSERT is a separate statement. Listed, not fixed: refusing every Boolean literal would refuse every BIT column. No corpus verdict reads it (DuckDB's corpus is unchanged). |
| SQLite | `PRODUCTTABLE`, `PRODUCTSYNONYMTABLE`, `ORDERTABLE`, `PRODUCTCLASSIFICATIONTABLE`, `PRODUCTEXCHANGETABLE`, `SALESPERSONTABLE` and others (78 tables) | fewer rows here | Their rows write dates not in ISO shape (`'2015-8-15 00:00:00'`, `'2017-6-9'`), which H2 parses. SQLite's new check refuses them where they are stored (2,941 sends). Storing them the same would need the column's type at the INSERT. Refused. |
| SQLite | `SCHEMAB.PERSONTABLE` and one other | gone on H2, still here | A refused `DROP SCHEMA` (1,940 sends): the segment stops by name. |
| Postgres | `TRADETABLE`, `WEIGHTEDTRADETABLE` | missing here | `TIMESTAMP(9)`, part 3. |
| Postgres | `PRODUCT_SYNONYM`, `DATATABLE`, `CURRENCY`, `PERSONTABLE`, `PERSONFIRMBRIDGETABLE` and four others | fewer rows here | Failed sends, by the database's name: an INSERT naming a column the table does not have (24), and an integer into a Boolean column (10). |
| MariaDB, MySQL | `TRADETABLE`, `WEIGHTEDTRADETABLE` | missing here | `TIMESTAMP(9)`, part 3. |
| MariaDB, MySQL | `BITEMPORALPRODUCTCLASSIFICATIONTABLEWITHBUSINESSSNAPSHOTMILESTONING` and `...PROCESSINGSNAPSHOTMILESTONING` | missing here | Names longer than the database's 64 characters. The database refuses them by name (285 sends). |
| MariaDB, MySQL | `PARTY`, `FX`, `SYNONYMTABLE`, `SYNONYMTYPE`, `ORGANIZATIONTABLE`, `BRIDGETABLE` | fewer rows here | They follow from a failure above in the same segment. `BRIDGETABLE` is the product's own DDL: a key of `VARCHAR(1000)` is too long for MariaDB's index (2 sends; not this build's). |
| MariaDB, MySQL | `PERSONSET` (2 segments) | more rows here | `Create Table PersonSet` meets a table of the same name that H2 had dropped under its upper-cased name: MariaDB's names are case-sensitive where H2 folds them (2 sends). |
| ClickHouse (first 60) | `PRODUCTSCHEMA.*`, `SCHEMAA.*`, `SCHEMAB.*`, `SIMPLE.*` (missing here); `SALESPERSONTABLE` and others (fewer rows) | | ClickHouse's `CREATE SCHEMA` is a database the product's dialect does not create (`UNKNOWN_DATABASE`, 1,260 sends). Its INSERTs name columns of a table an earlier segment made differently (`NO_SUCH_COLUMN_IN_TABLE`, 550). Listed; ClickHouse has no corpus lane. |

## Part 5: Snowflake (nothing was run against Snowflake)

**The bare-name fold: BUILT (parts 5b and 5c), on the user's ruling "Yes on fold"** (2026-12-05, relayed by the
orchestrator; `docs/records/honest-verdicts-2026-12-05/RULINGS.md` on `claude/c07-wip-z7trsb`, `792e84a9`). It needs
the Snowflake lanes; nothing was run against Snowflake.

- **Part 5b** applied the prepared diff (`snowflake-bare-name-fold.PREPARED.diff`) in decision D8's exact shape: a name
  a store declares bare is spelled in upper case, delimited (`physicalName`; `tableName` and `storedName` per part;
  `ddlIdentifier` for a DDL column; `columnName` for a stored column; `bareNameReaches` for a catalog's name). A name
  declared quoted keeps its case, and `ident` (an alias, a CTE's name, a label) is not changed.
- **Part 5c** fixes two misses of the prepared diff, both caught by `//core:core_tests_sql`:
  - **A CTE that a query reads as a TABLE** (`VerdictSql`, `SideEqualities`, `SameValuesForm`, `EqOverRows`) became
    `"__SE"` while its head stayed `"__se"`. Snowflake's `cteName` now spells a CTE as a bare table name is spelled,
    so the head and every reference meet. This is Postgres's D8 again: there a bare CTE head and a bare reference both
    fold to lower case.
  - **`LongRowsFramesAsRanges`** (Snowflake's ROWS frames past 1,000 rows) wraps the rows in a subselect labelled by
    each column's name. The columns above that subselect kept their store origin, so they were folded (`"t"."V"`)
    against the label (`"v"`). Above the subselect a FROM column is now DERIVED: the subselect's own label.
  - `SnowflakeDialectTest`'s pins moved to the fold's spellings, and `StoreTypesTest`'s text-cast probe reads the
    column in either case.
- `//core:core_tests` 23/23, `//core:guardrails`, `//test-runner:guardrails` and `//test-runner:runner_tests_testplan`
  pass on 5c. `//compatibility/test-runner:guardrails` fails on `CoreContractLedgerTest` alone, the same +31/+1.
- **Lanes that must judge it before it lands:** `//pct:pct_snowflake` and `//pct:pct_channel_b_snowflake`, and
  Snowflake's time-series replays where the library's text moves. The corpus has no Snowflake lane.

**The CREATE SCHEMA block: built, marked "needs the Snowflake lanes".**

- It is an arm of the DDL switch: `AnsiSqlRenderer.render(SqlDdl)`'s CreateSchema arm writes `createSchema(cs)`, and
  Snowflake overrides it.
- It is one block that saves `CURRENT_SCHEMA()`, creates the schema, and USEs the saved schema back, with its quotes
  doubled. A name holding `$$` is refused by name.
- The spike's probe e proved the shape. `REPLACE` inside the block, and the arm itself, are unverified on Snowflake.
  `ForeignSqlTest.snowflakesSchemaCreationKeepsTheSessionsSchema` pins the text only.
- **Needs `//pct:pct_snowflake` and `//pct:pct_channel_b_snowflake` before it lands.**

### ClickHouse gets no fold: its case mismatches are that lane's gap (the user's ruling, relayed 2026-12-05)

ClickHouse's names are case-sensitive, and H2 folds a bare name. A setup text that creates `PERSON_ID` and inserts
`person_id` works on H2 and fails on ClickHouse. In the replay's first 60 tests, **721 of ClickHouse's 2,643 failed
sends** are such mismatches:

| Mismatch | Sends |
|---|---|
| `addressTable`'s `Id` inserted as `id` | 550 |
| `salesPersonTable`'s `PERSON_ID`/`ACCOUNT_ID` inserted as `person_id`/`account_id` | 106 |
| `traderKerb` inserted as `traderkerb` (`tradeTable`, `tradeTable2`, `tradeTable_XStore`) | 32 |
| `productName` inserted as `productname` (and `productname2`) | 22 |
| `PARTY` for the table made as `Party` | 6 |
| `ID` against `streetTable`'s `id` | 3 |
| `TYPE` against `BondClassificationTable`'s `type` | 2 |

Most of the other 1,922 failures are schemas: ClickHouse's dialect writes `Create Schema` and `Drop schema ...
cascade`, which ClickHouse does not parse (412 sends), and every statement in a schema that was not made then fails
(1,498, `UNKNOWN_DATABASE`). Neither is fixed here; ClickHouse has no corpus lane.

## Part 6: deleted, and `PlanStyle` folded

**Deleted:**

- `compat.HarnessText` (-106): the harness's DuckDB and Postgres dialects, their writer, and `HARNESS_CONNECTION`.
- `compat.RawSqlBoundary` (-222): the regex translation.
- `SqlDialect.raw` and `AnsiSqlRenderer.raw`.
- From `PlanStyle`: `Writers`, `PRODUCTS` and `withWriters`.
- `EngineH2VersionPinTest` (-29): it pinned the `H2VERSION()` literal the translation wrote.

**`PlanStyle` before and after:**

```java
// main
public record PlanStyle(List<SqlDialect.Setting> settings, String objectReferenceConnection, Writers writers) {
    @FunctionalInterface public interface Writers { SqlDialect of(DatabaseType type, List<SqlDialect.Setting> settings); }
    public static final Writers PRODUCTS = Databases::dialect;
    public static final PlanStyle PRODUCT = new PlanStyle(Databases.PRODUCT_SETTINGS, "", PRODUCTS);
    public PlanStyle withWriters(Writers other) { ... }
    public SqlDialect dialect(DatabaseType type) { return writers.of(type, settings); }
}
// this build: its two fields of ruled connection data
public record PlanStyle(List<SqlDialect.Setting> settings, String objectReferenceConnection) {
    public static final PlanStyle PRODUCT = new PlanStyle(Databases.PRODUCT_SETTINGS, "");
    public SqlDialect dialect(DatabaseType type) { return Databases.dialect(type, settings); }
}
```

The two fields are legend-engine's H2 session settings and the connection a reference names. The harness's doors plan
with `PureText.EDGE_CONNECTION`.

Every main-code line deleted and added is in `main-code.diff`, against `837c14a5`:

| File | + | - |
|---|---|---|
| `compatibility/test-harness/src/main/java/com/legend/compat/CompatEdge.java` | 0 | 1 |
| `compatibility/test-harness/src/main/java/com/legend/compat/Harness.java` | 9 | 19 |
| `compatibility/test-harness/src/main/java/com/legend/compat/HarnessDoor.java` | 12 | 22 |
| `compatibility/test-harness/src/main/java/com/legend/compat/HarnessText.java` | 0 | 106 |
| `compatibility/test-harness/src/main/java/com/legend/compat/RawSqlBoundary.java` | 0 | 222 |
| `core/src/main/java/com/legend/database/PlanStyle.java` | 15 | 43 |
| `core/src/main/java/com/legend/edge/PureText.java` | 2 | 3 |
| `core/src/main/java/com/legend/setup/CsvSeed.java` | 14 | 8 |
| `core/src/main/java/com/legend/setup/Ddl.java` | 2 | 2 |
| `core/src/main/java/com/legend/sql/SqlDdl.java` | 8 | 2 |
| `core/src/main/java/com/legend/sql/dialect/AnsiSqlRenderer.java` | 18 | 12 |
| `core/src/main/java/com/legend/sql/dialect/BigQuery.java` | 2 | 2 |
| `core/src/main/java/com/legend/sql/dialect/MariaDb.java` | 8 | 0 |
| `core/src/main/java/com/legend/sql/dialect/SQLite.java` | 28 | 5 |
| `core/src/main/java/com/legend/sql/dialect/Snowflake.java` | 21 | 0 |
| `core/src/main/java/com/legend/sql/dialect/SqlDialect.java` | 5 | 11 |
| `pct/setup_replay/SetupReplay.java` | 454 | 0 |
| `test-runner/src/main/java/com/legend/testplan/EffectPlanner.java` | 6 | 6 |
| `test-runner/src/main/java/com/legend/testplan/ForeignSql.java` | 99 | 0 |
| `test-runner/src/main/java/com/legend/testplan/RefereeCopy.java` | 2 | 0 |
| `test-runner/src/main/java/com/legend/testplan/SetupTextReader.java` | 667 | 0 |
| `test-runner/src/main/java/com/legend/testplan/TestKinds.java` | 4 | 3 |
| **22 files** | **1,376** | **467** |

## Case 2, reported: `CoreContractLedgerTest` would move up (+31, +1)

The test runner's reader constructs the product's DDL and DML records directly. Its new reaches into the core
(`contract-diff.txt`; the full lists are `contract-{main,build}/`):

- **Members, count 9: 40 added, 9 removed (+31).**
  - Added: the reader's tree. These are the constructors of `SqlDdl.CreateSchema/DropSchema/DropTable`,
    `SqlDml.DeleteAll/InsertValues`, `SqlDdl.ColumnType.Plain/Sized/Scaled`, `NameQuoting` and `SqlExpr.DecimalLit`;
    `SqlDdl.Column`'s four accessors; twelve `SqlDdl.ColumnType.Kind` constants; `SqlType.Scalar.DATE/INTEGER/TIME`,
    `SqlExpr.Reason.DECLARED` and `SqlFn.NOW`. The route's own reaches are `CsvSeed.Step.Clear/Schema/Values`,
    `Step.Sql.writtenFor`, `SqlDialect.render(SqlDml)`, `executionplan.DatabaseType.name` and
    `ExecutionPlan.Database.type`.
  - Removed: what the harness's translation reached. That is `Databases.dialect(model type, settings)`,
    `PlanStyle.withWriters`, `ConnectionDefinition.DatabaseType.DuckDB/Postgres`, the `DuckDb` and `Postgres`
    constructors, and `SqlDialect.raw`.
- **Count 5's doors: 2 added, 1 removed (+1).** Added: `CsvSeed.Step.Sql#writtenFor` and `CsvSeed.Step.Values#<init>`,
  both reached by `testplan.ForeignSql`. Removed: `PlanStyle#withWriters` (`compat.HarnessText`).

This is design B's nature: the tree is the core's, and its author is the test runner. The alternative is an entry
the core offers for "a DDL/DML tree from parts". That is the core's contract proposal (AGENTS.md: "the proposal for
the real public API ... is the follow-up step"), not this build's. **The pins stay at 1,368 and 253, for the user's
word.**

## Every verdict that moved

| Verdict | Old (main) | New (this build) |
|---|---|---|
| DuckDB corpus `meta::relational::tests::ddl::dropAndCreateTable` | pass (the regex aliased the label) | fail (DuckDB's own label, case 1) |
| `//spec:corpus_duckdb`'s roster test `update_rcorpus_duckdb_0_test` | pass | fail on that one line (the roster is not moved) |
| `//compatibility/test-runner:guardrails`, `CoreContractLedgerTest` | pass | fail: +31, +1 (case 2; the pin is not moved) |
| `//spec:corpus_on_postgres` (no roster) | does not finish (an `OutOfMemoryError`, at 4 GB and 9 GB); last whole run 1,883 / 716 / 14 (`86bbe71e`) | 0 / 2,613 / 0 (part 3) |
| Every other target in part 7 | pass | pass |

## How to rerun; what is in this directory

- `logs/`: every run's log (corpus lanes and rosters, PCT, core, guards, Postgres on both commits, the replay runs).
- `replay/<database>/`: the replay's `summary.txt`, `tests.tsv`, `tables.tsv` and `statements.tsv` (gzipped).
- `capture-duckdb.tsv.gz`: the replay's input, the DuckDB corpus's captured setup statements.
- `corpus2-elapsed.txt`: the corpus's run order, the input of `unblocked.py`.
- `tools/`: `build_replays.sh`, `measure.sh`, `unblocked.py`, `stored_same.py`.
- The replay: `bazel build //pct:setup_replay`, copy the binary and its runfiles where an unprivileged user reads them,
  then `build_replays.sh <bin dir> <label> <database>[:max]...` (the embedded servers refuse root).
- The Postgres lane: `bazel run --run_under="env TEST_TMPDIR=<dir> HOME=<dir> $PWD/tools/postgres/as_unprivileged.sh
  ubuntu" //spec:corpus_on_postgres -- postgres`. It needs a `TEST_TMPDIR` the unprivileged user writes; without one,
  every test fails at the harness.
