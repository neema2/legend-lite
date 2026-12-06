# The setup-SQL build (design B), 2026-12-05

Branch `claude/build-setup-sql-f4703r`, from main `837c14a5`, one commit per part. It builds design B of the spike
(`docs/records/spike-setup-sql-2026-12-05/SPIKE.md` on `claude/spike-setup-sql-f4703r`) as its audit
(`audit-SPIKE.md` on `claude/c07-wip-z7trsb`, `666730a8`) asked. A raw statement written for H2 is read into the
product's DDL/DML tree in the test planner, and each database's own dialect writes it. Nothing is translated by regex,
and nothing falls back to the text as written.

## The final audit's fixes (2026-12-06; the audit on `c40e5302`, verdict "land after fixes")

- **S181 by edition** (RULINGS item 7): the register's row reads lite refused, never cut; legend-pure refused (Pure
  keeps every digit); legend-engine sent whole through `executeInDbAsTheDatabaseHolds`, the database holding it as it
  does. No answer on the rostered lanes moved by the amendment; the setup replay's clean segments did (part 3).
  `docs/DIFFERENCES_FROM_LEGEND_ENGINE.md` says the same for a test's own setup text.
- **The order rule's raw grid by effect:** `OrderedAsserts.readsARawGrid` keys an `executeInDb` by
  `NativeFn.Effect.of(...) == EXECUTE_IN_DB`, as `BodyDriver`, `Overloads` and `BodyPlanner.isLiteralSelect` do. The
  change reaches nothing: a literal single-SELECT `executeInDb` is a `TypedRawSqlRelation` before the type-checker
  swaps legend-engine's function in (`Overloads.rawGridOrSelf`, ahead of `Typer.doorsOwn`), and a non-literal one is
  DEFINED in `OrderView`, never refused or rewritten. `EditionRowsTest.aRawGridReadByPlaceIsNoPositionReadInEveryEdition`
  pins that behaviour in each edition; it passes on the code before the change too (the fix batch's audit).
- **The strict ISO shape refusal: built, then reverted** (the fix batch's audit, M1 and M2). It refused, under lite's
  meaning, a connection's setup SQL cell `'2015-8-15 00:00:00'` and so turned five passing DuckDB corpus tests
  (`m2m2r::milestoning`'s `testWithHardcodedDate` x2, `testFlatten_ViaAllVersionsMapping`,
  `testFlatten_ViaHardcodedDateMapping`, `test_ViaAllVersionsMapping`) into refusals, and it had no register row (S181
  says a non-ISO shape is the database's to parse). The shapes are as at `4c5226ff`.
- **The reader's architecture rule** covers ForeignSql's nested classes in its second half too.
- **The Postgres corpus:** no roster or golden carries it (the lane is measured by its log alone); S478's move is in
  the DuckDB fail roster and the DuckDB host-judge golden (`bazel run //spec:update_edge_corpus`, citing item 23):
  `dropAndCreateTable`'s first `assertEquals` PASS -> FAIL, its second no longer reached. The same re-recording carries
  one message that moved with no verdict: `sqlstring::testToSQLStringWithPosition` fails as before, its DuckDB error
  naming the candidate column `LASTNAME` where it named `lastName` -- the test's H2 setup text written by DuckDB's
  dialect, a bare name as H2 folds it.

**Follow-ups, the orchestrator's list:** ForeignSql's drop of T forgets T2 (an over-refusal); `dateTimeAhead` refuses
`TIMESTAMP(09)`; SQLite's ISO CHECK refuses date-only and no-seconds cells (the orchestrator's ruling, not the user's);
and **SQLite's silent NULL** (reported, not built): a bare string cell `'2015-8-15'` in a DATE column is written as
text and refused loudly by the column's GLOB CHECK; a typed literal or CAST (`DATE '2015-8-15'`,
`CAST('2015-8-15' AS DATE)`) is read into a cast to DATE, which SQLite's dialect writes `date('2015-8-15')`
(`SQLite.java`'s DATE arm of a cast), NULL, which the CHECK admits: stored silently.

## Stacked on piece 2A, and the user's rulings applied (2026-12-06)

Merged `claude/build-piece2a-f4703r` at `6a2f5b4c` (step 1 within it) as `c40e5302`. Two conflicts, both generated
(`native-claims.tsv`, `ratchets.tsv`), regenerated on the merged tree (`bazel run //:update_generated`; Intrinsic 843 ->
846, 2B's three overloads). The user ruled 2B's four open items on 2026-12-06, "1 accept 2 accept 3 accept 4 accept"
(items 23-26 of RULINGS.md, `docs/records/honest-verdicts-2026-12-05/` on `claude/c07-wip-z7trsb`, `6179dcb7`).
Measured on the merged tree and applied, each within what was put to the user:

| Item | Measured on the merged tree | Applied |
|---|---|---|
| 23, S478 | `ddl::dropAndCreateTable` pass -> fail on DuckDB, nothing else moved on either lane | the register row S478; the DuckDB fail roster's line (`bazel run //spec:update_rcorpus_duckdb`) |
| 24, the contract's count 9 | 1,400 against 2A's 1,368: 2B's +32 | `CONTRACT_MEMBERS` 1,368 -> 1,400, dated |
| 25, `NOT_UPSTREAM_MAX` | 186 against the merged pin 183: +3 | 183 -> 186, dated; the generated claims with it |
| 26, the lean SQL | the corpus's DuckDB growth exactly as ruled (forced::milestoning, businessdate, modelJoin::milestoning, platform::operations), the core's SQLite TypedSelect +402; 18 metrics shrink | both baselines re-pinned to the measure (`bazel run //spec:update_lean_sql_corpus_{duckdb,h2}`, `//core:update_lean_sql_baseline`) |

**Count 5's doors, ruled after (item 27).** Measured 255 against the merged pin 254 (2A's item 16 took it 253 -> 254; the orchestrator's correction).
2B's own net door is +1, as reported before the ruling: `PlanStyle#withWriters` gone, `CsvSeed$Step$Sql#writtenFor` and
`CsvSeed$Step$Values#<init>` in (the test planner's reading of a seed's raw text into the tree). 2B's move is 254 -> 255, RULED by the user 2026-12-06, "Okay" (RULINGS item 27, which replaces item 24's "net doors unchanged"), and pinned in the final audit's fix commit with `SystemSqlTextRatchetTest`'s `SetupTextReader.java` 3, accepted by the same item.

## After the confirming audit (part 10, 2026-12-05)

The confirming audit of `b68fc349` (`audit-FIXES.md` on `claude/c07-wip-z7trsb`, `5f62be81`): land after fixes. Part 10
makes them. Measured on the final tree (`logs/confirm/`):

| Measure | the final report (`b68fc349`) | part 10 | Moved |
|---|---|---|---|
| `//spec:corpus_duckdb` | 2,281 / 277 / 5 | 2,281 / 277 / 5 | none (the roster's shard 0 fails on S478's one test, as before) |
| `//spec:corpus_h2` | 2,153 / 411 / 5 | 2,153 / 411 / 5 | none |
| `//spec:corpus_on_postgres` (2,611 tests) | 621 / 1,985 / 5 | 621 / 1,985 / 5 | none |
| `//core:core_tests`, `//core:guardrails`, `//test-runner:guardrails`, `//test-runner:runner_tests_testplan` | pass | pass | none |
| `CoreContractLedgerTest` (pins 1,368 / 253) | 1,398 / 255 | **1,398 / 254** | one door fewer: `SqlDialect#finestTimestampDigits` is the product's now (`RowLoad`), no test-only door. Not moved: the user's |
| `CatalogUpstreamDiffTest`'s `NOT_UPSTREAM_MAX` = 181 | (not run) | **184** | the three overloads of ruling 7's function. Not moved: the user's word, with the contract pins. Step 1's branch (`claude/honest-verdicts-build-f4703r`) takes it to 182 on its own, so the two landed together make **185** |

So no corpus or core test moves for the refusal of a value lite cannot see, nor for the `RowLoad` refusal.

**The full local gate (`//gates:local`, on `dc485aaa`).** Its first run filled the disk (every error "No space left
on device"); the second, with 24 GB freed, found what the targets measured before do not cover. Fixed in part 10g
and after:

- `ExecuteInDbDuckDbTest` (`//test-runner:runner_tests_exec`, three variants): its text writes `values (41 + 1)`. The
  reader now reads H2's `+`, `-` and `*` between numbers, the database's to compute; `/` (H2 divides two whole numbers
  whole, DuckDB does not) and arithmetic on what is no number are refused by name.
- `EditionRowsTest.everyAsTheDatabaseFunctionHasPuresOwn`: ruling 7's function stands for itself outside a store
  query; the test names that one exception.
- The fold's goldens (ruling 3, deliberate): `PreQuotedNamesTest`'s 22 Snowflake lines, and the Cypher and IQ showcases'
  `snowflake.sql` (identifier case only, checked), with `docs/CYPHER_SHOWCASE.md` and `docs/IQ_SQL_SHOWCASE.md`.
  The golden's hostile names declared bare (`a"b`, `first name`, `Äb`) are upper-cased too, which no Snowflake bare
  identifier could be: for the orchestrator.
- Two pins that only shrank: `OneEditionFinishLineTest`'s rows still to leave, 2 -> 1 (C04, deleted in part 6, its count
  left unlowered), and `JavaEvalLedgerTest`'s `BodyPlanner`, 290 -> 289 (part 8's effect by id).

**The orchestrator's rulings of 2026-12-06, built (part 10j, 10k):**

- **SQLite's ISO check is kept** (item 3): it turns a value stored in a form that compares wrongly into a refusal where
  it is stored (invariant 4). `TsIslandTest` seeds SQLite's date-times as the ISO text the product writes (a space, its
  seconds); `SqliteIsoCheckTest` holds that a `LocalDateTime` bound as exec binds one on SQLite is refused by the
  check, loudly, and the product's own text is kept.
- **Lean SQL** (items 4 and 5): every shrink is re-pinned down (39 metrics over 15 corpus rows and 6 over the core's,
  Snowflake's `TypedPivot` subselects 16 -> 15 among them); no growth is pinned, the user's word. The 13 grown metrics
  stay at their pins, so both lean targets fail on growth alone. Against the corpus's DuckDB baseline (the
  orchestrator's figures, checked): SQL chars 2,273,950, the net growth +3,805 (+0.17%, over the families past the 1%
  line); plan JSON -189,774 of 24,157,355 (-0.79%); repeated text -31,446 of 347,927 (-9.0%). The biggest growth,
  `advanced::forced::milestoning`, +5,040 (+3.7%).
- **What makes `forced::milestoning` grow, measured** (its statements printed on main and on this build, a temporary
  dump never committed): exactly +1,260 chars in each of its four tests, all in the one statement that carries the
  test's setup text, 317 statements of H2 written by DuckDB's dialect where main's regex rewrote them. Each column is
  written `NULL` (264 columns, +1,320); each statement is followed by `;;`, the dialect's own `;` and the joiner's
  `; ` (+317); main's 708 identifier quotes are gone, the names H2 folds written bare in upper case (-708); and the
  values are written with `, ` between them (about +330). Its queries do not move. The `;;` is a defect of this build,
  a statement's terminator written twice: a named follow-up, not fixed (measure only, as ruled).

**The `;;` fixed and the shrinks pinned (part 10n, the orchestrator's word of 2026-12-06).** A script's statement is
ended by one `;` (`AnsiSqlRenderer.terminatedEach`, the effect's text in `TestKinds`), and the shrinks it makes are
re-pinned. The one-equality guard's two shrinks, already on main, are pinned with it (TaggedLists 32 -> 29, VerdictSql
14 -> 9), and the value-text census's TestKinds 1 -> 0. Measured against main's corpus baseline, every family: SQL
chars 2,273,950 -> 2,264,926 (-9,024, -0.40%), plan JSON -212,636 (-0.88%), repeated text -31,446 (-9.0%). What
still grows, the user's word (the growth re-pin ready, not applied): `advanced::forced::milestoning` chars +3,772
(+2.75%; the +5,040 less the 4 x 317 `;`), plan +3,812, repeated +408; `milestoning::businessdate` chars +943, plan
+953, repeated +102; `mapping::modelJoin::milestoning` chars +98, repeated 0 -> 722; `platform::operations` chars
+20; and the core's SQLite `TypedSelect` plan JSON +402 (the ISO check). The contract holds at 1,400 / 254.

**Follow-ups named by the rulings:**

- **Exec's binding of a date-time on SQLite** (`JdbcStatements.bindable`): its connector binds `java.time`, so a
  `LocalDateTime` reaches sqlite-jdbc, which stores `2024-01-02T10:00`; the ISO check refuses it. The binding should
  write the product's text.
- ~~The setup text's `;;`~~: fixed in part 10n.

**Not fixed: for the orchestrator and the user.**

- **SQLite's ISO check (part 4) breaks `//core:ts_island_test`** (41 tests). The test seeds its tables through the
  JDBC driver, binding a `LocalDateTime`, which sqlite-jdbc 3.53.1 stores as `2024-01-02T10:00`: a `T`, and no seconds
  at a whole minute (probed). The check refuses it. The product's exec binds a date-time the same way on SQLite
  (`JdbcStatements.bindable`, the connector binds java.time), so a bound date-time written into a SQLite TIMESTAMP
  column is refused now, and before it was stored in a form that compares wrongly with the product's own literals.
  The choice: keep the check (the seed writes ISO text, and exec's binding on SQLite is a follow-up) or drop it.
- **Lean SQL grows** (G3, shrink-only; the pins are not moved):
  - `//core:lean_sql_baseline_test`: SQLite's `TypedSelect` plan JSON 42,679 -> 43,081, the ISO check's `CHECK`
    clauses in the DDL. Also one shrink, Snowflake's `TypedPivot` subselects 16 -> 15.
  - `//spec:lean_sql_corpus_duckdb`: an `executeInDb`'s text is now written by DuckDB's dialect, where main's regex
    rewrote it. The corpus's SQL grows 3,805 chars net (6 families grow, 9 shrink past the 1% line), while its plan
    JSON shrinks 189,774 and its repeated text 31,446. Grown: `fetchDbMetaData`, `testDataGeneration::tests`,
    `milestoning::businessdate`, `advanced::forced::milestoning`, `platform::operations`,
    `mapping::modelJoin::milestoning`. The H2 lane, where the text is sent as written, does not move.
- `CatalogUpstreamDiffTest` (184 against 181) and `CoreContractLedgerTest`: **1,400 / 254** on the final head, against
  the pins 1,368 / 253. The last +2 are `SqlFn#PLUS` and `SqlFn#TIMES`, which the reader's arithmetic of part 10g
  reaches (`MINUS` it reached already).
- The one-equality guard notes two shrinks to tighten, not failing: `lowering/TaggedLists.java` 32 -> 29 and
  `testplan/VerdictSql.java` 14 -> 9. Left for the guard's owner.
- The Postgres-backed targets fail as root (initdb refuses it): all 14 pass rerun as an unprivileged user
  (`tools/postgres/as_unprivileged.sh`), and `//fixtures/saved-queries`' four pass once the deploy jar the full disk
  had corrupted is rebuilt. Every other target fixed above passes rerun (`logs/gate/`).

**The MUST-FIXes.**

- **The catalog is regenerated** (`bazel run //:update_generated`): `native-claims.tsv` gains the three lite rows
  (184), `Pure.java`'s generated id lists are reordered by name, and `ratchets.tsv`'s `implementation.kinds.Intrinsic`
  goes 843 -> 846 (the same three overloads; a generated count, reported).
- **`NOT_UPSTREAM_MAX` is not moved:** it goes to the user with the contract pins (above).
- **The full local gate on the final commit:** reported to the orchestrator.

**The SHOULD-FIXes.**

- `SqlDialect.finestTimestampDigits()` is abstract, each dialect stating its own (invariant 4): 9 on DuckDB, H2,
  SQLite, Trino, ClickHouse, Snowflake; 6 on Postgres, MariaDB, MySQL, BigQuery, Databricks; 3 on MongoDB.
- `RowLoad` refuses by name a value finer than the database's finest type keeps (the `TIMESTAMP_FINEST` arm).
- The reader refuses a bare `CREATE TEMPORARY TABLE`, which H2 makes GLOBAL; `CREATE LOCAL TEMPORARY TABLE` is read.
- `CteReadsAsCtes`: a CTE's own query reads only the CTEs before it as CTEs (every one in a recursive WITH); the
  WITH's body reads all of them (`SnowflakeDialectTest.aCtesQueryReadsOnlyTheCtesBeforeIt_unlessTheWithIsRecursive`).
  **Snowflake's SQL:** a statement changes only where a CTE's query names a CTE written after it in a non-recursive
  WITH, a statement SQL scoping makes invalid on every database; the product marks a WITH that reads itself recursive
  (`SqlWith.with` carries it). So no statement that runs changes; the dialect's tests pass unchanged.
- **The lite exception, closed by refusal:** under lite's and legend-pure's meaning, a value with more fraction digits
  than the target's TIMESTAMP keeps, written into a table whose declaration the body does not hold, is refused by name
  (`ForeignSql.Body.refuseUnseen`, S181). Lite never cuts what it cannot see. legend-engine's meaning sends it whole.

**The notes.**

- `BodyDriver` finds an effect's arm by `NativeFn.Effect.of`, never by a written name (its ledger line count unchanged).
- The stale javadocs of `SelectMerge` and `SelectLayers` say Snowflake labels a bare name in upper case.
- `TestRunnerArchitectureTest`'s exemption of ForeignSql's nested classes carries its dated reason.
- S478's evidence (case 1, `s478/`): the pinned source's lines, DuckDB's label probed (`count_star()`), Postgres's move.

**Follow-ups, named (the confirming audit):**

- **legend-engine's edition over-refuses** what its meaning would send whole:
  - a TIMESTAMP literal or CAST of seven to nine digits of a second in its raw setup text (the reader refuses it in
    every edition);
  - a connection's setup SQL, read with lite's meaning, since it is connection data, not a call.

  None is in the corpus.
- The fraction digits are counted in three places (`ForeignSql`, `SetupTextReader`, `RowLoad`).
- The product's own temporary table is written `Create Temporary Table` on H2, which H2 makes GLOBAL. This predates the
  branch.

## After the audit (parts 8 and 9, 2026-12-05): the final numbers

The independent audit of `b8279aec` (`audit-BUILD.md` on `claude/c07-wip-z7trsb`, `f63657d6`): land after fixes. Parts
8 and 9 build the user's ruling 7 and make the audit's fixes. The final code is `b68fc349`. Measured on it:

| Measure | main `837c14a5` | this build | Moved |
|---|---|---|---|
| `//spec:corpus_duckdb` | 2,282 / 276 / 5 | 2,281 / 277 / 5 | one test, `ddl::dropAndCreateTable` (case 1, proposed row **S478**); roster not moved |
| `//spec:corpus_h2` | 2,153 / 411 / 5 | the same, every roster byte-identical | none |
| `//spec:corpus_on_postgres` (2,611 tests: the two that overflow on main left out) | 622 / 1,984 / 5 | **621 / 1,985 / 5** | the same one test, `ddl::dropAndCreateTable` |
| `//pct:pct_sqlite`, `//pct:pct_channel_b_sqlite` (the audit's S3: SQLite's ISO check) | 10 of 10 pass | 10 of 10 pass | none: per suite the same counts (345, 137, 469, 205, 93; channel B 1 each), and the expressions run and the errors printed identical line for line (`logs/final/sqlite_{build,main}/`) |
| `//pct:pct_duckdb`, `//pct:pct_channel_b` | pass | pass | none |
| `//core:core_tests`, `//core:guardrails`, `//test-runner:guardrails`, `//test-runner:runner_tests_testplan` | pass | pass | none |
| `//compatibility/test-runner:guardrails` | pass | every guard passes but `CoreContractLedgerTest` | **count 9 = 1,398, count 5's doors = 255** against the pins 1,368 / 253 (+30 / +2). Not moved: for the user with S478 |
| The replay, legend-engine's meaning (the corpus's), segments clean of 428 | Postgres 85, MariaDB 77, MySQL 77 (as committed in part 3) | **Postgres 418, MariaDB 387, MySQL 387**; nothing refused | Postgres and MySQL round `.123456789` to `.123457`; MariaDB cuts it to `.123456` |

**Ruling 7 (part 8).** The user, 2026-12-05: "the upstream compatibility editions can cut if that's what pure/engine do,
we should not cut timestamps in lite though".

- legend-engine's edition rows turn `executeInDb` into its own function, `meta::legend::lite::executeInDbAsTheDatabaseHolds`
  (`EngineEditionRows.calledFunctions`; `outsideFunctions` keeps it itself, as it is never in a store query).
- The type-checker alone reads the edition. The test planner reads the call's function (`ForeignSql.meaningOf`).
- H2's `TIMESTAMP(9)` is the database's finest date-time in every edition (`Kind.TIMESTAMP_FINEST`), never a declaration
  a database refuses (the audit's M1).
- legend-engine's function sends a finer value whole. Lite's and legend-pure's refuse it by name: the table, the
  column, the value, its digits and the digits kept (`ForeignSql.Body`, using the dialect's `timestampColumnDigits`
  and `finestTimestampDigits`).
- No product path changes: no store or project declares the finest kind, and `TIMESTAMP_NS` is as it was.

**The audit's fixes (part 9).**

- **M2.** Snowflake now labels a bare name in upper case in `SelectMerge` and `SelectLayers`, as H2 does
  (`SelectMergeAliasTest` pins it).
  - A CTE's name keeps its case (the user's ruling 3; the orchestrator's correction): `cteName` is `ident` again.
  - A table read that names a CTE of its own statement is read as that CTE (`CteReadsAsCtes`).
  - A star's exclusion is expanded into its columns, each spelled as the store declared it (`StarExceptToColumns`, as
    Postgres's).
- **S1.** The reader refuses each partial read by name:
  - a CAST's precision, and a CAST to TIME;
  - a TIMESTAMP literal or CAST of more than six digits of a second;
  - `TIMESTAMP(7|8)` and `CREATE GLOBAL TEMPORARY`;
  - a size or a number that is no number.
- **S2.** The referee's copy gets the author's steps.
- **The notes.**
  - A raw read written for neither the target nor H2 is refused by name (`ForeignSql.admitRead`, called by `TestKinds`).
  - The reader's and ForeignSql's results are sealed and switched with no `default`.
- **The contract, honestly lower.** The reader's result carries what it read (a created table's columns and date-time
  kinds, a dropped table's or schema's key, an insert's table, columns and value texts), so nothing reads the
  product's tree back. Of 1,398 / 255:
  - gone since the last report: `SqlDdl.Column`'s four accessors, `Kind.TIMESTAMP_NS`, `Scalar.TIME`;
  - added, each needed: `Kind.TIMESTAMP_FINEST`, `SqlDialect.finestTimestampDigits` and `timestampColumnDigits`,
    `TypedRawSqlRelation#writtenFor` (the raw-read refusal), and the new function's id list (`meaningOf`).
- **The replay** names its two blind spots in every summary: a now()-filled table is compared by its count, and a REAL
  by `floatValue`.
- **The guards' own fixes:**
  - EdgeOnlyMembersTest: legend-engine's row names the overloads directly.
  - SystemJavaEvalLedgerTest: `EffectPlanner` 225 -> 221, a shrink; `BodyDriver` finds an effect's arm by
    `writtenName`.
  - PARK-2's anchor: a WITH is rebuilt by `SqlWith.with`.
  - The reader has no mutable field.

**Still owed, for the orchestrator to start: the Snowflake lanes** (`//pct:pct_snowflake`, `//pct:pct_channel_b_snowflake`)
on `b68fc349`: the fold, the CREATE SCHEMA block, and the M2 labels. Nothing was run against Snowflake.

**Follow-ups, recorded, not built:**

- **Item 3 (a query literal or parameter in legend-engine's edition).**
  - S181 refuses these in every edition. In the Postgres corpus, 5 tests refuse a nine-digit literal, the same on
    main: `retrieveDateWithTimeZone`, `datetime::testGet`, `datetime::testQuery`, `testDateTimeInclusiveRangeQuery`
    and `testAdjustWithMicroseconds`.
  - legend-engine's door queries of such a literal would also move. PCT's 45 entries are legend-pure's own tests and
    stay refused.
- **Whether lite should create a store's `TIMESTAMP_NS` at microseconds and refuse only the values**, on Postgres,
  MariaDB and MySQL. The user's to rule.
- **The marked-tables form** (a refused statement marks only the tables it writes). It concerns lite's and
  legend-pure's raw setup text, which the corpus does not have.
- **A connection's setup SQL** is read with lite's meaning: it is connection data, not a call. None of the corpus's
  138 statements declares or holds a value finer than a microsecond.
- **The pre-existing overflow** (on main too): `debugPrint::testSomeAST_thenIsWrapped` and
  `testWhenCaseEqualBooleanLit_thenBothWrapped` overflow Postgres's list rendering. They are recorded with the defect
  (part 3) and left out of no roster; the Postgres lane has none.

## The numbers at the first report (b8279aec)

| Measure | main `837c14a5` | this build | Moved |
|---|---|---|---|
| `//spec:corpus_duckdb`: pass / fail / skipped of 2,613 | 2,282 / 276 / 5 | 2,281 / 277 / 5 | **1 test, pass to fail: `ddl::dropAndCreateTable`** (case 1 below); the roster test `update_rcorpus_duckdb_0_test` fails on that line alone; the roster is not moved |
| `//spec:corpus_h2` | 2,153 / 411 / 5, rosters | the same, every roster byte-identical | none |
| `//spec:corpus_on_postgres` (measured only, no roster; 2,611 tests, the two that overflow on main left out) | 622 / 1,984 / 5 (whole, it does not finish: two tests overflow Postgres's list rendering, part 3) | **0 / 2,612 / 0** as committed (the declaration refused). **Measured, not landed:** the value form 0 / 2,612; **the engine form (the user's ruling for legend-engine's edition) 621 / 1,985 / 5** | as committed, every pass lost; under the engine form one verdict moves, `ddl::dropAndCreateTable` (case 1) |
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

- Source, read in the pinned legend-engine archive: `testDdlGeneration.pure:54` is the test, `:60` the SELECT
  (`executeInDb('select count(*) from bar_t', $c)`), `:62` its read of the label (`.value('COUNT(*)')`), and `:66` a
  second SELECT read the same way (`s478/README.txt`; the confirming audit cited `:56`, `:58` and `:62`, which the
  pinned file does not bear out).
- Upstream (legend-engine on H2): H2 labels the column `COUNT(*)`, and the test passes.
- Main: `RawSqlBoundary`'s regex aliased `count(*)` to `"COUNT(*)"` on DuckDB, rewriting the statement's text, which B4
  (ii) forbids.
- This build: the text is sent as written. DuckDB labels the column `count_star()` (probed with the product's DuckDB
  1.5.6 driver: `s478/Label.java`), so the read of `"COUNT(*)"` fails: `Binder Error: Referenced table "t1" not found!
  ... t1."COUNT(*)"`.
- Postgres moves the same way (`//spec:corpus_on_postgres`, 622 -> 621): Postgres labels the column `count`, and the
  read fails with `ERROR: column t1.COUNT(*) does not exist` (`logs/final/corpus_on_postgres.log`, line 3560).
- **Proposed register row S478** (renumbered from S471, 2026-12-05: S471-S477 are the step 1 build's rows on
  `claude/honest-verdicts-build-f4703r`, `157b07ee`; S478 was free on main and every recent branch) (representation;
  drafted for the user's word): "A raw `executeInDb` read's column
  labels are the database's own. legend-engine runs the text on H2 and reads H2's label (`COUNT(*)`). Lite sends the
  text as written on every database (B4 (ii)) and reads the label that database gives (`count_star()` on DuckDB).
  A test that reads a label of H2's from a read on another database fails there. Evidence:
  `ddl::dropAndCreateTable`, DuckDB corpus roster +1, and the Postgres corpus's one move. Never patched by rewriting
  the text."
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

## Part 3: `TIMESTAMP(9)`, S181, and the user's ruling of 2026-12-05 (item 7)

**What the branch does (part 3, as committed).** The reader reads H2's `TIMESTAMP(p>6)` as the product's `TIMESTAMP_NS`.
Postgres's, MariaDB's and MySQL's dialects refuse that column's DECLARATION by name ("a TIMESTAMP_NS column: <database>
keeps microseconds"). The orchestrator's correction: S181 rules on VALUES ("a date-time with more fraction digits than its
target keeps is REFUSED, never cut"), and declaring a column cuts nothing.

**The user's ruling, 2026-12-05** (item 7 of `docs/records/honest-verdicts-2026-12-05/RULINGS.md` on
`claude/c07-wip-z7trsb`, `d1e8b513`): "Well the upstream compatibility editions can cut if that's what pure/engine do,
we should not cut timestamps in lite though".

- Lite's edition: never cut, refused by name.
- legend-pure's edition: it keeps every digit, so it refuses like lite.
- legend-engine's edition: the value is sent whole and the database holds it as it does.

The corpus runs in legend-engine's edition.

**Three forms measured, NONE landed** (the experiment: `value-form.diff`, applied, measured and reverted):

- **The value form (lite's and legend-pure's).** On Postgres, MariaDB and MySQL a `TIMESTAMP_NS` column is written as
  the database's finest date-time (`TIMESTAMP`, `DATETIME(6)`), and its kept digits (`nanosecondColumnDigits`) are 6.
  A cell with a non-zero digit past 6 is refused by name, the column's kind read from the script's own CREATE.
- **The engine form (legend-engine's).** The same column type, and the value is sent whole. In a build, the
  type-checker would make the call legend-engine's own `executeInDb`. The experiment stands for that function's
  meaning with a property, `-Dlegend.valueform=engine`; no door or edition is read below the type-checker.
- **The marked-tables form.** A refused statement marks the tables it writes, and only tests that read them fail. It
  was started and dropped on the orchestrator's word. It matters only for lite's and legend-pure's code with raw setup
  text, which the corpus does not have: **a follow-up**. Measured that far, it lets `createTablesAndFillDb` run on
  Postgres, and the lane then meets the overflow below.

**The setup that decides it.** `createTablesAndFillDb` (`relationalSetUp.pure:1294-1317`), which nearly every corpus
test runs, creates `tradeTable` and `weightedTradeTable` with `settlementDateTime TIMESTAMP(9)`. It then inserts
`'2014-12-04 15:22:23.123456789'` into both. The store declares that column plain `TIMESTAMP`.

**The Postgres corpus** (`//spec:corpus_on_postgres`, 2,611 tests: the two that overflow on main are left out of
every run, see below):

| Form | pass / fail / skipped | Against main |
|---|---|---|
| main `837c14a5` | 622 / 1,984 / 5 | (about 1,050 of its failures are sql-text asserts whose referee declined: "h2 driver not on classpath", this binary's own gap, the same on every form) |
| this branch (the declaration refused) | 0 / 2,612 / 0 | every pass lost |
| the value form (lite's) | 0 / 2,612 / 0: 2,575 refused at `createTablesAndFillDb`'s INSERT | every pass lost |
| **the engine form (legend-engine's)** | **621 / 1,985 / 5** | **one verdict moves: `ddl::dropAndCreateTable`, pass to fail.** It is case 1 again: Postgres labels `count(*)` `count`, and the test reads `COUNT(*)` |

**The replay** (segments whose setup ran clean, of 428; the approximate corpus tests whose setup ran, of 2,613):

| Database | This branch | Value form | Engine form | What the database stores for `15:22:23.123456789` (read back) |
|---|---|---|---|---|
| Postgres | 85; 135 | 85 (988 cells refused) | **418; about 2,548**, rows differing from H2's only in that value and the Boolean-as-text cell | `15:22:23.123457`: **rounds** |
| MariaDB | 77; 123 | (not rerun) | **387; about 2,212** | `15:22:23.123456`: **truncates** |
| MySQL | 77; 123 | (not rerun) | **387; about 2,212** | `15:22:23.123457`: **rounds** |

**The value form's refusals, by cell.** 988 sends: `tradeTable` 502 and `weightedTradeTable` 486. They are
`createTablesAndFillDb`'s row 7 in each, plus four rows of `retrieveDateWithTimeZone`, `strictdate::testGet`,
`testSubAggregationCountOnlyOnRelationMapping` and `testAutoInferPKEmptyForAggregate` (`'2016-…T21:00:00.123456789'`).
The first refusal stops 342 of the 428 segments.

**Product paths that make a `TIMESTAMP_NS` column (item 1), and what the value or engine form would change:**

- A store's `TIMESTAMP_NS` declaration (lite's grammar extension: `RelationalDataType.TimestampNs`, `StoreCompiler`).
  Its DDL comes from `setup.Ddl` for a connection's or a project's test data (`CsvSeed`, `RowLoad`) and the edge's
  test-data routes. **This would change:** on Postgres, MariaDB and MySQL that DDL is refused by name today; under
  either form it is created as microseconds. Under the value form `RowLoad` refuses a cell past 6 digits (its kept
  digits for the kind go 9 -> 6); under the engine form the database rounds or truncates as above.
- A `createTempTable` of a metamodel `TimestampNs` column (`EffectPlanner`): the same.
- The graph island's nanosecond property (`GraphEdges`, `CypherToPure`): it reads the column; its nanosecond parts
  are refused by name on a microsecond engine whatever the DDL.
- `JdbcDecode` reads a `TIMESTAMP_NS` column as a date-time on every form.
- The reader of H2's text (this build): the only path the corpus exercises.

**Item 3: should a query LITERAL or PARAMETER in legend-engine's edition take the same function?** S181 refuses them
today in every edition (`AnsiSqlRenderer.keptFraction`, `RowLoad`, `PlanRunner`'s raise).

- In the corpus on Postgres: **5 tests**, refused the same on main and under the engine form:
  - `mapping::dates::datetime::retrieveDateWithTimeZone`, `datetime::testGet` and `datetime::testQuery`;
  - `mapping::relation::testDateTimeInclusiveRangeQuery`;
  - `projection::filter::dates::adjust::testAdjustWithMicroseconds`.

  Each is a literal `2014-12-04T15:22:23.123456789` or `2016-02-05T21:00:00.123456789`. Under the same function they
  would be sent whole, and their verdicts would be the database's.
- In PCT: 9 tests on each of Postgres, MySQL, MariaDB, BigQuery and Databricks, 45 expected-failure entries
  (`testDatePart`, grammar `testDateCompare`, and seven `timeBucket::dateTime` tests). These are legend-pure's own tests,
  so under the ruling legend-pure's edition keeps refusing them. They move only if PCT ran in legend-engine's edition.
- legend-engine's door (`pure/v1`, `generatePlan`): a query of such a literal on those databases would be sent whole.
  This is a product change, for the user.
- Not built.

**The pre-existing product defect found here: Postgres's list rendering overflows** (on main too; not fixed in this
build).

- Two corpus tests run out of memory while their statement is written:
  `meta::relational::functions::sqlQueryToString::debugPrint::testSomeAST_thenIsWrapped` and
  `...::testWhenCaseEqualBooleanLit_thenBothWrapped`. Each was found by running every `debugPrint` test alone on main.
- The stack: `Postgres.listTransform` -> `overElements` -> `elementsFrom` -> `unnest`, in a host assert's side
  (`JudgePlans.rowsPlan`). One statement's text grows past Java's largest array: "Required array length 2147483642 +
  74 is too large" at 9 GB, `Java heap space` at 4 GB.
- The whole Postgres lane cannot finish on main while either test is in it.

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
| `//spec:corpus_on_postgres` (no roster; 2,611 tests) | 622 / 1,984 / 5 | 0 / 2,612 / 0 as committed; under the engine form 621 / 1,985 / 5, the one move `ddl::dropAndCreateTable` pass to fail |
| Every other target in part 7 | pass | pass |

## How to rerun; what is in this directory

- `logs/`: every run's log (corpus lanes and rosters, PCT, core, guards, Postgres on both commits, the replay runs).
- `replay/<database>/`: the replay's `summary.txt`, `tests.tsv`, `tables.tsv` and `statements.tsv` (gzipped).
- `capture-duckdb.tsv.gz`: the replay's input, the DuckDB corpus's captured setup statements.
- `corpus2-elapsed.txt`: the corpus's run order, the input of `unblocked.py`.
- `tools/`: `build_replays.sh`, `measure.sh`, `unblocked.py`, `stored_same.py`; S181's chains, `measure-value-form.sh`,
  `measure-engine-form.sh` and `measure-engine-form2.sh`.
- `s181/`: the experiment (`value-form.EXPERIMENT.diff`: the value form, the engine form under
  `-Dlegend.valueform=engine` and the marked-tables form under `=marks`; never committed to code), its run logs, its
  replays (`vf-value-Postgres`, `ef-engine-{Postgres,MariaDB,MySQL}`) and the two tests that overflow Postgres's list
  rendering on main (`postgres-overflowing-tests.txt`).
- The replay: `bazel build //pct:setup_replay`, copy the binary and its runfiles where an unprivileged user reads them,
  then `build_replays.sh <bin dir> <label> <database>[:max]...` (the embedded servers refuse root).
- The Postgres lane: `bazel run --run_under="env TEST_TMPDIR=<dir> HOME=<dir> $PWD/tools/postgres/as_unprivileged.sh
  ubuntu" //spec:corpus_on_postgres -- postgres`. It needs a `TEST_TMPDIR` the unprivileged user writes; without one,
  every test fails at the harness.
