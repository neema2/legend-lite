<!-- Research appendix, written by a read-only research agent on 2026-12-04 for the referee rebuild's homework, at commit ceaeacbdc; its claims cite file:line and were spot-checked by the working session, not re-derived line by line. -->
# C. What the product can do today for "the SQL-text assert as an ordinary program over two connections"

Read-only research on `/home/user/referee` (branch `claude/spike-referee-f4703r`, HEAD `ceaeacbdc`; merge-base with
`claude/build-raw-sql-f4703r` is `46a364e67`). legend-engine sources read from the pinned archive in the Bazel cache
(`.../external/+http_archive+legend_engine_src`, root POM revision `4.144.1-SNAPSHOT`); paths below shortened to
`core_relational/relational/...`. "INFERENCE" marks a conclusion drawn from code, not run.

## Bottom line

| Need | Today | Where it stops |
|---|---|---|
| Raw SQL typed as a relation | yes: a literal single-query `executeInDb` is a `TypedRawSqlRelation`, columns late-bound | product doors refuse it (`RAW_SQL`); the test road plans it |
| Raw SQL on a database other than the body's | **no**: the connection argument only names the text's LANGUAGE (D2); the statement runs on the body's one session | `EffectPlanner` and the lowering use the program's target. On DuckDB the H2 text is adapted (`H2Text`, build-raw-sql branch) |
| One test plan, two user databases | **no**: `TestPlan.session` is one target; `ProgramRunner.shapeOf` refuses two non-system targets | the one precedent is the process's SYSTEM catalog (`Database.System`), a second read-only session |
| `==`/`assertEquals` of tables from two databases | **no**: the product's table equality is one SQL statement (CTEs over both sides); the host judge refuses two store-reading targets | a raw-grid side counts as "store free", so it is silently put on the other side's target (INFERENCE) |
| Same setup planned for two targets | **yes in shape**: seeds are planned per dialect; `RefereeCopy` already plans an H2 copy of every seed | the copy is the edge's data, replayed by a JDBC mirror outside the plan |

---

## 1. Raw SQL on a connection: typing, planning, sessions, column types, refusals

### Typing (`Overloads.rawGridOrSelf`)
- `core/src/main/java/com/legend/compiler/spec/Overloads.java:206-241`: an `executeInDb` (or `executeInDbToTDS`) whose
  FIRST argument is a `TypedCString` and `RawSql.isSingleQuery(...)` is retyped as
  `new TypedRawSqlRelation(sql, declaredDatabase(arg1), ExprType.one(Type.relation(RelationType.lateBound())))`.
  Statement shapes (DDL, DML, multi-statement blobs) keep the opaque `ResultSet` and are EFFECTS (javadoc :213-215).
- `declaredDatabase` (:243-260) reads the connection argument STATICALLY, through let aliases and raw helper bodies,
  with `ExecutionContext.declaredDatabase` (`compiler/spec/typed/ExecutionContext.java:250-257`). The result is the
  database's TYPE NAME (e.g. `"H2"`). `ExecutionContext.rawLanguage` (:223-231) refuses an unreadable one:
  `"executeInDb over a connection whose declared database is not statically readable: the language of its text is
  unknown (decision D2)"` (:235-238).
- `TypedRawSqlRelation(String sql, @Nullable String database, ExprType info)`
  (`compiler/spec/typed/TypedRawSqlRelation.java:34-35`). `writtenFor()` (:49-54) throws `unknownLanguage("raw SQL")`
  when the database is null. The javadoc (:17-26) says the text is user- or corpus-authored, never platform-composed,
  and that "backend adaptation ... is the DIALECT's own (decision D2)".

### Lowering and planning
- `lowering/Lowerer.java:1535` maps the node to `rawGrid(...)`. At :3015-3022 it becomes
  `SqlSelect.starOf(new SqlSource.RawSql(raw.sql(), alias, gridOutputs(info), raw.writtenFor()))`, wrapped in a
  `GridReport(ROWS)` where the statement reads rows as their cells. A grid's identity is `writtenFor + "\0" + sql`
  (:3025-3027).
- `sql/SqlSource.java:197-211`: `record RawSql(String sql, String alias, List<OutputCol> outputs, String writtenFor)`.
  `writtenFor` is required ("raw SQL carries the database its text is written for").
- The dialect splices the text: `AnsiSqlRenderer.java:671` `(raw(r.sql(), r.writtenFor())) AS alias`;
  `raw(...)` at :292 returns the statement as written. `SqlDialect.raw` defaults to as-written (`SqlDialect.java:362-372`).
  On `claude/build-raw-sql-f4703r`, `DuckDb.raw` (DuckDb.java:36-37) and `Postgres.raw` (Postgres.java:52-53) call
  `H2Text.adapted(...)` for text whose `writtenFor` is `H2Text.WRITTEN_FOR = "H2"` (H2Text.java:97). The class javadoc
  says it is the one home for pattern rewriting of raw SQL.
- Effects (DDL and DML via `executeInDb`) in a test body: `test-runner/.../testplan/EffectPlanner.java:96-111`.
  `writtenFor = ExecutionContext.rawLanguage(Lets.bound(call.args().get(1), body))`, then each split statement is sent
  as `env.writtenIn().raw(stmt, writtenFor)`, and the ledger records it as authored. `TestKinds.java:527-528` plans
  them with `e.env().withDialect(program.dialect())`. `TestKinds.close` (:568-579) puts them in ONE
  `ExecutionPlan.Effect(new ExecutionPlan.Sql(..., program.target(), ...))`, which is **the program's own target**.
- A let-bound raw grid read after a later effect is staged at the let (`LetPlanner.Kind.STAGED_GRID`,
  `planner/LetPlanner.java:51-54, 75-78`; `resolver/StagedRows.java:40-41`).

### Which database a raw statement runs on
- **The connection argument is never a session.** `testplan/BodyDriver.java:786-797` says: "the connection argument is
  NEVER evaluated — there is exactly one ambient connection per execution context, and the corpus's
  connection-resolution chains (`testRuntime()->connectionByElement(...)`) exist only to type-check." D2 reads only
  its declared TYPE, to pick the text's language.
- The statement's `ExecutionPlan.Sql` carries the target the planner chose: for a test body, `program.target()` or a
  side's target, always the body's runtime or the system catalog. **ANSWER: no.** Today a raw statement cannot run on
  a different database from the body's runtime. In a DuckDB lane, legend-engine's H2 golden would run on DuckDB, with
  its text adapted by `H2Text` on the build-raw-sql branch (INFERENCE from the code path above).
- If a plan did name an H2 target while the caller holds a DuckDB session, exec would refuse it rather than run it
  silently. `SessionSource.given` "checks nothing at open: the runner checks each statement's target against the
  session it is sent on" (`exec/SessionSource.java:45-49`). `JdbcStatements.check` (:222-245) calls
  `Sessions.check(c, target.database().type())`, which throws `"the query executes on <declared> but the session is
  <product> — dialect/connection mismatch"` (`exec/Sessions.java:385-390`).

### How a raw grid's rows come back typed
- The columns are LATE-BOUND: `RelationType.lateBound()` is an empty-column relation (TypedRawSqlRelation javadoc :14-18).
- A column read by name from a raw grid carries no slot. `ColumnFacts.java:66-72`:
  `boolean wire = rawGridCell(lowered, out.name(), ...)` gives `slot null` and `precision null`. The comment says "its
  kind is the wire's ... the engine reads a raw result set's cell by the type the database reports". At run time,
  `exec/WireTypes.decodedAs` (:117-127) gives a column with no slot and type `Any` the type its result reports
  (`column(reported)`).
- A whole grid's columns are a KEYED plan. `planner/PlanMaker.rowsOrGridKeyed` (:1123-1166) plans
  `ExecutionPlan.Keyed(..., KeysOf.COLUMNS, admitted, ...)`, and its keys statement is
  `SELECT * FROM (grid) LIMIT 0`, run first. The admitted cell kinds are `INTEGER, BIGINT, VARCHAR` (texts) or adds
  `BOOLEAN, DOUBLE` (cells): "any other column is refused when the plan runs, by name". It is one grid per statement:
  `"one statement reads two raw grids' reports: a keyed result reads one grid's columns"` (:1146-1149).
- **Consequence (INFERENCE):** a golden's rows have no declared Pure types. Their cell types are whatever the
  reference database reports. Comparing them with lite's typed rows needs a typing step (a declared schema or a cast)
  that does not exist today.

### Refusals
- `planner/QueryDoor.java:43-59`: enum `TestOnly`, with `RAW_SQL("an executeInDb's SQL", "a statement's own SQL text
  is the test road's (PCT and the corpus); the product's one authored SQL is the playground")`. Only the product's
  door asks it, through `Scan.refusedByTheProduct` (:97-103). The test planner reads `Scan.kinds`, which does not
  include it, "so a test's program plans it as before" (:52-56).
- `refuseTestOnly(query, runtime)` (:152-160) throws at the first statement holding any kind. `refuseRawSql`
  (:166-188) is used by the test-data generator and by `Compiler.lowerResolved`. The message is
  `kind.what + " in a query: " + kind.why + ", and the product's query door plans none"` (:200-202). The raw-SQL
  refusal is its own class, `error.RawSqlRefusal` (:193-197).
- `EffectPlanner` refuses a computed SQL text: `"a computed String argument of ...: a SQL text built at run time is a
  text hole, which lite does not have"` (`TestKinds.java:510-515`).

## 2. A body with two targets

- **The test plan has ONE session target.** `testexecutionplan/TestPlan.java:44-47` is
  `record TestPlan(..., ExecutionPlan.Target session, BodyFacts facts)`, "the target of the session the body runs on:
  its runtime's" (:35-38).
- **A judge's target** is `JudgePlans.target(decided, dialect)` (`testplan/JudgePlans.java:45-58`): "the body's
  runtime's database ... (its first declared connection: every connection of a runtime is of one database type)".
- **The runtime of a body.** `PlanMaker.runtimeOf` (`planner/PlanMaker.java:1208-1243`) uses the given runtime, or else
  the ONE runtime its `from()`s name. With several named and none given it refuses: `"a query naming the runtimes
  [...] in its from()s, and given none: which one it runs on is the caller's to say"`. `TestPlanner.plan`
  (`testplan/TestPlanner.java:48-50`) calls it once for the whole body.
- **`->from(otherRuntime)` does not move a statement to another database.** It only seeds. `LoadPlanner.statementSeeds`
  (`planner/LoadPlanner.java:433-470`) adds each `from()`'s named runtime's declared test data to the SAME seed list,
  planned in one `dialect` on the body's target. `QueryDoor` calls the test data of a named runtime other than the
  plan's `RUNTIME_SEEDS`, a test-only kind (:46-47, :127-131).
- **Stores bound to different connections** under the runtime are refused (`planner/CrossStoreGuard.java:80-86`):
  `"query touches stores bound to DIFFERENT connections ... — multi-connection execution is not modeled (one session
  connection per query)"`.
- **Exec opens one user session per test plan.** `testexec/TestRunner.java:67-69` calls
  `sessions.open(plan.session())`. :112 sets `PlanSessions.marked(PlanSessions.of(session, systemSessions), origin)`.
  `PlanSessions.Given.open` (`exec/PlanSessions.java:187-205`) returns the caller's session for EVERY target, except
  `Database.System`, which goes to `SystemDatabase.Leases`.
- **The program runner refuses two user targets** before anything runs. `exec/ProgramRunner.java:504-510` throws
  `"a plan whose steps name different targets: its steps run on one session, in one transaction"`. The ONE exception
  is :486-492: "beside the program's own, the system database is a second, read-only session (per-statement routing,
  2026-11-03)". Writes and effects on it are refused (:494-501).
- **The existing two-database construct is the system catalog only.** `ExecutionPlan.Database` is
  `Declared | Platform | System` (`executionplan/ExecutionPlan.java:1198-1236`). A statement that reads only the system
  metamodel store (`SystemRoutes.of`, `planner/SystemRoutes.java:36-45`) is planned on
  `BodyDriver.systemTarget(...)` (`testplan/BodyDriver.java:589-610`), written in the catalog engine's own dialect
  (`SystemRoutes.onCatalog`, :66-68), and runs on a second session beside the body's. A statement that reads both
  stores is refused: `"a query reading the system metamodel store AND a user store ... has no single session — the
  system database is separate from user connections"` (`CrossStoreGuard.oneSession`, :92-99).
  - The test that does it is `test-runner/src/test/java/com/legend/CatalogOnEveryDatabaseProgramTest.java:97-125`,
    `aStatementReadingTheStoreAloneIsRoutedToTheCatalogBesideItsBody`. Body
    `{| assertEquals('M', s::M.name); assertSize(s::Item.all(), 0);}` plans `Sql` steps with `Database.System`
    targets AND steps on the body's own database, for every relational database. Its comment at :99 says "the
    database judge's verdict groups on two sessions are not planned, by name".
- Other `PlanSessions.Source`s open per target (`shared()` :104-118; `lane(...)` :160-173; the server's
  `PROJECT_DATABASES`), but the test runner does not use them. **A reference H2 beside the lane's DuckDB would need:**
  a target that names it (a `Declared` H2 connection, or a new `Database` variant); a source that opens it (`Given`
  routes only `System`); and `ProgramRunner.shapeOf` admitting it as a second read-only target, as it admits `System`
  (INFERENCE).

## 3. A table comparison of two sides on different databases

- **The product's equality is one statement.** `planner/RootComparison.java:8-31, 333-366` compares two tables through
  `lowering.SideEqualities.tables`. `SideEqualities` (`lowering/SideEqualities.java:8-21`) holds "each [side] a plan of
  its own bound once as the rows of a statement". `Compared(List<SqlWith.Cte> ctes, SqlSource from, SqlExpr same, ...)`
  (:39-45) means both sides are CTEs of ONE SQL statement, so both sides must be on one database.
- **The database judge** (`testplan/DatabaseAsserts.java:7-26`) fuses verdicts "one verdict group per session". It
  returns null (does not plan) for "a group on another session than the body's (the system database's: M10a)".
- **The host judge** (`testplan/HostSides.java:14-26`) runs each side as its own typed-rows statement "on the sides'
  one session" and compares in Java. A step's sides must share a target (:161-191):
  `"the sides of <name> read stores on two databases: a verdict step's sides run on one"`. Compatibility uses the host
  judge only (`TestPlanner.java:81-92`; rule 4 of the compatibility rules).
- **The raw-grid trap (INFERENCE, high confidence).** A side's `storeFree` flag is "no `TypedTableReference`"
  (`SidePlanner.staged`, `planner/SidePlanner.java:63-77`; `BodyPlanner.collectStores`, :106-113). A raw grid is not
  a table reference, so `assertEquals(executeInDb(golden, h2Conn)..., liteQuery)` has a store-free golden side.
  `HostSides` gives a store-free side "ANY target" and joins it to the store-reading side's target (:180-187, :191).
  So the golden would run on the LANE's database, not on a reference H2. Nothing refuses this.
- **Today's SQL-text asserts do not compare rows of two databases in the product.** `compat/SqlTextAtTheDoor`
  rewrites each one into a `TypedJudgedAtEdge` (:24-44). `EdgeJudgedPlans.plan` (`testplan/EdgeJudgedPlans.java:15-30`)
  plans its sides on the program's target. At the verdict the edge calls `SqlReplayReferee.verify(on, goldenSql, ours,
  ...)` (`compat/SqlReplayReferee.java:48-65`, "the referee is handed no session"). That is implemented by the
  harness's `spec/.../harness/ReplayReferee.java:7-62`: a JDBC H2 "family mirror" OUTSIDE the plan, which replays the
  run's raw-SQL ledger and then the golden with `Statement.execute` (:191-321). Its comparison policy is
  `RefereeVerify`, not the product's.

## 4. Loads and seeds as plan data, and planning them twice

- **Target loads.** `ExecutionPlan.Target(database, session, loads, raiseReadBack, settings, transaction)`
  (`ExecutionPlan.java:1022-1084`). Each `Load` must load "into the target's own database and session" (:1062-1069).
  `LoadPlanner.targetLoads`/`withLoads` (`planner/LoadPlanner.java:398-415`) attach a `PER_ACQUISITION` load named by
  its content digest (:417-422).
- **Declared and inline seeds.** `LoadPlanner.declared(runtime, ctx, dialect)` (:424-431) and
  `statementSeeds(statement, runtime, ctx, dialect)` (:433-470) produce `CsvSeed.Step`s **for a given dialect**.
  `CsvSeed.Step = Sql | Schema | Clear | Rows` (`setup/CsvSeed.java:41-60`). `Step.Sql(text, writtenFor)` runs as
  `dialect.raw(text, writtenFor)` (:50-55), which is where H2 setup SQL is adapted for DuckDB.
- **In a test body.** `testplan/Seeds.java:20-44` makes a seed once per session, keyed by its sources. The corpus's
  `setUp` executeInDb calls (e.g. `core_relational/relational/tests/relationalSetUp.pure:1262-1266`,
  `executeInDb('Create Table PersonTable(...)', $connection)`) are effects (§1). A CSV file is
  `LoadPlanner.load(AT_STEP, ..., program.target())` (`TestKinds.java:553-563`). The door runs fixtures through
  `TestExecution.runFixture` (`testdoor/TestExecution.java:105`).
- **Planning twice already exists, as the edge's data.** `testplan/RefereeCopy.java:7-60` builds, from the same steps,
  "the referee's copy ... in the referee's dialect" (H2, `DATABASE = DatabaseType.H2`, :27). An author's SQL is copied
  as written; `Rows`, `Schema` and `Clear` are written in H2's dialect. It is made lazily (`Once`) and checked
  step-for-step against the planned load (:52-56). `TestKinds.load` attaches the copy to each CSV load
  (`seeds.put(load, ...)`, :562), and `TestDoor.Effect` records each effect's authored text for the ledger
  (`TestKinds.java:576-578`).
- **What is missing (INFERENCE).** The copy is not a `Load` on a second plan target. It is a `Supplier<LoadSteps>`
  the edge hands to its JDBC mirror. Making it plan data means `LoadPlanner.load(cadence, copy, h2Target)` on a second
  target, plus the source and shape changes of §2. Effects would need the same: the H2 text "as written" on the
  reference, and `dialect.raw` (H2Text) on the lane.

## 5. The three SQL-text assert forms in legend-engine's relational corpus

The corpus is located by `spec/src/test/java/com/legend/rcorpus/Corpus.java:45-47`:
`ENGINE_ROOT = ProgramPaths.rootOf("legend.engine.root")`, and `RELATIONAL = ENGINE_ROOT.resolve(UpstreamFiles.RELATIONAL)`
= `legend-engine-xts-relationalStore/.../legend-engine-xt-relationalStore-core-pure/src/main/resources/core_relational/relational`.
Bazel passes `-Dlegend.engine.root.rlocation=...@legend_engine_src//:pom.xml` (`spec/BUILD.bazel:279`). The tree has
505 `assertSameSQL(`, 381 `assertEqualsH2Compatible(`, 1,234 `sqlRemoveFormatting(` and 130 `toSQLString(` occurrences.

**What each compares: SQL TEXT, never rows.** Definitions:
- `sqlRemoveFormatting(result)` = `$result->sql(0)` (the first `RelationalActivity`'s `.sql`) with `\n` and `\t`
  removed (`relational/helperFunctions/helperFunctions.pure:43-61`).
- `assertSameSQL(sqlString, result:Result)` = `assertSameSQL($sqlString, $result->sqlRemoveFormatting())`, and the
  String overload is `assertEquals($sqlString, $result)` (`relational/tests/testAssert.pure:18-26`).
- `assertEqualsH2Compatible(legacyExpected, upgradedExpected, actual)`
  (`relational/sqlQueryToString/dbSpecific/h2/h2Extension.pure:29-41`) runs
  `executeInDb('SELECT H2VERSION();', ^TestDatabaseConnection(type=H2))`. On `1.4.200` it does
  `assertEquals($legacyExpected, $actual)`, else `assertEquals($upgradedExpected, $actual)`: a text equality with a
  golden chosen by H2 version. It is itself a raw read on a connection.

### Form A: `assertEquals('<sql>', <our text>)`
- Over an executed Result: `relational/router/tests/testRouting.pure:40` (`testNoRoutingWhenTraversingFunction`, after
  `let result = execute(|Person.all()->filter(...)->mapNestedInUserFunction(e|$e.lastName), simpleRelationalMapping,
  testRuntime(), ...)` at :36):
  `assertEquals('select "root".LASTNAME from personTable as "root" where ("root".FIRSTNAME = \'John\' and "root".LASTNAME = \'Johnson\') or "root".LASTNAME = \'Allen\'', $result->sqlRemoveFormatting());`
- Over `toSQLString` (no execution, a dialect named):
  `relational/tests/mapping/sqlFunction/testSqlFunctionsInMapping.pure:451-454` (`testToSQLStringParseIntegerinH2`):
  `let s = toSQLString(|SqlFunctionDemo.all()->project([s | $s.string2Integer], ['parseInteger']), testMapping, DatabaseType.H2, ...);`
  then `assertEquals('select cast("root".string2Integer as integer) as "parseInteger" from dataTable as "root"',$s);`.
  A foreign-dialect example is `relational/tests/query/testWithFunction.pure:478-479` (`DatabaseType.DB2`,
  `... concat \'#\' concat ...`), which the H2 reference cannot replay (the door's `contract` field,
  `SqlTextAtTheDoor.java:770-774`).
- The door's recognisers: `judgedOrNull` matches `NativeFn.Verdict.ASSERT_EQUALS` with 2 args (`SqlTextAtTheDoor.java:497-503`).
  `execRead` (:536-567) needs exactly one side to be an execute's SQL read (`sqlRemoveFormatting($r)`/`sql($r)`);
  `producerOver` (:736-805) handles `toSQLString`/`toNonExecutableSQLString` (a dialect enum or a runtime);
  `planText` (:640-723) handles `$plan.rootExecutionNode...sqlQuery`. The "ours" rows are the execute's own query
  (`AssertConditions.valuesRead(resultArg)`), or, for a producer, its lambda under `fromWrapped(mapping, ctx)`.

### Form B: `assertSameSQL`
- `relational/tests/mapping/sqlFunction/testSqlFunctionsInMapping.pure:643`:
  `meta::relational::functions::asserts::assertSameSQL('select dateadd(day, -7, "root".dateTime) as "Dt" from dataTable as "root"', $result);`
  after `execute(|SqlFunctionDemo.all()->project([s | $s.adjustDate], ['Dt']), testMapping, testDataTypeMappingRuntime(), ...)`
  (:636-641) and a rows assert at :642.
- `relational/tests/mapping/union/testUnionPartial.pure:62-65`: `assertSameSQL('select "root".name as "firmName", ... left outer join (select ... union all select ...) as "unionalias_0" on (...) ...', $result)`
  after `execute(|Firm.all()->project([...]), partialUnionMappingOfAddressWithManyPropertyMappings_AddressIdKey, testRuntime(), ...)` (:55-60).
- The recogniser is `sameSql` (`SqlTextAtTheDoor.java:830-858`). The Result overload is read as
  `sqlRemoveFormatting($result)` with its golden not stripped; the String overload goes to `execRead`.

### Form C: `assertEqualsH2Compatible`
- `relational/tests/query/testWithFunction.pure:297-305` (`testFilterUsingExpFunction`): after
  `execute(|Trade.all()->filter(t | $t.id->exp() < 2.719), simpleRelationalMapping, testRuntime(), ...)` and
  `assertSameElements([1], $result.values.id)`, it calls `assertEqualsH2Compatible('<legacy select ... >', '<upgraded select ... where exp(...) ...>', $result->sqlRemoveFormatting())`.
- `relational/tests/query/testQualifier.pure:64-72` (`testExistsWithQualifierOnleftSide`) has the same shape over
  `Trade.all()->filter(t|$t.eventsByDate(%2014-12-02)->exists(e|$e.eventType == 'New'))`.
- The recogniser is `dualGolden` (`SqlTextAtTheDoor.java:860-888`). It takes the UPGRADED golden (arg 1) and routes by
  its stripped text. Over a producer it means `assertEquals(upgraded, actual)`. A text the door reads no rows of is
  declined and counted (`UNCLAIMED_CENSUS = "sql-text-unclaimed"`, :61).

### Where the corpus's tests put their rows next to the SQL text
In these tests the golden check comes AFTER an ordinary rows assert (`assertSize`, `assertSameElements`, `assertEquals`
on `$result.values`). The SQL-text assert is the only part that needs the second connection. The tests' data comes from
`setUp` executeInDb blobs written for H2 (`relationalSetUp.pure:1262+`), so the "setup on both connections" step is
mostly effects (§1, §4), not CSV loads.

## Gaps to close for the design (ordered, INFERENCE)
1. A plan target for the reference H2 that exec can open beside the lane's. Today only `Database.System` gets a
   second session (`PlanSessions.Given`, `ProgramRunner.shapeOf`).
2. A raw statement placed on a target chosen by its connection, not on the ambient session. Today D2 reads only the
   language. This changes `BodyDriver`'s "connection NEVER evaluated" rule.
3. A table comparison across two targets. The product's `SideEqualities` is single-statement. The host judge works
   per side but refuses two store-reading targets, and it silently places a store-free raw grid on the other side's
   target.
4. Typing the golden's grid. Today its cells are typed by what the driver reports, from a closed list
   (`PlanMaker.java:1150-1152`).
5. Setup on both targets. `RefereeCopy` already plans the H2 copy; it needs to become a `Load` and `Effect` on the
   second target, with the H2 text as written there and `H2Text`-adapted on DuckDB.
