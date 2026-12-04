# Merged census -- every mechanism that makes behaviour differ by WHO IS ASKING

*The user, 2026-12-02: "Do a real census from the code yes not from docs". Three independent scans of the code at
`ab41d43a2` (main at `f9d7c7c53` plus documentation), each by its own method -- by type and hook, by name and branch, by
door and data flow -- merged into one table, every disagreement settled by reading the code. Nothing here is taken from
a document. The scans are kept beside this file (`one-edition-code-census-2026-12-02/`), their paths relative to the
repository root. This census, not the one of 2026-12-01 (21 mechanisms, read off the docs), is the finish line's
baseline: the one-edition program is done when section 4b's numbers are reached and held by a guard.*


Merged from `scan-1-types.md` (rows T..), `scan-2-names.md` (rows N..) and `scan-3-doors.md` (rows V.., doors D1-D16), each
fact the scans disagreed on re-read in the frozen tree `census-tree` (HEAD `ab41d43a2`; ROOT/docs not read). The design
that decides each fate is the user's of 2026-12-02 (only the type-checker reads the edition; every other difference has
one home).

## 0. Conventions

Path prefixes (all under ROOT):
`core/` = `core/src/main/java/com/legend/` (the product, minus its edge) -- `edge/` = `core/src/main/java/com/legend/edge/`
-- `tr/` = `test-runner/src/main/java/com/legend/` -- `ch/` = `compatibility/test-harness/src/main/java/com/legend/compat/`
-- `cr/` = `compatibility/test-runner/src/main/java/com/legend/compat/` -- harness (test code): `pct/` =
`pct/src/test/java/org/finos/legend/lite/pct/`, `spec/` = `spec/src/test/java/com/legend/`, `ktest/` =
`core/src/test/java/com/legend/`, `crtest/` = `compatibility/test-runner/src/test/java/com/legend/`.

Counting rule (one rule for every row, which is why some counts differ from all three scans):
- A **decision site** is a code line that branches on, selects by, or dispatches through the mechanism's value
  (a hook call whose implementation varies by door counts). One line = one site.
- A **carry-through** line only passes the value on unchanged (a parameter handed down, a field copied into a rebuilt
  node). Counted apart, never in the decision total.
- Not counted as sites: the declaration, the setters where a door chooses the value (listed under "before/at"), and
  the hook IMPLEMENTATIONS answering their own question (edge/compat classes); edge-internal branches that read
  another mechanism are listed apart as "edge-internal".
- **After the type-checker** = anything run on the typed tree after phase G: planner, resolver, lowering, dialect,
  exec, result writers, and the test runner (`tr/`) and compatibility main code that plans or runs a test body.
  **Before/at** = lexer/parser, `compiler/` (G and G-half, as `EditionReadsLedgerTest` exempts `com.legend.compiler..`),
  the doors' own code (setters, `PrintedRelations.lift`, `UpstreamTestBodies`, server mounting).
- **Product main** = core + edge + test-runner + compatibility main. Harness = pct, spec, every `src/test`.
- Kinds: meaning, placement, database, format, connection, input, test-harness, sql-shape-only, dead.

Doors (scan 3, unchanged; checked): D1 lite HTTP API; D2 lite API in the tab/native lib; D3 LSP; D4 product library
doors (`Execution`, `TypedQuery`, `Compiler`); D5 pure/v1 server; D6 pure/v1 host routes; D7 pure/v1 test-data routes;
D8 lite's own test runner; D9 PCT channel A legend-pure; D10 PCT channel A legend-engine; D11 PCT channel A LITE rules;
D12 PCT channel B COMPAT; D13 PCT channel B LITE; D14 the relational corpus; D15 a legend-engine project's tests
(`EngineProjectAudience`, test callers only); D16 legend-engine service tests.

## 1. The census table

### 1a. Live and dead mechanisms in product code (54 mechanisms: 51 live, 3 dead; plus one row for C12's shared selection site, not a mechanism)

| ID | Mechanism (declared at) | Found by | Variants | Set by (doors) | Decision sites after the type-checker (product main) | Before/at the type-checker or door | Kind | Own code | Fate | Note |
|---|---|---|---|---|---|---|---|---|---|---|
| C01 | The door's plan style and its dialect hook: `PlanStyle` core/database/PlanStyle.java:20, `dialect` :24, `PRODUCT` :87; edge/PureText.java `UPSTREAM` :103, `PURE_V1` :240, `ENGINE_TESTS` :308, `ENGINE_PCT` :316, `withEdition` :341-393, `dialect` switch :411 and 12 subclasses :431-509; ch/HarnessText.java `UPSTREAM` :39, `ENGINE_TESTS` :42, `dialect` :45, `Style` | T01, T18(part), N01, N02, V03, V44 | PRODUCT; UPSTREAM; PURE_V1; ENGINE_TESTS; ENGINE_PCT; HarnessText.UPSTREAM / ENGINE_TESTS (test: DoorParity `Observed`) | PRODUCT: D1-D4, D8, D11, D13, D16. PURE_V1: D5-D7. UPSTREAM: D9, D12. ENGINE_PCT: D10. ENGINE_TESTS: D15. HarnessText.ENGINE_TESTS: D14 | **8**: core/planner/PlanEnv.java:87; core/planner/PlanMaker.java:548; core/planner/PlanAllocations.java:202; core/planner/SystemCatalog.java:38; core/planner/SystemRoutes.java:32; tr/testplan/TestPlanner.java:50; tr/testplan/BodyDriver.java:184 (the dialect object chosen through the style); core/planner/PlanMaker.java:1324 (project-plan memo keyed by `dialect.getClass().getName()`). **24 carry-through**: PlanMaker.java:593,629,670,674,709,720,725; SystemRoutes.java:70; tr/testplan/TestKinds.java:196,273,350,390,401,462,472,486; DatabaseAsserts.java:473; JudgePlans.java:99,420; BodyDriver.java:77; TestPlanner.java:61,206; EngineTextPlanning.java:51; HostAsserts.java:523 | 18 setters: 7 audience (edge/EdgeServer.java:43; edge/PureV1Routes.java:285,290,390; cr/EngineProjectAudience.java:28; ch/HarnessText.java:39,42) + 11 fixed PRODUCT (core/TypedQuery.java:213,256,272; PlanMaker.java:202,216,525; OutputPlan.java:103; ProductStatements.java:510; Compiler.java:959; tr/testdoor/ExecuteOptions.java:33; tr/testplan/TestDoor.java:111) | sql-shape-only (class identity) | PlanStyle.java 158 (~100 its own); edge/PureText.java 510 (~380: styles, withEdition, switch, subclasses); edge/PlanStyleFacets.java 77; ch/HarnessText.java 154 (~60) | DELETED | The 10 edge subclasses DuckDb, Postgres, Databricks, Snowflake, BigQuery, MariaDb, MySql, Trino, ClickHouse, MongoDb override nothing (edge/PureText.java:431-509): same SQL, another class (a different memo key at PlanMaker.java:1324). The H2/SQLite subclasses carry C03/C02, HarnessText's DuckDb/Postgres carry C04. PlanMaker.java:217 (class compare) is inside the PRODUCT-only snapshot road (OutputPlan.java:101-103): not an audience site. Harness: setters pct/extension/PctPlanRoute.java:97-100, pct/channelb/ChannelB.java:502, spec/rcorpus/MinimalCorpus.java:624, LeanSqlCorpusTest.java:137, DoorParityCorpusTest.java:41, crtest/testing/EdgeProgram.java:31,37, ktest/testing/Lean.java:54-78; reads ktest/testbackend/InProcessBackend.java:36, TestBackends.java:37 |
| C02 | SQLite Decimal arithmetic: `SQLite.refusesDecimalArithmetic()` core/sql/dialect/SQLite.java:1655; edge override edge/PureText.java:474 | T34, N03, V05 | product: refused by name; edge: REAL arithmetic | every edge style via C01 (D5-D7, D9, D10, D12, D14, D15) | **1**: core/sql/dialect/SQLite.java:1677 | 0 | meaning (x database: SQLite only) | SQLite.java:1645-1657 (~13); edge PureText.SQLite (~11) | EDITION ROW (pure/engine editions write a core "Decimal arithmetic as the database's approximate number" function; lite's keeps the exact one, refused on SQLite; the planner settles it per database) | legend-engine has no SQLite (edge/PureText.java:53-55 `ENGINE_DATABASES` omits it), and legend-pure's door gets it too: see defect F05 |
| C03 | H2 session settings: `DatabaseSettingsForm` core/sql/dialect/DatabaseSettingsForm.java:11; `ProductDatabaseSettings` (MODE=REGULAR, DEFAULT_NULL_ORDERING=LOW); edge/EngineDatabaseSettings.java (MODE=LEGACY, HIGH) | T09, N04, V04, V39 | REGULAR/LOW; LEGACY/HIGH | every edge style's H2 (edge/PureText.java:438-441 asks `UPSTREAM.twoForm`); product `H2()` core/sql/dialect/H2.java:236-238 | **1**: core/sql/dialect/H2.java:243 (the form's settings taken). **6 carry-through** (plan data, then applied by exec): core/planner/Targets.java:84; core/exec/JdbcStatements.java:233,241; core/exec/Sessions.java:540; core/exec/DatabaseConnector.java:48; core/exec/H2Connector.java:118 (+~14 one-token passes in core/exec/PlanSessions.java:307-431) | 1: edge/PureText.java:439 | connection | DatabaseSettingsForm 15; ProductDatabaseSettings 27; edge/EngineDatabaseSettings 30; H2.java:233-244 (~12) | CONNECTION DATA | The scans (T09, N04, V04) say NULLS HIGH changes sorted answers; core/executionplan/ExecutionPlan.java:1110-1114 says lite writes every null's order, so only MODE=LEGACY can change an answer (not verified). Harness (8 sites): ktest/testbackend/TestBackends.java:35-40 (`h2UrlSettings(style)`), H2Backend.java:40-41, InProcessBackend.java:33-36; pct/extension/PctBackend.java:73,129 and spec/rcorpus/MinimalCorpus.java:532 open every session in UPSTREAM's settings (defect F08) |
| C04 | Raw-SQL translation in the harness dialects: `SqlDialect.raw(statement, writtenFor)` core/sql/dialect/SqlDialect.java:369, base AnsiSqlRenderer.java:291; overrides ch/HarnessText.java:125 (DuckDb), :145 (Postgres) | T35, N47, V19 | as written; legend-engine's H2 text rewritten | D14 only (HarnessText styles) | **3**: core/setup/CsvSeed.java:54; core/sql/dialect/AnsiSqlRenderer.java:670; tr/testplan/EffectPlanner.java:106 | 0 | input (a test idiom of upstream's) | raw hook ~10; ch/RawSqlBoundary.java 222; HarnessText raw overrides ~35 | DOOR'S INPUT (the corpus door rewrites legend-engine's H2 raw SQL before planning; the dialect hook deleted) | Implementation sites ch/HarnessText.java:126,146 |
| C05 | Trace cell text: `PlanStyle.traceCell()` core/database/PlanStyle.java:31, `TraceCell` :38 | T02, N05, V06 | product null (the id); edge `-- "executionTraceID" : "` id `"` (edge/PureText.java:213-216) | via C01 | **2**: core/planner/PlanEnv.java:170; core/lowering/Lowerer.java:3216 | 0 | format (upstream text built in SQL) | PlanStyle.java:26-39 (~14); PlanEnv.java:168-174 (7); Lowerer.java:244-252 (9); edge PureText.java:211-217 (7) | PRESENTER | print rule item 6 territory: an upstream spelling computed by the database |
| C06 | Graph-fetch key text: `PlanStyle.graphKeyDate` :52 / `graphKeyString` :56; core/resolver/GraphKeyText.java | T03, N06, V07 | ISO UTC 9 digits + `Z`, bare string (PlanStyle.java:123-156); edge written + `+0000`, quoted (edge/PureText.java:200-209) | via C01 | **4**: core/planner/BodyPlanner.java:75 (both method refs, :75-76); core/resolver/GraphEmission.java:1835,2927,2931 | 0 | format (in the resolver, phase H) | GraphKeyText 22; PlanStyle.java ~45; GraphEmission plumbing ~15; edge ~11 | PRESENTER | GraphEmission.java:2905-2910 refuses a null keyText |
| C07a | Admission of legend-engine's plan-text functions (`toSQLString`, `planToString`, `executionPlan`, DDL text, engine seed SQL, generated test-data plan): `PlanStyle.facet(UpstreamPlans)` core/planner/UpstreamPlans.java:23 | T04, N07, V08 | product refuses (PlanStyle.java:100-104); PURE_V1 refuses user calls (edge/PureText.java:278,284,329-336); UPSTREAM/ENGINE_* answer | via C01 | **2** (asked only to be refused): core/planner/PlanAllocations.java:113; tr/testplan/BodyDriver.java:866 | 0 | input (which functions a door admits) | edge PureText.refusePlanText ~9; ~4 call lines | DOOR'S INPUT (the query doors refuse the functions by name before the type-checker) | Edge-internal: edge/PureText.java:278,284 |
| C07b | The values of those functions: legend-engine's plan/SQL/DDL/seed text, `UpstreamPlans` members | T04, N07, V08 | product: none; edge `EnginePlans.FACET` (edge/EnginePlans.java:231-287) | via C01 (UPSTREAM, ENGINE_TESTS, ENGINE_PCT, HarnessText) | **8**: core/planner/PlanAllocations.java:115; core/planner/PlanTextRoutines.java:27; core/planner/BodyPlanner.java:314,331; tr/testplan/Seeds.java:153; tr/testplan/SeedSqlForms.java:39,51; tr/testplan/BodyDriver.java:81 | 0 | format (upstream's text as a value; test doors only) | core: UpstreamPlans 59, PlanTextRoutines 32, NativeFn JavaRoutine ~25; edge: EnginePlans 1007, PlanText 980, EngineSeedText 341, PlanEnumForm 295, EngineAllocations 177, EnginePlanRows 146, EngineParams 156, TestDataPlanText 116, PlanEnvelope 57, PlanNode 59, PlanConn 40 (3,374, shared with C14 and pure/v1's generatePlan route) | PRESENTER (the test door prints legend-engine's plan text from lite's plan, as data; the planner holds no facet) | `@OpenLine("B2")` on the kind |
| C08 | legend-pure-only texts: `PlanStyle.facet(PureOnlyTexts, refusal)` core/lowering/PureOnlyTexts.java, carried in core/lowering/Styled.java:28 | T05, N08, V09 | product: the call's refusal (core/lowering/TextRefusals.java); edge `EdgePureOnlyTexts.INSTANCE` | via C01 | **5**: core/planner/PlanEnv.java:179; core/lowering/Scalars.java:1427 (`toRepresentation`), 2595 (instance `toString`), 3160 (`format %r`), 3179 (`format` padding) | 0 | meaning (admission: refused by lite, answered at every edge door) | PureOnlyTexts 34; TextRefusals ~20; Styled ~5; edge/EdgePureOnlyTexts 134 | EDITION ROW (pure/engine editions' typer writes the core function; lite's refuses at the typer) | T05/N08 call it format, V09 meaning: the TEXT is a function-defined format (text rule item 1: SQL on every door); what differs by door is admission. `@OpenLine("B8")` |
| C09 | The engine-text assert arm: `answers/facet(EngineTestText)` tr/testplan/EngineTestText.java:20, gate tr/testplan/EngineTextGates.java:27; collector tr/testplan/TextCollector.java:16 (`BodyDriver.ExecEnv.engineText` / `appealOn`, tr/testplan/BodyDriver.java:63,65); `HostSides.Fold.EDGE_TEXT` tr/testplan/HostSides.java:41; the appeal gate by style identity `PureText.isEdgeStyle` (edge/PureText.java:99) / `HarnessText.isHarnessStyle` (ch/HarnessText.java:57) | T06, T44, T18(part), N15, N17, V10, V18(part) | answered only by HarnessText styles (ch/HarnessText.java:81,102,107 -> ch/EdgeEngineTestText.java); PRODUCT and PureText styles: no (PURE_V1 refuses by name) | D14 only | **29** deciding + 6 carry. tr (23 deciding): EngineTextGates.java:27,66,72; AssertVerdicts.java:302,764,792,799,802,869,873,874,878; DatabaseAsserts.java:624; JudgePlans.java:162; BodyDriver.java:757,761; EngineTextPlanning.java:130,136,148,154; HostSides.java:50; TestPlanner.java:158,212 (`textAppeals`). ch (6): SqlTextVerdicts.java:262,336,352,1422 (appeal gate by style identity), 314, 1431. Carry (6): EngineTextGates.java:32,39,46,53; EngineTextPlanning.java:43,47 | 0 | test-harness | tr: EngineTestText 53, EngineTextGates 83, EngineTextPlanning 204, TextCollector 39, Fold.EDGE_TEXT ~5 (384); ch: EdgeEngineTestText 160, SqlTextVerdicts 1616, SqlTextRuns 281, EngineTextJudgment 18, NotAConstant 23 (2,098) | HARNESS (one harness property; the test runner asks it, not the style) | A product (test-runner) interface whose one implementer is compatibility's; `@OpenLine("C4")`. Defect F06 (identity gate vs wrapped styles) |
| C10 | A list's text in SQL: `twoForm(ListTexts)` core/lowering/ListTexts.java:14 | T07, N11, V13 | `ProductListTexts` (JSON array); edge `PureListTexts` (`[a, b]`) | via C01 | **3**: core/planner/PlanEnv.java:182; core/lowering/Scalars.java:2524; core/lowering/TaggedLists.java:840 | 0 | format (in SQL) | ListTexts 21; ProductListTexts 34; Styled ~3; edge/PureListTexts 49 | PRESENTER (a final print at the edge; mid-chain is lite's text, a register row) | |
| C11 | A date-time literal's text in SQL: `twoForm(DateTimeTexts)` core/lowering/DateTimeTexts.java:15 | T08, N10, V12 | `Styled.LITE_DATE_TIMES` (DATETIME_TO_TEXT); edge `EdgeDateTimeTexts` (written + `+0000`) | via C01 | **2**: core/planner/PlanEnv.java:181; core/lowering/Scalars.java:3279 | 0 | format (in SQL) | DateTimeTexts 20; Styled.java:31-36 (6); edge/EdgeDateTimeTexts 30 | PRESENTER | core/lowering/ProductRelationText.java:381 pins PRODUCT (no decision); edge-internal edge/EdgePureOnlyTexts.java:79,129. T08 counted 5 (incl. those) |
| C12a | `LoweringForms.parsedDecimal` core/lowering/LoweringForms.java (interface :37) | T10, N09, V11 | product exact DECIMAL; edge `CAST(.. AS DECIMAL(5,2))` | via C01 (every edge style) | **1**: core/lowering/Scalars.java:2036 | 0 | meaning | ~25 core (member + ProductLoweringForms part); edge ~10 | EDITION ROW | Applied at legend-pure's door and on every database: defect F04. The six parts share one selection site, core/planner/PlanEnv.java:180 (counted once, under C12 "selection") |
| C12b | `LoweringForms.parsedJson` | T10, N09, V11 | plain cast; edge regex `}\s*{` -> `},{` then cast | via C01 | **1**: core/lowering/JsonLane.java:34 | 0 | meaning (json-simple's tolerance) | ~25 core; edge ~15 | EDITION ROW | |
| C12c | `LoweringForms.executeValues` | T10, N09, V11 | product: the array; edge: one element folded bare (`EdgeLoweringForms.oneBare`) | via C01 | **2**: core/lowering/Lowerer.java:1161,5027 | 0 | format (legend-engine's JsonBuilder cardinality rule: the answer's written shape) | ~35 core; edge ~30 | PRESENTER | N09/V11 say meaning, T10 format: the values are the same, only their JSON envelope differs -> format |
| C12d | `LoweringForms.objectReferenceConnection` | T10, N09, V11 | "" ; edge legend-engine's H2 test-connection JSON (whatever the database) | via C01 | **1**: core/lowering/Lowerer.java:1951 | 0 | format | ~20 core; edge ~20 | PRESENTER | |
| C12e | `LoweringForms.existsJoin` | T10, N09, V11 | EXISTS as lowered; edge join to the DISTINCT keys (`sql.ExistsJoins.rewrite`) | via C01 | **1**: core/lowering/Lowerer.java:2575 | 0 | sql-shape-only | ~49 core (member, ExistsSites 19, impl); edge ~10 | DELETED | T10 said meaning; the rewrite joins distinct keys (same answer by construction; register S367 per LoweringForms.java:28-31): N09/V11 right. core/sql/ExistsJoins.java (317) stays: ClickHouse's render uses it |
| C12f | `LoweringForms.whereZones` -> core/lowering/WhereZones.java:15 | T10, N09, V11 | appended predicates; edge/EngineWhereZones.java (conjuncts ordered by zone) | via C01 | **3**: core/lowering/Lowerer.java:2576 (`keysWhere`), 2660, 2669 (`merge`) | 0 | sql-shape-only | WhereZones 25 + product part ~24; edge/EngineWhereZones 80 (+20) | DELETED | |
| C12 (selection) | the six forms selected together: core/planner/PlanEnv.java:180 | T10, N09, V11 | -- | -- | **1** (mixed) | 0 | mixed | LoweringForms.java 66 + ProductLoweringForms.java 93 + edge/EdgeLoweringForms.java 105 (split across C12a-f) | DELETED (each part to its home) | |
| C13 | Test-data generator printing: `twoForm(TestDataPlanner.Printing)` core/testdatagen/TestDataPlanner.java:89 | T11, N12, V14 | `LitePrinting`; edge `TestDataRoutes.FUNCTION` (edge/TestDataRoutes.java:52), `ROUTE` (:110) | test planner via C01 (tr/testplan/TestPlanner.java:57-59); pure/v1 routes hand `ROUTE` directly (edge/TestDataRoutes.java:295) | **7**: tr/testplan/TestPlanner.java:57; core/testdatagen/TestDataPlanner.java:158,379,616,630,632,1349 | 1: edge/TestDataRoutes.java:295 | format (+ input: ROUTE's refusal of unidentified roots) | LitePrinting 65; Printing ~35; TestPlanner ~3; edge TestDataRoutes.java:52-135 (~85) | PRESENTER (the refusal to the route's input) | |
| C14 | Activity SQL text: `twoForm(ActivityTexts)` core/planner/ActivityTexts.java:18 | T12, N13, V16 | `PlanAllocations.LITE_ACTIVITY` (lite's SQL); edge `EnginePlans::activitySql` | via C01 | **1**: core/planner/PlanAllocations.java:187 | 0 | format | ActivityTexts 24; PlanAllocations.java:187-195 (9) | PRESENTER | edge code inside C07b's EnginePlans |
| C15 | Routing activity: `twoForm(RoutedQueries)` core/planner/RoutedQueries.java:17 | T13, N14, V15 | `NO_ROUTING_ACTIVITY` (null); edge `AggAwareActivities::routingActivity` | via C01 | **1**: core/planner/PlanAllocations.java:258 | 0 | format | RoutedQueries 24; ~8; edge/AggAwareActivities 276 | PRESENTER | null-as-product |
| C16a | The planner's edition object and its check against the typer's: `twoForm(planner.Edition)` core/planner/Edition.java:24 (`typedIn` :54); `PlanEnv.refuseAnothersEdition` core/planner/PlanEnv.java:202-205 | T14, T19 (note 8), V17, V17f | `LiteEdition.INSTANCE` (core/planner/LiteEdition.java:19); edge `PureTable.DOOR` (edge/PureTable.java:32); `EngineTable.DOOR` / `TESTS` / `PCT` (edge/EngineTable.java:91, 96, 101) | via C01 (edge/PureText.java:191,295,388) | **2**: core/planner/PlanEnv.java:188 (acquire), 204 (typed edition vs style's edition). **2 carry**: core/planner/ProductStatements.java:136; tr/testplan/TestPlanner.java:156 | 0 | dead-in-design (an interim guard: two carriers of one choice) | Edition/LiteEdition typedIn + PlanEnv.java:186-210 (~40) | DELETED (one carrier: the typer's edition) | The only read of the typer's edition after the type-checker |
| C16b | Where the audience's own code runs: `stampsOutsideStore`, `stampsTestBodies`, `constraintsOutsideStore`, `transformsOutsideStore` (core/planner/Edition.java:28-43) | T14, N20, N22(part), V17a, V17b, V17d | LiteEdition/PureTable: nothing stamped; EngineTable DOOR (stamps), TESTS (stamps, test bodies too), PCT (none) | via C01 | **9**: core/planner/ProductStatements.java:147,195,198,199,210; core/planner/BodyPlanner.java:203,216; core/planner/FramePlanner.java:154,191 | 0 | placement | ~100 core (Edition/LiteEdition members, ProductStatements stamping); edge ~30 | PLANNER (worked out from the program's shape for every program; no door switch) | Feeds C19 |
| C16c | Written feature flags honoured: `Edition.writtenFlagsRead` core/planner/Edition.java:45-48 | T14, T23(part), N20, N27(part), V17e | none; EngineTable `{CORRECT_SQL_SUBSTRING_INDEXING}` (all three) | via C01 | **1**: core/planner/ProductStatements.java:142 (:142-143; then `withWrittenFlags` :225-235) | 0 | meaning (input-carried) | ~30 core; edge ~5 | EDITION ROW (the engine edition's typer reads a written `withFeatureFlags` and writes the corrected-substring core function) | |
| C16d | Edition rows made per database: `Edition.rowsByDatabase` / `table(db)` | T14, N20, N22(part), V17g | LiteEdition/PureTable: one table; EngineTable: per the statement's database | via C01 | **2**: core/planner/PlanEnv.java:218,221 | 0 | database | ~37 core; edge ~10 | PLANNER (settled per statement from the statement's database) | |
| C17 | The edition's lowering table: `lowering.EditionTable` (`lowersAs`, `checks`, `emptyCellWord`) core/lowering/EditionTable.java:33, carried in `Styled.edition` | T15, N21, N22, V17h | `LiteEditionTable` (no rows, every check); edge `PureTable` (ties + empty-cell rows, every check); `EngineTable` per database (rows AS_GIVEN, CORRECTED, WHERE_WRITTEN, toString, toOne(empty), max/min of two; unchecked raise kinds edge/PureText.java:224-230) | C16d (core/planner/PlanEnv.java:216-222) | **7**: core/lowering/Scalars.java:367,1637,2370,2722; core/lowering/NamedRules.java:54; core/lowering/CastPolicy.java:179; core/lowering/ListEncodings.java:284. **4 carry**: core/lowering/Lowerer.java:2153,2304,4699,5124. **Edge-internal 10**: edge/EngineTable.java:254,263,278,286,303,312,314,331,342,344 (263/278/314 read C19's stamp, 344 reads C25) | 0 | meaning (+ database: rows answered per database; a query refused where a row is "not yet checked", edge/EngineTable.java:286-293) | EditionTable 56; LiteEditionTable 32; ~10 callers; edge: EngineTable 409, PureTable 101, UpstreamTies 86, EmptyCellTexts 56, PureText.java:28-93 (~65) | EDITION ROWS (each row an ordinary core function the typer writes; the per-database part settled by the planner) | THE main post-typer meaning switch |
| C18 | The rules the table names: `lowering.NamedRule` core/lowering/NamedRule.java:20 (20 constants) | T16 | SUBSTRING_AS_GIVEN ... EXTREME_OF_TWO_IN_THE_DATABASES_TYPE | named only by edge tables (edge/EngineTable.java, UpstreamTies, EmptyCellTexts) | **2**: core/lowering/NamedRules.java:32 (20-arm switch); core/lowering/Scalars.java:2382 (:2381-2384) | 0 | meaning | NamedRule 149; NamedRules 99; MIR variants only these rules write (`SqlFn.SUBSTRING_AS_GIVEN`, `SqlFn.DECIMAL_RAW`, render arms; ~47 lines in ~35 files, scan 1's measure); helpers ~60 | EDITION ROWS (each named rule becomes a core function the typer writes; enum and switch deleted) | No product door names a rule |
| C19 | The "outside any store" stamp: `TypedNativeCall.outsideStore` core/compiler/spec/typed/TypedNativeCall.java:39 (record component; `stampedOutsideStore` :57); `resolver.StampedCode` core/resolver/StampedCode.java:16 | T17, N23, V17c, V17d(part) | false / true | made from C16b | **4** deciding: core/lowering/Lowerer.java:449 (empty-side equality by place); core/resolver/ClassSources.java:208,215,814 (constraints / transforms stamped). **Edge-internal 3**: edge/EngineTable.java:263,278,314. **10 carry** (post-typer rebuilds copying the flag): core/lowering/DateShifts.java:222; core/resolver/ChainNormalizer.java:146,188; DriverPkAppend.java:80; SubQueryLift.java:99; TemporalFrame.java:2690; SyntheticHeads.java:1651; Substitution.java:805; GraphEmission.java:2783; StackBuilder.java:1723 | 20 at G-half (10 stamping: core/compiler/spec/UserCallInliner.java:204,211,220,275,279,301,358,425,433; ExecuteChainAssembly.java:526; 10 copies: IfChecker.java:168; TdsDesugars.java:739; EqualityClasses.java:61; ResultEnvelopeSplice.java:234,352; LiteCrossTypeRule.java:256; UserCallInliner.java:1064,1994; Typer.java:351; NavigateChecker.java:324) | placement (feeding meaning) | StampedCode 20; TypedNativeCall stamp ~15; UserCallInliner stamping ~60; ClassSources ~20; 20 copy tokens | PLANNER (placement from the shape; the field every rewrite must carry deleted) | T17 counted 21, N23 15, V17c 7: see 1b. T17 missed three copies (UserCallInliner.java:1994, Typer.java:351, NavigateChecker.java:324) |
| C20 | The type-checker's edition: `compiler.spec.edition.Edition` core/compiler/spec/edition/Edition.java:25; `EditionRules` :25; `TypedQuery.inEdition` core/TypedQuery.java:60 | T19, N24, V01 | LITE, PURE, ENGINE | LITE: D1-D4, D8, D11, D13, D16 (defaults core/compiler/spec/SpecCompiler.java:54, Typer.java:139, Compiler.java:980,1036,1042,1058). PURE: D9, D12 (edge/PureComparisons.java:29). ENGINE: D5-D7, D10, D14, D15 (edge/EngineComparisons.java:24,35,41; edge/ModelInput.java:44,67) | **0** (its one post-typer read is C16a's core/planner/PlanEnv.java:203-204) | 8 at the typer: core/compiler/spec/edition/EditionRules.java:41,55; Typer.java:306,331,1369; SpecCompiler.java:60,349; EvalChecker.java:101. 6 door setters (edge) + 5 entries | meaning | Edition 32; EditionRules 61; TypedQuery.inEdition ~20; Compiler overloads ~40; Typer.doorsOwn ~25; edge PureComparisons 42, EngineComparisons 43 | KEEP (the edition, read by the type-checker alone) | V01's 20 includes CrossTypeRule calls (C21) and core/lowering/AsWritten.java:51 (a function-id registry, not an edition read) |
| C21 | Cross-type comparison rule: `CrossTypeRule` core/compiler/spec/CrossTypeRule.java:35 | T20 | `LiteCrossTypeRule.INSTANCE` (compile error); `PureCrossTypes.RULE` (false / -1); `CrossTypeRule.AS_WRITTEN` | from C20 (EditionRules.java:40-45); `SpecCompiler.unchecked` (SpecCompiler.java:78) | **0** | 15 at the typer: Typer.java:302,308,314,357,367,372,374,383,386,390,397,405; SpecCompiler.java:78,370; UserCallInliner.java:450 | meaning | CrossTypeRule 110; PureCrossTypes 131; LiteCrossTypeRule 275; TypedCrossTypeComparison 102; TypedRunTimeComparison 86 | KEEP (edition rows at the typer) | |
| C22 | The door comparison functions: `builtin.Comparisons` core/builtin/Comparisons.java:64 (`readByADoor` :148, `doors` :153, `emptySideByPlace` :158, `lites` :164, `asWritten` :170, `asWrittenInPlace` :180); natives `Pure.Lite.*_AS_WRITTEN*` | T21, N24(part), V01(part) | lite's own `==`, `eq`, `<`, `in`, ...; PURE `*AsWritten`; ENGINE `*AsWrittenInPlace` | from C20 | **0** (core/lowering/AsWritten.java:51-52 registers rules by function id; core/lowering/Lowerer.java:449 counted in C19) | 7 at the typer: Typer.java:337; EditionRules.java:57,58; EqualityClasses.java:58,135,170,237 | meaning | Comparisons 216; AsWritten 276; Pure ids ~86 | KEEP (the edition made into ordinary core functions: the design's own form) | |
| C23 | Grammar level: `parser.GrammarLevel` core/parser/GrammarLevel.java:32; `IslandLanguage.liteExtension` core/protocol/spec/IslandLanguage.java:41; `ConnectionSectionGrammar.LITE_DATABASE_TYPES` :52 | T22, N25, N26(part), V22 | LEGEND_PLATFORM, LEGEND_LITE, LEGEND_ENGINE | LITE: core/Compiler.java:38,45,86,110,182,308; door/Parse.java:56,79; ide/ModelOrchestrator.java:106,140; builtin/SystemMetamodel.java:1509. ENGINE: parser/PmcdParser.java:47; parser/SpecParser.java:319,338; the section SPI entries. PLATFORM: builtin/Prelude.java:56; builtin/Pure.java:150,321,999 | **0** | 63 in the parser (35 `refusesPlatformDialect`, 28 `refusesLiteExtensions`; the three scans' identical lists, recounted: 63) | input | GrammarLevel 46; IslandLanguage ~5; ~40 threading parameters | KEEP (the door's input reader) | pure/v1 compiles models in LEGEND_LITE: defect F02. The SPI section entries hard-wire LEGEND_ENGINE and are reached from PmcdParser.java:282-298 (already ENGINE): not a defect |
| C24 | Source spans kept in grammarToJson: `door/Parse.java` json vs `stripAll` (:57-59, :80-82) vs edge/EngineGrammar.java (`EngineSpans.withoutSpans`) | N26, V42 | strip all; legend-engine's kept spans | D1 vs D5 (edge/PureV1Routes.java:130,136,296) | **0** | 4 at the door: core/door/Parse.java:59,82; edge/EngineGrammar.java:21,27 | format | edge EngineGrammar 38, EngineSpans 225; ~5 core | PRESENTER (already at the door) | switch by method name |
| C25 | legend-engine's execution feature flags: `platform.Feature` core/platform/Feature.java:19 (5 constants); `lowering.FeatureRules` core/lowering/FeatureRules.java:40 | T23, N27, V20 | PUSH_DOWN_ENUM_TRANSFORM, VARIANT_TYPE_AS_INPUT, LEGACY_SQL_NULL_UNSAFE_EQUALS, CORRECT_SQL_SUBSTRING_INDEXING, USE_DB_NATIVE_IMPLICIT_NULL_ORDERING | the query (an execute's context; `withFeatureFlags`, read only at C16c's doors); `Execution.run` / `ExecuteOptions.withFeatures` callers; edge/EnginePlans.java:398 adds PUSH_DOWN | **4**: core/lowering/Lowerer.java:230 (`requireConsumed`), 232, 428 (null-unsafe `=`); core/lowering/Scalars.java:2389 (`FeatureRules.select`). **1 carry**: core/planner/BodyPlanner.java:93-97 (merge). **Edge-internal 4**: edge/EnginePlans.java:187,398,1004; edge/EngineTable.java:344 | 2 at the typer: core/compiler/spec/typed/ContextReading.java:423,429 | meaning (input-carried, on every door) | Feature 52; FeatureRules 133; Lowerer ~10; ContextReading ~40; BodyPlanner ~10 | EDITION ROW (the typer turns a flagged construct into its core function; no flag reaches the lowering) | VARIANT_TYPE_AS_INPUT and USE_DB_NATIVE_IMPLICIT_NULL_ORDERING are refused by name (FeatureRules.java:117-124). PUSH_DOWN_ENUM_TRANSFORM: see F13 |
| C26 | The judge: `PlanningOptions.JudgeMode` tr/testplan/PlanningOptions.java:51 -> the plan's `TestPlan.Judge` tr/testexecutionplan/TestPlan.java:79; its audience link `refuseTheDatabaseJudgeInCompatibility` tr/testplan/TestPlanner.java:73-80 | T24, T18(part), N19, N32, V23 | HOST, DATABASE, BOTH (plan: HOST, DATABASE, AGREEMENT) | HOST default (tr/testdoor/ExecuteOptions.java:32); D12, D14 HOST forced; D13 BOTH | **14** (tr): planning TestPlanner.java:37,74,180 (:124 reads), AssertVerdicts.java:413,1543; the plan's judge at run TestPlanner.java:98,103; tr/testexec/TestRun.java:90,164,200,272,279; tr/testexec/TestRunner.java:206,221 | 0 | test-harness | enum + BOTH split + refusal ~15 | KEEP (the judge choice: the test runner's; the audience link at TestPlanner.java:74 goes, the door's harness property names its judge) | Harness: pct/channelb/ChannelB.java:357,500,508-525; spec/rcorpus/MinimalCorpus.java:336-355 (H05); LeanSqlCorpusTest.java:53; DoorParityCorpusTest.java:75; crtest/testing/EdgeProgram.java:69 |
| C27 | The SQL-text ledger recorder: `testexecutionplan.Edge` tr/testexecutionplan/Edge.java:16; exec hooks `ProgramRunner.ProgramSink.seeded/effectRan` core/exec/ProgramRunner.java:138,142 | T25, N33, V24 | `NoEdge.NONE` (tr/testexecutionplan/NoEdge.java:16); ch `CompatEdge` | `ExecuteOptions.NONE`; `ExecuteOptions.recording(...)` (tr/testdoor/ExecuteOptions.java:94); D12, D14 (test code only) | **8** (tr): tr/testplan/TestDoor.java:158,160,164; tr/testexec/TestRunner.java:188,499,511,531,537. **2 carry** (exec hook calls): core/exec/ProgramRunner.java:614,628 | 0 | test-harness | tr: Edge 42, NoEdge 48, TestRunner.java:494-540 (~45), TestDoor.java:155-166 (~12), exec hooks ~8; ch: CompatEdge 157, RawLedger 141, EffectTexts 28, RefereeLoad 34 | HARNESS | exec carries two no-op default callbacks whose only use is this ledger |
| C28 | The run hook (appeals, referee, printed sides): `testexec.EdgeRun` tr/testexec/EdgeRun.java:16 -> `EdgeHearing` tr/testexec/EdgeHearing.java:23; exec hook `ProgramSink.writing` core/exec/ProgramRunner.java:146 | T26, N34, V25 | `NoEdgeRun.NONE`, `NoEdgeRun.with(forms)` (tr/testexec/NoEdgeRun.java:27,33); ch `AppealRun.with(referee or null)` -> `Appeals` | tr/test/Audience.java:38-39; cr/EngineProjectAudience.java:33; cr/ServiceTestRunner.java:292; selected tr/test/PureTestRunner.java:316 (C30); harness ChannelB.java:482, MinimalCorpus.java:630 | **14** (tr): tr/testexec/TestRunner.java:108,111,128,134 (open, listener, afterFailure, decide), 411,413,418,420 (the printed sides handed to the edge's printer); tr/testexec/BodyRun.java:49,78,83; tr/testexec/NoEdgeRun.java:47; tr/testexec/IsolatedRun.java:79,121 (REFEREED reports). **3 carry** (exec hook calls): core/exec/ProgramRunner.java:595,609,624 | 0 | test-harness (printed sides: format) | tr: EdgeRun 25, EdgeHearing 90, NoEdgeRun 109, BodyRun ~40, exec hook ~4; ch: Appeals 356, AppealRun 34, Appeal 173, AppealJson 255, PlannedAppeals 56, SqlReplayReferee 173, SqlTextReferee 257 | HARNESS (appeals/referee); the printed-side hand-off is the PRESENTER's (print rule) | N34's TestPlanner.java:158,212 belong to C09; PureTestRunner.java:395 is a listener callback, not a decision; ch/SqlTextRuns.java:123 is implementation |
| C29a | The host judge's equality by audience: `HostForms.exactNumbersByValue` tr/testexec/HostForms.java:13 (held by `HostRules` tr/testexec/HostRules.java) | T27, N35, V26 | `LiteHostForms.STRICT` (true); cr `CompiledPureHostForms.INSTANCE` (false) | through C28's hearing: NoEdgeRun.java:27; HostRules.java:15; ch/Appeals.java:151-152; cr/EngineProjectAudience.java:33 | **2**: tr/testexec/Equality.java:170,302. **1 carry**: tr/testexec/HostJudgments.java:288 | 0 | meaning (the host judge's verdict on `1 == 1D` and on ties) | HostForms 30; LiteHostForms 47; HostRules 20; Equality branches ~10; cr/CompiledPureHostForms 59 | EDITION ROW (the host judge judges the comparison function the typer wrote, not a per-door form) | the one Java verdict that differs by audience |
| C29b | The words of a caught error: `HostForms.caught` | T27, N35, V26, V31(part) | lite's message; legend-pure's `PureMessages.compile` | as C29a | **1**: tr/testexec/BodyRun.java:44 | 0 | format | (in C29a's files) | PRESENTER | |
| C30 | The test audience bundle: `test.Audience` tr/test/Audience.java:19 (`TestObserver.audience` tr/test/TestObserver.java:44) | T28, N36, V27 | `Audience.PRODUCT` (:31); cr `EngineProjectAudience.INSTANCE`; the corpus's anonymous one (spec/rcorpus/MinimalCorpus.java:602, test code) | tr/test/TestObserver.java:73-74 (PRODUCT); D14, D15 | **4**: tr/test/PureTestRunner.java:237,303 (`admitted`), 315 (`options`), 316 (`edgeRun`) (chosen :282) | 0 | test-harness (+ input via `admitted`) | Audience 47; TestObserver ~6; cr/EngineProjectAudience 40 | HARNESS (THE one property naming the door; `admitted` is the door's input) | EngineProjectAudience has test callers only |
| C31 | Opaque compatibility data in the test plan: `testexecutionplan.Extension` tr/testexecutionplan/Extension.java:14, `ExtensionCodec` :16 (ServiceLoader), `HostJudgment.EdgeJudged` tr/testexecutionplan/HostJudgment.java:295, `TestPlan.extensionsByStep/ByVerdict` | T29, N16 | none in product; ch `Appeal`, `EffectTexts`, `EngineTextJudgment`, `RefereeLoad`; cr `PrintedSides`; codec ch/EdgeCodec.java | ch (CompatEdge, EdgeEngineTestText, SqlTextVerdicts.java:263); cr/UpstreamPrints.java:635 | **14** (tr): tr/testplan/AssertVerdicts.java:173,1379; tr/testexecutionplan/TestPlanJson.java:166,377,389; HostJson.java:618,1066,1116; NamedExtensions.java:33,79; Verdicts.java:79; tr/testplan/HostAsserts.java:231; tr/testexec/AssertRuns.java:44; tr/testexec/HostJudgments.java:309 | 0 | test-harness | Extension 15; ExtensionCodec 23; NamedExtensions 133; EdgeJudged + JSON ~30; TestPlanJson codec ~50; ch/EdgeCodec 274 | HARNESS | a product type with no product implementer |
| C32 | The print rule's typed note: `compiler.spec.typed.TypedPrinted` core/compiler/spec/typed/TypedPrinted.java:21 (`Print` :22); plan side `TestPlan.Side.Printed` | T30, N37(part), V29(part) | none in product; cr `PrintedSides` print record | built at the door: cr/UpstreamPrints.java:635 (`marked`) via C30's `admitted`, ChannelB.java:344,476 | **7** deciding + 2 carry. core: lowering/Lowerer.java:4032, lowering/CollectionLanes.java:193 (product lowering refuses a note). tr: testplan/JudgePlans.java:230,308; testexec/TestRunner.java:393,394,409. Carry: tr/testplan/HostSideBatching.java:201; tr/testexecutionplan/TestPlanJson.java:291 | 1 at the typer: core/compiler/spec/OrderView.java:137 | format | TypedPrinted 46; Side.Printed ~20; print branches ~50; cr: PrintedSides 381, UpstreamPrints 867; edge: PrintedRelations 974, PrintTail 312, JsonWalk 317, PureRelationText 268, PureValueText 181 | KEEP as the print rule (door's input marks, the test runner carries data, the door's PRESENTER prints) | Keyed by a typed note, not by who is asking |
| C33 | The print-strip rule per door: `PrintedRelations.lift(query, values)` / `side(e, values, lets)` edge/PrintedRelations.java:208-275 | N38, V29(part) | values=true (legend-pure: value prints, the tail, a plain sort); false (legend-engine: relation prints and replaces only) | true: pct/extension/PctPlanRoute.java:169 (D9), cr/UpstreamPrints.java:264,304,488,569,773 (per assert form, D12/D14/D15); false: edge/PureV1Routes.java:279,330, edge/HostAnswers.java:315, cr/UpstreamPrints.java:756,757,779 | **0** | 7 at the door: edge/PrintedRelations.java:221,270,626,629,642; refusal of an unlifted print edge/PureV1Routes.java:366-370, edge/HostAnswers.java:311 | input (+ format) | (in C32's PrintedRelations) | DOOR'S INPUT (each door its own strip rule) | Runs on the typed query before planning. UpstreamPrints picks `values` per assert form, the same for every compatibility door (scan 3's U6: real; a ruling) |
| C34 | A cell's text in the product writers: `result.CellText.Forms` core/result/CellText.java:52 | T31, N28, V30(part) | `CellText.PRODUCT` (:62); edge `Presenter.LEGEND_PURE` (edge/Presenter.java:171) | core/server/LiteV1Planning.java:289; core/result/ArrowWriter.java:66 (PRODUCT); edge/HostAnswers.java:86; edge/EngineAnswers.java:85,89 | **5**: core/result/CellText.java:84,88,97,183,209. **1 carry**: core/result/ArrowWriter.java:431 | 0 | format | CellText.Forms + PRODUCT ~25; edge Presenter.LEGEND_PURE ~60 | PRESENTER (the edge's own writer; the product writer takes no audience form) | |
| C35 | Writer hooks only edge writers use: `ResultSink.execution/planned/needsAPlan` core/result/ResultSink.java:28,36,41 | T32, V30(part) | product writers (no-op defaults); edge `PureV1Writer`, `PureRelationTextWriter`, `EngineAnswers.Planned`, `TestDataRoutes.OneText`, `PrintedRelations.Witnessed`; cr `TdsObjectsWriter`, `ServiceTestRunner.ServiceAnswer` | edge/PureV1Routes.java:341,353,414; edge/TestDataRoutes.java:485; cr/ServiceTestRunner.java:294,528-536 | **4**: core/result/Output.java:51,53; core/exec/ProgramRunner.java:202; tr/testexec/TestRunner.java:38 | 0 | format | ResultSink defaults ~25; calls ~12; edge PureV1Writer 436, PureRelationTextWriter 141, EngineAnswers 160; cr TdsObjectsWriter 95 | PRESENTER | |
| C36 | Which doors a server serves: `server.LegendHttpServer.Mount` core/server/LegendHttpServer.java:85, `Routes` :62, `MountProvider` core/server/MountProvider.java:15 | T33, N29, V34 | `LITE`; edge `EdgeServer.UPSTREAM` via `EngineMount` | `--engine legend-engine` (LegendHttpServer.java:606,619); `EdgeServer.main` | **0** | 6 at server start: LegendHttpServer.java:128,129,371,606,633,638 | input (which doors exist) | MountProvider 22; Mount/Routes ~40; edge EdgeServer 125, EngineMount 27 | KEEP (door registration) | V34 calls it not an audience switch; it decides only which doors exist |
| C37 | pure/v1-only guard: `PureText.requirePureV1` edge/PureText.java:398-403 | T18(part), N18, V18(part) | PURE_V1 / refused | the host routes | **0** | 2 at the door: edge/HostAnswers.java:252,307 | input | ~11 edge | DELETED (with the style) | identity check on an object |
| C38 | Compile-error words: `Compiler.compileErrors(..., words, ...)` core/Compiler.java:1041-1076 (and `compileAllBodies`) | N31, V31(part) | `LiteV1Api.refusal(e).json()`; `PureMessages::compile` | core/server/LiteV1Planning.java:54; edge/PureV1Routes.java:194 (also edge/ModelInput.java:44,67) | **3**: core/Compiler.java:1006,1019,1074 (`words.apply`) | 2 setters | format | ~15 core plumbing; edge/PureMessages 180 (shared with C29b, ch/Appeals.java:274, cr/ServiceTestRunner.java:216,277,301) | PRESENTER (the door words lite's typed error after the compile) | Harness: pct/extension/PctPlanRoute.java:107-110 (`Audience.words`), PctExecuteNative.java:187 |
| C39 | Saved-query refusal words: `SavedQueries.answer(..., words)` core/queries/SavedQueries.java:129,197 | N30 | `SavedQueries.LITES_WORDS`; `EdgeServer::storeWords` (+ `StoreWords.engineShape`) | core/server/LegendHttpServer.java:276; edge/EdgeServer.java:33-34 | **1**: core/queries/SavedQueries.java:295 | 0 | format | ~10 core; edge/StoreWords 112 | PRESENTER | edge/EdgeServer.java:120 is the edge's envelope (implementation) |
| C40 | Corpus run configuration: `PlanningOptions.catalogPreloaded` tr/testplan/PlanningOptions.java (`withCatalogPreloaded` :57) | V36 | false; true | D14 only (spec/rcorpus/MinimalCorpus.java:355 -> tr/test/PureTestRunner.java:149) | **2**: tr/testplan/BodyDriver.java:203,630. **1 carry**: tr/testplan/TestPlanner.java:206 | 0 | test-harness (run configuration) | ~15 tr | HARNESS | |
| C41 | Test-body rewrites at the compatibility door: `UpstreamTestBodies.admitted` / `admittedForPure` cr/UpstreamTestBodies.java:51,57 (5 passes, `rewritten` :63-67) | V28, N37 | none; legend-engine's reading; legend-pure's reading | C30's `admitted` (D14, D15); ChannelB.java:344 (D12); EdgeProgram (test) | **0** | 5 at the door (rowsOrderFree, joinsOrderFree, jsonGoldensCleaned, countedAsOne, lineageGoldensAsLines) | input | cr UpstreamTestBodies 561, LineageTreeLines 199 | KEEP (the door's input) | `admittedForPure` applies the legend-engine rewrites too: F10 |
| C42 | `testexecutionplan.JsonGrammar` tr/testexecutionplan/JsonGrammar.java:15 | T37 | only `JudgeJson.STRICT` (tr/testexecutionplan/JudgeJson.java:14) | hard-coded tr/testexec/HostJudgments.java:307 | **2** (one variant): tr/testexec/HostJudgments.java:833,838 | 0 | dead | JsonGrammar 20 | DELETED | javadoc still calls it a two-form kind |
| C43 | The `PlanStyle` parameter of `JudgePlans.shapeOf` (tr/testplan/JudgePlans.java:304) and `EngineTextPlanning.shapeOf` (tr/testplan/EngineTextPlanning.java:166) | V40 | -- | callers tr/testplan/HostAsserts.java:523, ch/SqlTextVerdicts.java:1455 | **0** (never read) | 0 | dead | ~3 | DELETED | |
| C44 | `parser.EngineQuirks.RELATIONAL_ARITH_MISASSOCIATION` core/parser/EngineQuirks.java:58 | T43, N50 | constant `true` | nobody | 0 | 1 in the parser: core/parser/OperatorParts.java:119 | dead (a constant flag; not an audience switch) | EngineQuirks 59 (mostly javadoc) | DELETED (inline the constant) | Its javadoc (EngineQuirks.java:34-41) records this as legend-pure's association too, Pure's definition: N50's "a legend-engine meaning applied to every door" is not a defect |

### 1b. Facts the scans disagreed on, settled in the code

1. `PlanStyle.PRODUCT` is declared at core/database/PlanStyle.java:87 (T01 said :86, N01 :93).
2. The stamp: `TypedNativeCall.outsideStore` is the record component at :39 (T17 right); :57 is `stampedOutsideStore` (N23).
   Its sites: 1 deciding read in the product lowering (Lowerer.java:449) + 3 in the edge's table (EngineTable.java:263,
   278, 314) + 3 resolver stamping lines (ClassSources.java:208, 215, 814) + 10 G-half stamping lines + 20 copies (10 after
   the typer, 10 in `compiler/`). T17's 21 = 4 deciding + 17 copies (missed UserCallInliner.java:1994, Typer.java:351,
   NavigateChecker.java:324); N23's 15 mixes the inliner's writers with one reader; V17c's 7 is a subset.
3. Typer edition sites (T19 10, N24 15, V01 20): the edition itself is read at EditionRules.java:41, 55; Typer.java:306,
   331, 1369; SpecCompiler.java:60 (+ `doorsOwn` callers SpecCompiler.java:349, EvalChecker.java:101) = 8 at the typer,
   and once after it (PlanEnv.java:203-204). The rest of N24/V01's lists are `CrossTypeRule` calls (C21);
   AsWritten.java:51 is a function-id registry; PureComparisons.java:30-33 is the door.
4. Judge sites (T24 6, N32 14, V23 5): all 14 are real. T and V counted the `JudgeMode` reads at planning; N also counted
   the BOTH split (TestPlanner.java:98, 103) and the plan's `TestPlan.Judge` read at run (TestRun.java, TestRunner.java).
5. Run-hook sites (T26 18, N34 7, V25 15): N34's lines are mostly others' (TestPlanner.java:158, 212 are C09's
   `textAppeals`; PureTestRunner.java:395 is a listener callback; ch/SqlTextRuns.java:123 is an implementation); the union
   used here is 14 in the test runner + 3 exec hook calls.
6. H2 settings sites (T09 3, N04 12, V04 8): one decision (H2.java:243), the rest is plan data the planner copies
   (Targets.java:84; V's :83 is the same statement) and exec applies (5 lines), plus harness (N04's 5 test lines).
7. Dialect hook sites (T01 10, N02 8, V03 9): T counted Compiler.java:959 (PRODUCT fixed) and PlanMaker.java:217 (a
   class compare inside the PRODUCT-only snapshot road: OutputPlan.java:101-103) -- neither is an audience decision; N
   counted a harness line; V counted the edge/harness switches (implementations). Product: 7 dialect selections + the
   memo key PlanMaker.java:1324.
8. `existsJoin`: sql-shape-only (N09, V11), not meaning (T10): EdgeLoweringForms.existsJoin calls `ExistsJoins.rewrite`
   to a join on the DISTINCT keys; LoweringForms.java:28-31 records the ruling (register S367).
9. `executeValues`: format (T10), not meaning (N09, V11): legend-engine's JsonBuilder writes one element bare; the
   values do not change.
10. `PureOnlyTexts`: format of the text (T05, N08) but the door difference is admission (V09): filed as meaning.
11. `UpstreamPlans` facet: split into admission (input, C07a) and the text (format, C07b); the three scans each named one
    side.
12. H2 settings' kind: connection (T09, N04), not meaning (V04): ExecutionPlan.java:1110-1114 says lite writes every
    null's order; whether MODE=LEGACY changes an answer is not verified.
13. `PURE_V1.answers` (N01 "true for every declared kind", V10 "refused by name"): both right --
    edge/PureText.java:249-258 answers true for the two KINDS and throws for any other kind (EngineTestText).
14. `PlanMaker.runtimeTarget` (V44 "no caller, dead"): no main caller, but two test callers
    (ktest/server/PostgresArmTest.java:74, ktest/server/ServerSessions.java:16).
15. GrammarLevel: 63 sites, all three scans agree; recounted 63.
16. T08 counted 5 date-time text sites (incl. ProductRelationText.java:381, a fixed PRODUCT form, and two edge lines);
    the decisions are 2.

### 1c. Harness-only mechanisms (test code; not in the product totals)

| ID | Mechanism | Found by | Sites | Kind | Fate | Note |
|---|---|---|---|---|---|---|
| H01 | PCT channel A audience: `-Dpct.audience`, `-Dpct.channela.rules` -> `PctPlanRoute.Audience` pct/extension/PctPlanRoute.java:84-131 | N39, V38 | 10: PctPlanRoute.java:97,108,126,130,146,157,168,169; pct/Test_LegendLite_Engine_PCT.java:60; pct/LiteRulesLedger.java:51 | test-harness | HARNESS (the one property) | picks style, edition, words, print lift (D9/D10/D11) |
| H02 | PCT channel B rules: `-Dpct.channelb.rules` pct/channelb/ChannelB.java:455-467 | N40, V38 | 12: ChannelB.java:379,458,476,482,511,527; ChannelBLane.java:67; ChannelB{Essential,Grammar,Standard,Relation,Unclassified}Test.java (5) | test-harness | HARNESS | set also by PctRatchets.java:43 |
| H03 | Channel B measurement switches `-Dpct.channelb.twice`, `-Dpct.channelb.judgeSql` | N41, V38(part) | 2: ChannelB.java:278,284 | test-harness (measurement) | keep (harness) | |
| H04 | Edge-test door `-Dlegend.edge.program.door=engine` crtest/testing/EdgeProgram.java:27 | N42 | 3: EdgeProgram.java:31,37,42 | test-harness | HARNESS | |
| H05 | Corpus judge `-Dlegend.judge.mode` | N43, V38 | 2: spec/rcorpus/MinimalCorpus.java:336-343; MinimalCorpusTest.java:489-490 | test-harness (+ dead branch) | HARNESS | the `both` branch at MinimalCorpusTest.java:490 is unreachable (F12) |
| H06 | Lane database `-Drcorpus.backend`, `LEGENDLITE_PCT_BACKEND`, `-Dlegend.test.lane` | N44, V38 | 4: MinimalCorpus.java:497; PctBackend.java:37,47; ktest/testing/LaneFloor.java:58 | database (not an audience) | keep | ANDed with H02 in 6 places |
| H07 | Golden-net recorders `-Dlegend.edge.answers/activities/oneplan/channelb` | N45 | 7: pct/extension/PctCaseRecorder.java:67,79,82,87,137,155; ChannelBDiff.java:36 | test-harness (recording) | keep | `onePlan` measurement: F07 |
| H08 | Door-parity substitutions `DoorParity.Observed` crtest/doorparity/DoorParity.java:349-460 | N46 | 16 (DoorParity.java and DoorParityCorpusTest.java:44,94) | test-harness (measurement) | keep (rebuilt over the new homes) | F06 |
| H09 | `-Dpct.engine.suite` | N48 | 1: pct/Test_LegendLite_Engine_PCT.java:48 | test-harness | keep | |
| H10 | `-Dpct.oracle.<suite>` | N49 | 1: pct/channelb/ChannelBLane.java:74 | test-harness | keep | |
| H11 | `MinimalCorpus.refereeLane()` spec/rcorpus/MinimalCorpus.java:503-505 | N51 | 2: MinimalCorpus.java:569; MinimalCorpusTest.java:938 | dead (always false) | DELETED | verified: TestBackends.java:102-130 never names RefereeBackend |
| H12 | `PctBackend.throughThePlan()` pct/extension/PctBackend.java:56 | N52 | 0 (no caller) | dead | DELETED | verified |

### 1d. Examined and not an audience switch (listed so the totals can be checked)

| ID | Mechanism | Found by | Why not | Sites after the typer |
|---|---|---|---|---|
| NA01 | `planner.QueryDoor.TestOnly` core/planner/QueryDoor.java:43 | T36 | product query door vs the test runner (both lite's) | 4 core (PlanMaker.java:99; ProductStatements.java:517; Compiler.java:942; PlanAllocations.java:341) + edge/TestDataRoutes.java:356,395 |
| NA02 | `platform.PlanOption.DETERMINISTIC_AS_OF` core/platform/PlanOption.java | T41, V21 | a product planning option any caller may set (PCT sets it) | 2 (core/lowering/Lowerer.java:225,3336) |
| NA03 | Unchecked typing `SpecCompiler.unchecked` core/compiler/spec/SpecCompiler.java:77 | V02 | an "already checked" reading (Compiler.java:938, TypedQuery.java:68, tr/testplan/ProgramFacts.java:108) | 0 (typer) |
| NA04 | `ProductRun.Establish` core/exec/ProductRun.java:36 | V32 | the same for every audience | 2 |
| NA05 | Project databases vs a given session (`projectPlan` / `executionPlan`) | V33 | server vs tab, not audience | 2 |
| NA06 | `LiteV1Api.Models` COMPILED/HELD | V35 | placement of a model, not audience | 1 |
| NA07 | `executionplan.DataStores` | V37 | where a CSV file is read | 0 |
| NA08 | `renderStyle` / `/query/print` style (edge/PureV1Routes.java:83-88,232-240; core/server/LiteV1Planning.java:76-78) | V41 | an option within one door | 2 |
| NA09 | Serialization format (`ARROW_IPC`, json/arrow) | V43 | an option within one door | 2 |
| NA10 | Fixed PRODUCT roads (PlanMaker.java:202,216,525; OutputPlan.java:103; Compiler.java:957-960; lowering/SeedableLets.java:43; ProductRelationText.java:381,386) | V44, N | no branch | 0 |
| NA11 | `Failure.Kinded` tr/testexecutionplan/Failure.java:98 | T38 | a generic exception-kind hook | 1 |
| NA12 | `AssertListener` | T39 | a generic listener | 0 |
| NA13 | `sql.SqlRewriter` (edge/InProtocol.java:74, edge/PlanVariables.java:23) | T40 | a generic visitor the edge uses | 0 |
| NA14 | `planner.OutputPlan.Mode` | T42 | a write mode | 2 core + wasm |
| NA15 | Diagnostics properties and env (`legend.plan.roundtrip`, `LEGEND_LITE_*`, `LL_*`, ...) | N, V45 | debug only | 0 |

## 2. Coverage cross-check

Mechanisms only one scan found (each checked in the code):
- Scan 1 only: C35 ResultSink hooks (T32; V30 named the writers, not the hooks) -- real (core/result/ResultSink.java:28-41,
  Output.java:51,53). C42 JsonGrammar (T37) -- real, one implementer. C31 the Extension codec (T29; N16 saw only the
  EdgeJudged variant) -- real. NA01 QueryDoor.TestOnly, NA11-NA14 -- real types, not audience switches.
- Scan 2 only: C39 saved-query words (N30) -- real (SavedQueries.java:129,197,295; LegendHttpServer.java:276;
  EdgeServer.java:33-34). Harness H03 (measurement), H04 (edge-test door), H07 (recorders), H08 (DoorParity), H09, H10 --
  real, test code. H11 `refereeLane` -- real and always false. H12 `throughThePlan` -- real, no caller.
- Scan 3 only: C40 `catalogPreloaded` (V36) -- real (corpus-only run configuration). C43 the dead `PlanStyle` parameter
  (V40) -- real. NA03 unchecked typing (V02) -- real, used also by tr/testplan/ProgramFacts.java:108, which scan 3 missed.
  NA04-NA09 -- real, not audience.

"Unsure" items that are real:
- Scan 1: #3 null ordering changes answers -- doubtful (ExecutionPlan.java:1110-1114); #4 T10 bundles kinds -- real, split
  into C12a-f; #5 two flags with no consumer -- real (FeatureRules.java:117-124); #7 EngineProjectAudience, AppealRun,
  CompatEdge are set only by test code -- real (grep: their callers are all under `src/test`, MinimalCorpus, ChannelB);
  #8 two carriers of one edition -- real (C16a).
- Scan 2: harness sessions opened in UPSTREAM's H2 settings whatever the audience -- real in the code, run outcome not
  verified (F08); H2Backend installs legend-engine's H2 extension functions in every H2 workspace
  (ktest/testbackend/H2Backend.java:39-55) -- real, test code, minor (F15); ServiceTestRunner's mixed audience -- real
  (F09); `PURE_V1.answers` -- real, latent (F03); UpstreamPrints' `values` per assert form -- real (C33 note);
  section-grammar SPI entries hard-wired to LEGEND_ENGINE -- checked: reached from PmcdParser.java:282-298, which parses
  in LEGEND_ENGINE already; not a defect.
- Scan 3: U1 real (F01); U2 = F08; U3 real (F07); U4 real (F02); U5 checked, not a defect (core/resolver/StoreResolver.java:
  384-388 reads through `withFeatureFlags`, so a prepared body carries none when BodyPlanner.featuresOf reads the tree);
  U6 real (C33 note; a ruling); U7 = F09; U9 settled (1b item 8).

Not found by any scan (from this merge's reading): legend-engine has no SQLite, yet the edge's SQLite subclass answers
Decimal arithmetic "as legend-engine would here" (F05); `PUSH_DOWN_ENUM_TRANSFORM` is accepted as lowerer-consumed but
no lowering reads it (F13); `EditionReadsLedgerTest`'s self-access rule hides TestDataPlanner's reads of its nested
`Printing` (section 5).

## 3. Defects found along the way

| ID | Where | What happens | Noticed by | Verified |
|---|---|---|---|---|
| F01 | cr/EngineProjectAudience.java:38 vs tr/testexec/NoEdgeRun.java:62-83 | The legend-engine project audience marks final prints (`UpstreamPrints.marked`) but runs with `NoEdgeRun.with(CompiledPureHostForms)`, whose hearing throws "a side printed at the compatibility edge" for every printed side (TestRunner.java:411-420 calls it): a project test whose assert prints fails at run | scan 3 (U1) | yes (code read; only test callers exist) |
| F02 | edge/ModelInput.java:33 (`Compiler.compileModel` -> core/Compiler.java:38/110 LEGEND_LITE) vs core/parser/PmcdParser.java:47, SpecParser.java:319,338 | legend-engine's door compiles model text in LITE grammar (lite's extensions accepted) while its grammar routes parse ENGINE grammar | scan 3 (U4, V22) | yes |
| F03 | edge/PureText.java:249-258 vs :278,284,329-336 | `PURE_V1.answers(UpstreamPlans)` is true while `PURE_V1.facet(UpstreamPlans)` refuses: a capability answer that disagrees with the facet. Latent: the only `answers` caller (tr/testplan/EngineTextGates.java:27) asks EngineTestText | scan 2 (N01) | yes (latent) |
| F04 | edge/EdgeLoweringForms.java (`parsedDecimal`), shared by every edge style through edge/PureText.java:161-164 | `parseDecimal` lowers to `DECIMAL(5,2)` -- documented as legend-engine's H2 form (core/lowering/LoweringForms.java:49-51) -- at legend-pure's doors too and on every database: digits past two places dropped, values past 999.99 overflow | scan 2 (N09) | behaviour yes; wrongness a ruling |
| F05 | edge/PureText.java:469-479; core/sql/dialect/SQLite.java:1650-1680 | Every edge door answers Decimal arithmetic on SQLite as REAL "as legend-engine would here", but legend-engine has no SQLite (`ENGINE_DATABASES`, edge/PureText.java:53-55), and legend-pure's audience gets it too: an approximate answer where lite refuses (G7) | this merge (the mechanism by all three) | behaviour yes; wrongness a ruling |
| F06 | ch/SqlTextVerdicts.java:350-353 with crtest/doorparity/DoorParity.java (`Observed.answers` delegates to the harness style) | The appeal gate decides by style identity (`isEdgeStyle` or `instanceof HarnessText.Style`); a wrapping style answers the engine-text facet but fails the identity test, so under door-parity measurement a failed engine text is never appealed | scan 2 (N17 note) | yes (harness measurement only) |
| F07 | pct/extension/PctPlanRoute.java:236-245 with core/planner/PlanEnv.java:204-205 | `onePlan` re-plans under `PureText.UPSTREAM` (edition PURE) a query typed ENGINE (legend-engine audience) or LITE: `refuseAnothersEdition` throws, so the measurement always reads EDGE_REPLAN_REFUSES for those audiences | scan 3 (U3) | yes (code read; harness measurement) |
| F08 | pct/extension/PctBackend.java:73,129; spec/rcorpus/MinimalCorpus.java:532; core/exec/JdbcStatements.java:241-266 | PCT (and the corpus) open every H2 session in UPSTREAM's LEGACY/HIGH settings whatever the audience; a LITE channel-A run plans a PRODUCT target declaring REGULAR/LOW, so exec either refuses the session (`verifySettings`) or runs in the other settings | scans 2 and 3 (U2) | code yes; run outcome NOT verified |
| F09 | cr/ServiceTestRunner.java:289-294 vs :216,277,301 and :528-536 | A legend-engine project's service tests run in lite's meaning (PRODUCT style, LITE edition, LiteHostForms) and are worded in legend-pure's compile words and written in legend-engine's envelopes; under "meaning follows the code" the code would carry the engine edition | scans 2 and 3 (U7) | behaviour yes; wrongness a ruling |
| F10 | cr/UpstreamTestBodies.java:51-53 (`admittedForPure`), :63-67 | legend-pure's channel B gets legend-engine's test rewrites too (lineage goldens as lines, json-simple golden cleaning, counted-as-one, rows/joins order-free) | scan 2 (N37) | behaviour yes; wrongness a ruling |
| F11 | tr/testplan/JudgePlans.java:304; tr/testplan/EngineTextPlanning.java:166-167 | A `PlanStyle` parameter passed and never read | scan 3 (V40) | yes (dead code) |
| F12 | spec/rcorpus/MinimalCorpus.java:503-505; pct/extension/PctBackend.java:56; spec/rcorpus/MinimalCorpusTest.java:489-490 | `refereeLane()` always false; `throughThePlan()` uncalled; the corpus's `both` judge branch unreachable (MinimalCorpus.java:336-343 refuses anything but host) | scan 2 (N43, N51, N52) | yes (dead harness code) |
| F13 | core/lowering/FeatureRules.java:47-48 | PUSH_DOWN_ENUM_TRANSFORM is listed as consumed by the lowerer, but no lowering reads it (only edge/EnginePlans.java:187,398,1004): on lite's road a query carrying it passes `requireConsumed` and is silently ignored (affects only legend-engine's plan text) | this merge | yes (minor) |
| F14 | tr/testexecutionplan/JsonGrammar.java:15 | A two-form kind with one form (`JudgeJson.STRICT`, hard-coded at tr/testexec/HostJudgments.java:307) | scan 1 (T37) | yes (dead switch) |
| F15 | ktest/testbackend/H2Backend.java:39-55 | legend-engine's H2 extension functions installed in every H2 workspace, the product's own lane included | scan 2 (unsure) | yes (test code, minor) |

Not defects after checking: scan 3 U5 (written flags on lite's door, see section 2); N50 EngineQuirks (Pure's own
association); PlanMaker.java:217 (PRODUCT-only road); the SPI grammar entries.

Verified defects: 14 of the 15 rows (all but F08, whose code path is read but whose run outcome is not). By nature: 4
plain bugs (F01, F02; F06 and F07 in harness measurement), 4 behaviours confirmed whose wrongness is the user's ruling
(F04, F05, F09, F10), 6 dead or latent code (F03, F11, F12, F13, F14, F15), 1 unverified at run (F08).

## 4. The finish line, in numbers

### 4a. Today

- **Mechanisms**: 54 in product code (51 live + 3 dead: C42, C43, C44), counting the split parts C07a/b, C12a-f,
  C16a-d, C29a/b separately (C12's shared selection line is a site, not a mechanism); plus 12 harness-only (H01-H12, 2 of them dead); 15 examined and
  ruled not audience switches (NA01-NA15).
- **Decision sites after the type-checker, product main: 199** (core 94, test-runner 99, compatibility main 6), plus
  63 carry-through lines and 17 edge-internal branches inside the hook implementations (EngineTable 10, EnginePlans 3,
  PureText 2, EdgePureOnlyTexts 2).
- **By kind** (deciding sites after the type-checker):

| Kind | Core | Test runner | Compat main | Total | Rows |
|---|---|---|---|---|---|
| meaning | 22 | 2 | 0 | 24 | C02 1, C08 5, C12a 1, C12b 1, C16c 1, C17 7, C18 2, C25 4, C29a 2 |
| placement | 13 | 0 | 0 | 13 | C16b 9, C19 4 |
| database | 2 | 0 | 0 | 2 | C16d 2 |
| format | 40 | 12 | 0 | 52 | C05 2, C06 4, C07b 8, C10 3, C11 2, C12c 2, C12d 1, C13 7, C14 1, C15 1, C29b 1, C32 7, C34 5, C35 4, C38 3, C39 1 |
| connection | 1 | 0 | 0 | 1 | C03 1 |
| input | 3 | 2 | 0 | 5 | C04 3, C07a 2 |
| test-harness | 0 | 79 | 6 | 85 | C09 29, C26 14, C27 8, C28 14, C30 4, C31 14, C40 2 |
| sql-shape-only | 10 | 2 | 0 | 12 | C01 8, C12e 1, C12f 3 |
| interim guard / dead | 2 | 2 | 0 | 4 | C16a 2, C42 2 |
| mixed selection | 1 | 0 | 0 | 1 | C12 PlanEnv.java:180 |
| **total** | **94** | **99** | **6** | **199** | |

- **Before or at the type-checker / the door**: 63 grammar sites (C23), 30 at the typer (C20 8, C21 15, C22 7), 20 at
  G-half for the stamp (C19), 2 flag reads (C25), 1 print-note (C32), and the doors' own: 18 style setters (C01), 7
  print-strip (C33), 5 test-body rewrites (C41), 4 span (C24), 2 guard (C37), 6 server mount (C36), 3 other setters.

- **Own code by fate** (whole files by `wc -l`, parts estimated; each file counted under one row; "product side" =
  core minus edge, plus test-runner; "implementation" = edge plus compatibility main):

| Fate | Product side | Implementation | Total | Rows |
|---|---|---|---|---|
| DELETED outright | 320 | 648 | 968 | C01, C12e, C12f, C16a, C37, C42, C43, C44 |
| to EDITION ROWS | 958 | 871 | 1,829 | C02, C08, C12a, C12b, C16c, C17, C18, C25, C29a |
| to the PLANNER (shape / database, no door) | 272 | 40 | 312 | C16b, C16d, C19 |
| to CONNECTION DATA | 54 | 30 | 84 | C03 |
| to the DOOR'S INPUT | 14 | 1,026 | 1,040 | C04, C07a, C41 |
| to the DOOR'S PRESENTER | 627 | 5,329 | 5,956 | C05, C06, C07b, C10, C11, C12c, C12d, C13, C14, C15, C24, C29b, C34, C35, C38, C39 |
| to the HARNESS | 1,126 | 4,081 | 5,207 | C09, C27, C28, C30, C31, C40 |
| KEEP (already in its home) | 1,749 | 3,537 | 5,286 | C20, C21, C22, C23, C26, C32/C33, C36 |
| **total** | **5,120** | **15,562** | **20,682** | |

  So about 1,000 lines go outright; about 2,780 product-side lines leave the core's planner, lowering, dialects,
  writers and test runner for edition rows, connection data, the doors and the harness (958 + 54 + 14 + 627 + 1,126);
  272 are rewritten inside the planner as shape and database facts; and the edge's 5,300 presenter lines stay at the
  edge but are reached after the run instead of through planner hooks.

- **Doors**: 16 (D1-D16). Values each hands down -- its own choices, and how many census mechanisms reach code after the
  type-checker with a value different from lite's product answer:

| Door | Its own choices | Mechanisms with a non-product value after the typer |
|---|---|---|
| D1 lite HTTP API | edition (LITE), style (PRODUCT), grammar (LITE), writer + cell forms, compile words, store words, spans | 0 |
| D2 lite API in tab/native | edition, style, grammar, writer | 0 |
| D3 LSP | grammar | 0 |
| D4 product library doors | edition, style, features, options (caller's) | 0 by default |
| D5 pure/v1 server | edition ENGINE, style PURE_V1, grammar (ENGINE routes / LITE models), print strip (values=false + refusal), writer/presenter, cell forms, compile words, store words, spans | 29 (PURE_V1's 25: C01, C02, C03, C05, C06, C07a, C08, C10, C11, C12a-f, C13, C14, C15, C16a, C16b, C16c, C16d, C17, C18, C19; + C34, C35, C38, C39) |
| D6 pure/v1 host routes | as D5 (PURE_V1 required, C37) | 27 |
| D7 pure/v1 test-data routes | edition ENGINE, style PURE_V1, printing ROUTE | 26 |
| D8 lite's test runner | style, judge, edge recorder, run hook (all product) | 0 |
| D9 PCT-A legend-pure | edition PURE, style UPSTREAM, print strip (values=true), words, options | 21 (UPSTREAM's: C01, C02, C03, C05, C06, C07b, C08, C10, C11, C12a-f, C13, C14, C15, C16a, C17, C18) |
| D10 PCT-A legend-engine | edition ENGINE, style ENGINE_PCT, print strip (false), words, options | 23 (UPSTREAM's + C16c, C16d) |
| D11 PCT-A LITE | style PRODUCT, options | 0 (sessions: F08) |
| D12 PCT-B COMPAT | edition PURE, style UPSTREAM, judge HOST, CompatEdge, AppealRun, test-body rewrites, print marks, grammar PLATFORM | 28 (21 + C26, C27, C28, C29a, C29b, C31, C32) |
| D13 PCT-B LITE | style PRODUCT, judge BOTH | 0 |
| D14 the corpus | edition ENGINE, style HarnessText.ENGINE_TESTS, judge HOST, CompatEdge, AppealRun(referee), Audience, rewrites, print marks, catalog preloaded, grammar PLATFORM | 36 (25 of ENGINE_TESTS + C04, C09 + C26, C27, C28, C29a, C29b, C30, C31, C32, C40) |
| D15 a legend-engine project's tests | edition ENGINE, style ENGINE_TESTS, NoEdgeRun.with(CompiledPure), Audience, rewrites, print marks | 29 (25 + C29a, C29b, C30, C32) |
| D16 legend-engine service tests | writers, words | 2 (C35, C38) |

### 4b. The target (the user's design of 2026-12-02)

What remains at the end:
1. **The edition**, read by the type-checker alone: C20 (the enum), with C21 and C22 (already ordinary core functions).
2. **The edition rows** (data the compatibility edge contributes, each naming a core function the typer writes),
   absorbing C02, C08, C12a, C12b, C16c, C17, C18, C25 and C29a.
3. **The doors' presenters**: C05, C06, C07b, C10, C11, C12c, C12d, C13, C14, C15, C24, C29b, C34, C35, C38, C39, and the
   print rule's printers (C32).
4. **Connection data**: C03.
5. **The door's input readers**: C23 (grammar), C04, C07a, C33, C41, and the print marks (C32).
6. **One harness property** naming the door, replacing C09, C27, C28, C30, C31, C40 (and H01-H05).
7. **The judge choice**: C26, its audience link (tr/testplan/TestPlanner.java:74) gone.
8. **Door registration** on the server: C36.
Placement (C16b, C19) and database (C16d) become planner facts derived from the program and its statement's database,
the same for every door. Deleted: C01, C12e, C12f, C16a, C37, C42, C43, C44 (and H11, H12).

Decision sites after the type-checker that decide by who is asking:
- **Core: 94 -> 0.** Of the 94: 22 meaning go to edition rows; 40 format and 1 connection and 3 input go to the doors; 15
  placement and database stay as planner logic keyed on the program, not the door; 10 shape + 2 guards + 1 selection are
  deleted.
- **Test runner and compatibility main: 105 -> 0 by audience.** Of the 105: 2 meaning go to edition rows (C29a); 12
  format and 2 input go to the doors (C32's 5 print hand-off lines stay, keyed by the typed note, not the door); 2 shape
  and 2 dead are deleted; C30's 4 and C40's 2 become reads of the one harness property; the judge choice keeps 13 of
  its 14 (TestPlanner.java:74's audience link goes); and the harness's hook seams -- C09 29, C27 8, C28 14, C31 14, 65
  in all -- stay as the harness's interface, reached through the one property instead of the style, the audience
  object and identity checks.
- **Target total**: 0 decision sites after the type-checker that read who is asking; what remains after it is keyed on
  the program (planner placement/database facts, ~15), on typed data (the print note, ~5), on the run's judge (13), or
  sits behind the one harness property (~71 with C30/C40's reads).

## 5. What the existing guard misses

`core/src/test/java/com/legend/EditionReadsLedgerTest.java` counts accesses to members of these carriers (and of any class
implementing one) by every class outside `com.legend.compiler..` and outside the carrier's own top-level class:
`planner.Edition`, `planner.LiteEdition`, `lowering.EditionTable`, `lowering.LiteEditionTable`, `database.PlanStyle`,
`compiler.spec.CrossTypeRule`, `compiler.spec.edition.Edition`, `compiler.spec.edition.EditionRules`,
`platform.Feature`, the member `SpecCompiler.edition`, and every kind in `edge.PlanStyleFacets.KINDS` (`UpstreamPlans`,
`PureOnlyTexts`) and `TWO_FORMS` (`DateTimeTexts`, `ListTexts`, `TestDataPlanner.Printing`, `RoutedQueries`,
`ActivityTexts`, `LoweringForms`, `DatabaseSettingsForm`, `planner.Edition`). `CORE_READS` holds 101 kinds (lines
82-192); `crtest/SystemEditionReadsLedgerTest.java` adds 22 test-runner and compatibility rows (PlanStyle, UpstreamPlans,
Printing accesses only). It also counts the doors' setters (the edge rows), so its total mixes setters with post-typer
reads.

Covered (all or most of their after-typer sites): C07a/b, C08, C10, C11, C12 (but see below), C14, C15, C16a-d, C17,
C01's seven dialect selections, C03's H2.java:243, C05's PlanEnv.java:170, C06's BodyPlanner.java:75, C13's
TestPlanner.java:57, C26's TestPlanner.java:74 (as a read of `PlanStyle.PRODUCT`).

Not counted (mechanisms with decision sites after the type-checker the ledger does not see):

| Mechanism | Missed sites (product main) | Why the ledger misses it |
|---|---|---|
| C09 engine-text arm | 28 (all but EngineTextGates.java:27) | `EngineTestText` left `PlanStyleFacets.KINDS` (step 9's S3), so it stopped being a carrier; `TextCollector`, `HostSides.Fold`, `PureText.isEdgeStyle`, `HarnessText.isHarnessStyle` never were |
| C28 EdgeRun / EdgeHearing | 14 (+3 exec hook calls) | not a carrier |
| C31 Extension / EdgeJudged | 14 | not a carrier |
| C26 JudgeMode / TestPlan.Judge | 13 | not a carrier (only TestPlanner.java:74's `PlanStyle.PRODUCT` is) |
| C27 testexecutionplan.Edge | 8 (+2 exec hook calls) | not a carrier |
| C32 TypedPrinted | 7 (+2 carry) | not a carrier |
| C13 TestDataPlanner.Printing inside TestDataPlanner | 6 (TestDataPlanner.java:158,379,616,630,632,1349) | `Printing` is nested in `TestDataPlanner`: the self-access exemption (`top(owner) == reader`) hides them |
| C34 CellText.Forms | 5 | not a carrier |
| C19 outsideStore stamp | 4 (+3 edge, +10 carry, +20 at G-half exempted as `compiler..`) | `TypedNativeCall.outsideStore` and `resolver.StampedCode` are not carriers |
| C30 test.Audience | 4 | not a carrier |
| C35 ResultSink hooks | 4 | not a carrier |
| C04 SqlDialect.raw | 3 | not a carrier |
| C06 GraphKeyText in GraphEmission | 3 (GraphEmission.java:1835,2927,2931) | `resolver.GraphKeyText` is not a carrier |
| C25 FeatureRules.select / requireConsumed / the null-unsafe boolean | 3 (Lowerer.java:230,428; Scalars.java:2389) | calls into `FeatureRules`, not accesses of `Feature` |
| C29 HostForms | 3 | not a carrier |
| C38 compile-error words | 3 | an injected `Function`, no carrier type |
| C18 NamedRule | 2 (NamedRules.java:32; Scalars.java:2382) | `NamedRule` is not a carrier |
| C12f WhereZones | 2 (Lowerer.java:2576,2669) | `WhereZones` is not a carrier (only `LoweringForms.whereZones` is) |
| C40 catalogPreloaded | 2 | not a carrier |
| C42 JsonGrammar | 2 | not a carrier |
| C02 SQLite.refusesDecimalArithmetic | 1 | a dialect subclass override, not a carrier |
| C05 the trace function in the Lowerer | 1 (Lowerer.java:3216) | a `Function` field |
| C39 saved-query words | 1 | an injected `Function` |
| C01 the dialect class as a memo key | 1 (PlanMaker.java:1324) | `getClass()` on a dialect |

To cover them all, the ledger needs: the test runner's and compatibility's own carrier types (`EngineTestText`,
`TextCollector`, `HostSides.Fold`, `testexecutionplan.Edge`, `Extension`, `HostJudgment.EdgeJudged`,
`testexec.EdgeRun`, `EdgeHearing`, `HostForms`, `test.Audience`, `PlanningOptions.JudgeMode`, `TestPlan.Judge`,
`JsonGrammar`, the `catalogPreloaded` member); the core's (`NamedRule`, `WhereZones`, `resolver.StampedCode`,
`resolver.GraphKeyText`, `result.CellText.Forms`, the three `ResultSink` default members, `TypedPrinted`, the member
`TypedNativeCall.outsideStore`, `SqlDialect.raw`, `SQLite.refusesDecimalArithmetic`, `FeatureRules`); identity reads of
`PureText.isEdgeStyle`/`requirePureV1` and `HarnessText.isHarnessStyle`; and two rule changes -- no self-access
exemption for a nested carrier (TestDataPlanner's `Printing`), and the G-half inliner's stamping counted (it runs after
the type-checker on the planner's say-so) rather than exempted with `com.legend.compiler..`. The ledger should also keep
setters (door rows) apart from post-typer reads, so "empty but for the door's one value" can be read off it.
