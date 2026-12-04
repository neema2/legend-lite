# Sweep D: code in the wrong place, and second implementations

Repo `/home/user/legend-lite`, branch `claude/c07-wip-z7trsb`, HEAD 79d41997. Read-only; no build was run.
Marks: [R] verified by reading the code or grepping callers; [I] inferred.
"Code caller" means a non-comment reference in main code (core, test-runner, compatibility, wasm, native).

## 1. core/src/main/java/com/legend/edge (39 files, 8,341 lines; plus wasm/src/edge 172, native/src/edge 185)

Shipped: all 39 sit in `//core:edge` (36) or `//core:edge_server` / `//core:edge_store_words` (3). `//core:server`
(the shipped deploy jar) carries `:edge_server` and so all of `:edge`; `//wasm` (`:edge_boundary`) carries `:edge`;
`//native` carries `:edge_store_words`. [R, core/BUILD.bazel; wasm/BUILD.bazel:66; native/BUILD.bazel:62]

| File | Lines | Role | Class | Code callers (main) |
|---|---|---|---|---|
| PureV1Routes | 695 | legend-engine's pure/v1 API | OTHER (route) | EdgeServer, wasm EdgeBoundary |
| HostAnswers | 518 | execute plan/answer halves for wasm/Python | OTHER (route) | PureV1Routes, EdgeBoundary |
| EdgeServer | 121 | server composition root | OTHER (route) | EngineMount |
| EngineMount | 27 | ServiceLoader MountProvider | OTHER (route) | META-INF only |
| TestDataRoutes | 582 | legend-engine's test-data routes; hand-builds MIR (`seedJson`), re-parses the product's text (`routesText`), sorts columns, truncates timestamps | SQL WRITER + PRESENTER | PureV1Routes |
| ExecuteInputs | 104 | ExecuteInput parameters bound | DOOR INPUT | routes |
| ModelInput | 106 | PureModelContext text/data in | DOOR INPUT | routes |
| EngineGrammar | 38 | grammar routes at LEGEND_ENGINE level | DOOR INPUT | PureV1Routes |
| EngineComparisons | 43 | types a query in Edition.ENGINE | DOOR INPUT (edition hand-off) | routes, HostAnswers, compat |
| PureComparisons | 42 | types a query in Edition.PURE | DOOR INPUT, TEST-ONLY | compat HarnessDoor, UpstreamTestBodies only |
| PrintedRelations | 1051 | lifts a final print off a query (route) and off a test side (`side`, `lift(q,true)`, executeLegendQuery JSON walks, routed-query reads) | DOOR INPUT; about half TEST-ONLY [I] | routes (lift(q,false)); compat (side, lift values=true) |
| SqlTextInputs | 70 | toSQLString's inputs | DOOR INPUT, TEST-ONLY | compat SqlTextAtTheDoor only |
| RuntimeContexts | 48 | runtime argument of engine test natives | DOOR INPUT, TEST-ONLY | compat SqlTextAtTheDoor only |
| Presenter | 470 | legend-engine JSON token of a cell; legend-pure Arrow text cells; JSON text re-spelt by string scanning (`engineReferences`, `engineKeys`) | PRESENTER | writers, compat |
| PureV1Writer | 439 | pure/v1 TDS/graph result JSON | PRESENTER | routes, compat ServiceTestRunner/TdsObjectsWriter |
| EngineAnswers | 164 | receivers of pure/v1 answers | PRESENTER | PureV1Routes |
| EngineEnvelope | 97 | legend-engine error envelope | PRESENTER | routes, EdgeBoundary |
| PureMessages | 190 | legend-pure sentences of a raise | PRESENTER | routes, 5 compat classes |
| UpstreamRelationType | 127 | RelationType JSON | PRESENTER | routes |
| EngineSpans | 225 | legend-engine's JSON keeping five spans | PRESENTER (a second source-info strip) | EngineGrammar |
| StoreWords | 113 | query-store refusal sentences | PRESENTER | EdgeServer, native SavedQueriesHome |
| PureValueText | 181 | legend-pure text of a value (DecimalFormat Float) | PRESENTER | PrintedRelations, PureRelationText, JsonWalk, compat |
| PureRelationText | 268 | legend-pure #TDS / toCSV text | PRESENTER | PrintedRelations, writer, compat |
| PureRelationTextWriter | 151 | ResultSink holding rows, then text | PRESENTER | PrintedRelations, compat |
| PrintTail | 316 | length/indexOf/split/trim/startsWith... applied in Java | COMPUTES A VALUE (Integer, Boolean, String[] from text; ruled exception) | PrintedRelations, compat |
| JsonWalk | 320 | parseJSON/get/size walk in Java over JSON the edge printed | COMPUTES A VALUE (ruled "JSON walk"); TEST CONTENT (executeLegendQuery) | PrintedRelations (values=true), compat |
| AggAwareActivities | 311 | prints legend-engine's routed-query text | PRESENTER, TEST CONTENT | PrintedRelations (values=true), compat |
| EngineEditionRows | 278 | engine edition rows (ServiceLoader) | EDITION ROWS | META-INF |
| PureEditionRows | 114 | pure edition rows (ServiceLoader) | EDITION ROWS | META-INF, EngineEditionRows |
| PureCrossTypes | 131 | legend-pure cross-type comparison answer | EDITION ROWS | PureEditionRows |
| UpstreamTies | 90 | where equal numbers of two types sort | EDITION ROWS | both rows |
| EmptyCellTexts | 64 | TDSNull word rows | EDITION ROWS | both rows |
| PureText | 175 | `EDGE_CONNECTION` PlanStyle (engine H2 settings, test connection), `dialect()` | SQL TEXT (connection data) | 8 edge/compat classes |
| PlanSupportFunctions | 140 | freemarker support-function constants in pure/v1's plan JSON | PLAN TEXT WRITER | PureV1Routes |
| EnginePlans | 98 | deprecated toDDL text, engine seed SQL | PLAN TEXT, TEST-ONLY | compat EnginePlanTexts, UpstreamDdlTexts only |
| EngineSeedText | 341 | setUpDataSQLs text; own CSV splitter and bit/null cell typing | SQL TEXT, TEST-ONLY | EnginePlans |
| EngineText | 26 | the engine-text database fact | SQL TEXT, TEST-ONLY | EnginePlans |
| PreciseTypes | 67 | engine precise-type spellings | DEAD (no caller anywhere but a ledger's file list) | none |

Totals by class [R/I]: routes and composition 4 files 1,361; door input 9 files ~1,500 (PrintedRelations whole);
presenters 13 files ~3,060 (PrintTail, JsonWalk counted here too); edition rows 5 files 677; SQL/plan text 6 files
1,362 (TestDataRoutes counted here); dead 1 file 67.
Test-only by callers yet shipped in the product jar [R]: PureComparisons, SqlTextInputs, RuntimeContexts, EnginePlans,
EngineSeedText, EngineText, PreciseTypes = 7 files, 692 lines. Test content reachable from the shipped class only
through the `values=true`/`side` branches [I]: AggAwareActivities 311, JsonWalk 320, PrintTail's members beyond
`replace`, PrintedRelations' side/test paths (~500 of 1,051) = roughly 1,400 more lines.

Flags in the edge [R]: `PrintedRelations.lift(query, boolean values)` ("legend-pure's door" vs "legend-engine's
door"); `PureText.legendEngineHas(DatabaseType)` (tests only now). Members with no caller anywhere [R]:
`PlanSupportFunctions.enumMapTemplateFunction`, `PreciseTypes.defaultSpelling`; tests only: `PureText.legendEngineHas`,
`EdgeServer.loopback`.
Stale javadoc [R]: `PureText`'s header says "each dialect here SUBCLASSES the product's" while its own comments (lines
155-173) say every subclass is deleted (61% of the file is comment).

## 2. compatibility/*/src/main (com.legend.compat, 36 files, 7,551 lines)

test-harness (19 files, 4,091) [R]: SqlTextAtTheDoor 1154 (recognises SQL-text asserts, own let-liveness analysis),
SqlTextVerdicts 428, EdgeCodec 373, HarnessDoor 367, SqlTextReferee 236, RawSqlBoundary 222 (regex H2-to-DuckDB/
Postgres translator), SqlReplayReferee 172 (referee SPI), CompatEdge 157, SqlTextReads 144, RawLedger 141, AppealJson
125, HarnessText 106 (DuckDb/Postgres dialect subclasses), Harness 99, SqlTextRuns 91, Appeals 72, Appeal 68,
AppealRun 36, RefereeLoad 34, EffectTexts 28. All test machinery: correctly placed.
test-runner (17 files, 3,460) [R]: UpstreamPrints 900, ServiceTestRunner 621, UpstreamTestBodies 575, PrintedSides
466, LineageTreeLines 199, ReplayGates 143, EqualToJson 132, TdsObjectsWriter 95, ProjectRun 70, EngineProjectAudience
69, UpstreamDdlTexts 59, EngineSubstitutes 51, CompiledPureHostForms 42, EnginePlanTexts 41, HostJudgeAlone 33.

Really PRODUCT by the ruling D12 ("running engine user tests is product") but testonly here [R placement; I verdict]:
ServiceTestRunner, TdsObjectsWriter, EqualToJson, ProjectRun, EngineProjectAudience, and the door rewrites they need
(UpstreamTestBodies, UpstreamPrints, PrintedSides, LineageTreeLines, EngineSubstitutes, UpstreamDdlTexts,
EnginePlanTexts) ~3,290 lines; no shipped artifact can run a legend-engine user's service tests.
Misplaced the other way [R]: ReplayGates (referee gates) sits in compatibility/test-runner, used by test-harness
SqlTextAtTheDoor; CompiledPureHostForms (2-ULP) has no main caller at all, only `spec/.../RefereeVerify` (a test) and a
planted test class -- a test helper in a main source set; ProjectRun's javadoc still says it judges by it (stale).
Dead member [R]: `SqlTextReferee.firstStatementRead` (no caller anywhere).

## 3. Compatibility content in the test runner and the core

Test runner (test-runner/src/main) [R]:
- testplan/RefereeCopy 85 (seed copy in the referee's H2), testplan/EffectPlanner 313 (`refereeDdl()`: "records DDL in
  its referee database's spelling on EVERY session"), test/PureTestRunner 444 (`refereeMatched` in Result, listener's
  `refereed`), testexecutionplan/AssertListener.refereed. Callers: TestKinds, EffectPlanner, compat SqlTextAtTheDoor.
- testplan/SeedSqlForms 97, UpstreamPlans 45, NoUpstreamPlans 43: legend-engine's setUpDataSQLs text hook.
- testexec/CanonicalDivergence 488 + CanonicalForm 122: "PURE MEASUREMENT" byte-canon instrument, called from the
  verdict path (AssertRuns, HostJudgments) and read by PCT channel B tests.
- probe/Shadow 257 (no main caller) + core builtin/DecisionProbe 153: a probe hook with 33 call sites in the product's
  compiler and lowering; its javadoc says "a probe, deleted at step 4".
- Hook declarations for the edge: testexec/EdgeRun 26, EdgeHearing 71, NoEdgeRun 70; testexecutionplan/Edge 42,
  NoEdge 48, Extension 16, ExtensionCodec 23, PrintedAnswer 141; testplan/EdgeJudgedPlans 86; test/Audience 47
  (three audiences incl. the relational corpus).
- testplan/GeneratedTestData 291 (legend-engine's generateTestData on the test road).
Core (outside edge) [R]:
- testdatagen/ 5 files 2,609: legend-engine's test-data generator; its only product route is the edge's
  TestDataRoutes (lite's own server exposes none) plus test-runner GeneratedTestData; testdatagen/LitePrinting 53.
- compiler/spec/typed/TypedJudgedAtEdge 71 and TypedPrinted 46: compatibility's nodes in the product's typed tree,
  handled in Lowerer, CollectionLanes, StatementEffects, OrderView.
- compiler/spec/AssertConditions: `unrollElements`, `unrolledElement`, `distinctTrueWrapper` called by compat's door.
- error/RecordedAsAFailedAssert 14 (test-plan concept in the product's error package).
- parser/GrammarLevel.LEGEND_ENGINE: 111 references in 27 core files (a "who is asking" level in the product parser).
- builtin/EngineHandlers 143 (legend-engine's bare-name handler registry).
- sql/dialect/DateTimeCanonText 48 (the judges' canon text in the product's dialects).
- planner/StepAfterInlining 90 + compiler/spec/edition/PlanHandles 40 (refusals of engine test natives: a seam, fine).

## 4. Second implementations

| What | Product's | Second | Could the second be the first given data? |
|---|---|---|---|
| Printer of a value | result/CellText 334, Csv/JsonRows/Arrow writers 1,000 | edge Presenter 470, PureValueText 181, PureRelationText 268, PureRelationTextWriter 151, PureV1Writer 439, compat TdsObjectsWriter 95, PrintedSides.engineResult (JSON build) | the formats differ by rule; but two legend-pure DATE printers inside the edge [R]: Presenter.legendPure/pureZoned vs PureValueText.dateTime/tdsDate -- one |
| JSON re-spelling | product writes JSON | Presenter.engineReferences/engineKeys scan and rewrite JSON TEXT [R] | yes: spell from the typed value, not from text |
| Comparison of values/rows | host judge testexec/Equality 488, PureAsserts 160, TdsCompare 179; database judge | spec RefereeVerify 1,417 (multiset, 2-ULP, coerceTemporal, norm) [R]; compat EqualToJson 132 [R]; CompiledPureHostForms 42 [R]; testexec CanonicalForm 122 + CanonicalDivergence 488 [R]; PrintedSides.sameRows/Ties ~100 [R] | the referee could hand both row sets to the host judge [I] |
| SQL text builder | lowering -> dialect | TestDataRoutes.seedJson hand-built MIR [R]; compat RawSqlBoundary regex translation 222 [R]; spec PlanReplay 406 [R]; RefereeCopy re-render of seeds [R] | RawSqlBoundary: only by a parser of H2 text (no) |
| Seed / DDL writer | setup/CsvSeed, Ddl | edge EngineSeedText 341 (uses Ddl + dialect, but its own CSV split and cell typing) [R]; RefereeCopy 85 | EngineSeedText: yes, CsvSeed's rows rendered in the engine-text dialect |
| CSV splitter | setup/CsvSeed | parser/ElementParser.csvCells, edge/EngineSeedText.csvCells [R] | yes |
| Parser of the product's own output | none should exist | TestDataRoutes.routesText re-reads the product's text [R]; LineageTreeLines regex-parses a golden [R] | routesText: yes, from typed rows |
| Grammar | parser at LEGEND_LITE | GrammarLevel.LEGEND_ENGINE branches; EngineSpans vs protocol.SourceInformation.stripAll [R] | spans: a kept-set argument [I] |
| Free-variable / liveness | compiler/spec/typed/FreeVars, planner/LetPlanner | SqlTextAtTheDoor.sourceReaders/withoutUnreadLets/readAfter (~200 lines, reads the untyped source too) [R] | partly; it already calls FreeVars |
| JSON library | //json (2,336) | core com.legend.sql.Json 263; compat ServiceTestRunner uses sql.Json, PrintedSides json.Json [R] | yes |

## 5. Java computing values at the edge or in compatibility [R]

PrintTail 316 (Integer length/indexOf, Boolean startsWith/contains, String[] split; ruled); JsonWalk 320 (size, member
lookup; ruled); PrintedSides 466 (sort of printed rows, PLAIN_SORT, tie search up to 100,000 orders; ruled S131);
EqualToJson 132 (JSON tree equality, unordered arrays); CompiledPureHostForms 42 (2-ULP); TestDataRoutes (sorts
columns by model name, truncates timestamps to the second from text); EngineSeedText (types bit/null cells from CSV:
"y"/"1"/"true" -> TRUE); LineageTreeLines (rewrites a golden by regex); testexec CanonicalForm/Divergence (byte
verdicts). JavaEvalLedgerTest's edge register names PrintTail as its one exception; the others are re-spellings or
test machinery by its account.

## 6. Dead, orphaned, graveyards [R]

Dead: edge/PreciseTypes 67; PlanSupportFunctions.enumMapTemplateFunction; SqlTextReferee.firstStatementRead;
compat CompiledPureHostForms (main-dead; spec test only); test-runner probe/Shadow (bound by tests only) with core
DecisionProbe's 33 hook calls.
Comment graveyards (>1/3 comment lines): PureText 61%, EngineProjectAudience 56%, SqlReplayReferee 52%, SqlTextInputs
51%, EngineText 50%, HarnessText 50%, UpstreamTies 46%, HostJudgeAlone 45%, EngineComparisons 44%, PureMessages 44%,
EmptyCellTexts 43%, CompiledPureHostForms 42%, PureValueText 40%, Appeal 39%, EnginePlanTexts 39%, Appeals 37%,
EngineMount 37%, RawSqlBoundary 36%, EngineSubstitutes 35%, PureComparisons 35%, RefereeLoad 35%, Harness 34%,
EngineGrammar 34% = 23 of 75 files. Guard files carry the same: SystemArchitectureTest's EDGE_SQL map is 31 lines for
5 live entries.

## 7. Build layering [R]

Shipped artifacts with com.legend.edge: //core:server (deploy jar, via :edge_server), //wasm (:edge_boundary),
//native (:edge_store_words only). So the 692 test-only lines above ship.
Test machinery in a shipped artifact: none by build (compat targets are testonly); but probe hooks (DecisionProbe),
the referee's DDL step (EffectPlanner, test runner, not shipped), TypedJudgedAtEdge/TypedPrinted in the compiler ship.
`:edge` deps include `:testdatagen` (core-layers.txt line 146); `:edge` visibility includes //spec, //pct,
//parser-equivalence, //tools/census.
Wrong-way edges: none found by build. No //core library depends on :edge or compatibility; //test-runner names no
//compatibility target (only visibility grants to it). The product reaches the edge only through ServiceLoader
(EditionRows, MountProvider) -- by design.

## Consolidated: what must move, merge or be deleted

| # | Item | Size | Action |
|---|---|---|---|
| 1 | edge test-only classes in the shipped jar | 7 files, 692 | move to compatibility (delete PreciseTypes) |
| 2 | PrintedRelations test-side branch + JsonWalk + AggAwareActivities + PrintTail beyond replace | ~1,400 [I] | move to compatibility; drop the `values` flag |
| 3 | referee in the test runner (RefereeCopy, EffectPlanner.refereeDdl, refereeMatched, AssertListener.refereed) | ~4 files, ~150 touched | move behind compatibility |
| 4 | SeedSqlForms/UpstreamPlans/NoUpstreamPlans | 3 files, 185 | move to compatibility or delete |
| 5 | CanonicalForm/CanonicalDivergence | 2 files, 610 | delete or move to PCT harness |
| 6 | DecisionProbe + Shadow | 2 files, 410 + 33 call sites | delete |
| 7 | second comparisons (RefereeVerify, EqualToJson, CompiledPureHostForms, PrintedSides.sameRows) | ~1,700 | one comparison: the host judge |
| 8 | two legend-pure date printers; JSON-text rewriting in Presenter | ~150 | merge into PureValueText; spell from typed values |
| 9 | CSV splitters x3; TestDataRoutes.routesText re-parse | ~120 | one splitter; print from typed rows |
| 10 | two JSON libraries | 263 | one |
| 11 | engine service-test runner placed testonly vs ruling D12 | ~3,290 | user's call: ship or reword the ruling |
| 12 | dead members, stale javadoc, 23 graveyard files | ~1,100 comment lines | delete |
| 13 | testdatagen in core reached only through the edge | 5 files, 2,609 | decide: product feature or edge |
