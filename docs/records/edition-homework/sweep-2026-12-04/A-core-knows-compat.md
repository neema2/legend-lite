# Sweep A: what the core and the test runner know about compatibility

Repo /home/user/legend-lite, branch claude/c07-wip-z7trsb, read-only (no build run).
Scope: core/src/main/java minus com/legend/edge (1,029 files incl. edge; 991 in scope, ~367K lines) + test-runner/src/main/java (109 files, 26.6K lines).
Marks: V = verified by reading; N = inferred from names/grep. Scripts: /tmp/claude-0/s/840299938062/scratchpad/scripts/{lits,strs,strs2,comments,codeids}.py; raw outputs beside this file (strs_out.txt, strs2_out.txt, comments_out.txt, readapi.txt).

Existing guards that already enumerate parts of this (cross-check, not my measure):
- core/src/test/.../CompatSpellingGuardTest: 97 rows, 46 RULED + 10 STAYS upstream spellings kept in core (ErrorKind 25, CompileKind 22, AssertKind 12, H2 4, Scalars 4, ...).
- compatibility/test-runner/src/test/.../EdgeOnlyMembersTest: READ_API = 88 public core/test-runner members whose ONLY caller is the edge, ruled "a product API the edge reads" and NOT counted (list: readapi.txt).
- OneEditionFinishLineTest: CORE_TO_GO = 2 (census rows only; does not see the items below that are not census rows).

---------------------------------------------------------------------------------------------------
## 1. Types and members whose NAME says compatibility (core minus edge, test runner)

Kinds: [C] compat concept in core/test runner (move or go) / [R] product concept with a compat name (rename) / [A1..A5] one of the five allowed places.
Callers: core / edge / tr (test-runner main) / compat (compatibility main).

### Core
| Type / member | File (lines) | What | Callers | Kind | V/N |
|---|---|---|---|---|---|
| Edition, EditionRows (+DatabaseRow, Of, WhenTyped, TraceWords, Fact), EditionRules, Editions | compiler/spec/edition (33+122+208+44) | the edition and its rows (ServiceLoader: edge PureEditionRows/EngineEditionRows) | core typer, edge | A1 | V |
| OfTheDatabase | compiler/spec/edition (108) | settles legend-engine's "as the database" calls per database | **planner/BodyPlanner:75 (`settle`)**, TypedQuery, lowering refs | A1 package, but READ BY THE PLANNER after the typer | [C] V |
| OutsideAStoreQuery (`acrossTypesAsPure`, `inPlaceAsWritten`) | compiler/spec/edition (106) | "where legend-engine runs code" (outside a store query → Pure's) | **resolver/ClassSources:245,247; resolver/StoreResolver:3111**; UserCallInliner:211,295,361 | A1 package, read by resolver/inliner | [C] V |
| EditionRules.installedRows() | EditionRules | "the planner's settling steps read them" | planner | read after typer | [C] V |
| PureOnlyTexts, PlanHandles, TraceComments | compiler/spec/edition (134, 40, 78) | refusals/words per edition | Typer | A1 | V |
| Typer.edition / doorsOwn / inEdition; SpecCompiler.edition(); CastChecker, GenerateTestDataChecker | compiler/spec | the type-checker holding the edition outside the package | typer | A1 (reader spread over 5 classes) | V |
| TypedPrinted (+Print) | compiler/spec/typed (46) | a print a compat door took off | built only by compat/UpstreamPrints; read by lowering/Lowerer:3987, CollectionLanes:193, compiler/spec/OrderView:149, tr HostJudge, JudgePlans | [C] (door-written node in the core's typed tree) | V |
| TypedJudgedAtEdge (+Judgment) | compiler/spec/typed (71) | an assert a compat door hands its edge | built only by compat/SqlTextAtTheDoor; read by Lowerer:3994, CollectionLanes:198, StatementEffects:137, tr TestPlanner, AssertVerdicts, EdgeJudgedPlans | [C] | V |
| Pure.Lite edition-only natives: 69 constants `*AsTheDatabase`(~27), `*OfTheDatabase`(15), `*AsWritten*`(16), `dateTimeTextAsPure`, `formatAsPure`, `*KeepingTies`, `minAsAFold/ASort`, `parseJsonLeniently`, `makeStringWritingEmpty`, `cellTextWritingEmpty`; + `DOORS_COMPARISONS` | builtin/Pure.java (8,161 total) | lite catalog functions whose only callers are the pure/engine editions | edge rows name them; lowering/Scalars (37 refs), AsWritten, Comparisons | [C] (or [R] if ruled product functions) | V |
| Comparisons.doors()/readByADoor/`beside(doors, own)`/`besideInPlace(engines, own)` | builtin/Comparisons (216) | the doors' comparison table | Typer, OutsideAStoreQuery, lowering | [C] | V |
| AsWritten | lowering (276) | "THE RULES OF THE COMPATIBILITY DOORS' COMPARISON FUNCTIONS" | Lowerer, Scalars | [C] | V |
| PureTexts | lowering (110) | "texts legend-pure defines that lite does not write" (%r, %0Nd, toRepresentation, instance toString) | Scalars | [C] | V |
| Scalars.`ENGINES_UNCHECKED_INSIDE`, `dateTimeTextAsPure`, "as the database" arms | lowering/Scalars | legend-engine's no-check functions | Scalars | [C] | V |
| Placement | planner (42) | "WHERE CODE RUNS, as legend-engine places it" | planner, compat | [C] | V |
| StampedCode | resolver (25) | model/mapping code placed outside a store query for an edition's functions | resolver, tr | [C] | V |
| StepAfterInlining (`refusal`, `noValueOfTheCores`) + NativeFn.NOT_A_USERS_TO_CALL | planner (90), builtin/NativeFn | refuses legend-engine's plan/SQL-text functions by name (S427) | planner, resolver, tr NoUpstreamPlans | [C] (exists because the catalog declares engine's functions) | V |
| NativeFn.Handle.`handsEngineAQuery`, `EXECUTE_LEGEND_QUERY`; UserCallInliner.stampAroundFrames | builtin/NativeFn (1,362), compiler/spec/UserCallInliner | "in a test of legend-engine's the query is legend-engine's code" | inliner (G½) | [C] | V |
| GrammarLevel.LEGEND_ENGINE + `refusesLiteExtensions()` | parser/GrammarLevel (46) | legend-engine's grammar with "the engine's own messages" | 29 branches (SpecParser 11, ElementParser 7, MappingProtocolParser 3, ConnectionSectionGrammar 2, TokenStreamCursor 2, ServiceStoreSectionGrammar, PmcdParser, NumberLiterals, ...); default level of PmcdParser, SpecParser.parseLambda and 5 section grammars | [C] (door input inside the parser) | V |
| IslandLanguage.liteExtension | protocol/spec (95) | whether LEGEND_ENGINE refuses an island | parser | [C] | V |
| door.Parse#engineRecords/engineDocumentJson/engineLambdaJson | door/Parse (125) | parse at legend-engine's grammar | edge only (EdgeOnlyMembersTest READ_API) | [C] | V |
| Compiler.compileFailures(model, GrammarLevel, Edition); TypedQuery.inEdition/inEditions | Compiler, TypedQuery | door handing grammar+edition | edge doors | A2 (door input) | V |
| PlanStyle (settings, objectReferenceConnection, Writers) | database/PlanStyle (74) | connection data + the dialect-writer HOOK the harness overrides | non-PRODUCT made only by edge/PureText.EDGE_CONNECTION and compat/HarnessText; threaded through ~30 planner signatures (PlanMaker, ProductStatements, PlanEnv, ProgramState, SystemCatalog, SystemRoutes, PlanAllocations) | [C] (Writers is a hook; javadoc: "pending the user's ruling") | V |
| H2.ENGINE_LEXICON, FREED_BY_THE_ENGINE, freedByTheEngine, NON_KEYWORDS; Databases.PRODUCT_SETTINGS vs legend-engine's MODE=LEGACY | sql/dialect/H2, exec/H2Connector, database/Databases | lite's H2 dialect built on legend-engine's 2.1.214 lexicon / session | dialect | [C] (RULED in CompatSpellingGuard) | V |
| Feature (enum) + FQN `meta::pure::executionPlan::features::Feature` | platform/Feature (71) | legend-engine's execution feature flags; planner settles them (equalOfTheDatabase, substr) | planner, tr options | [C] flag read after the typer | V |
| EngineHandlers + engine-handlers.tsv | builtin (143) | legend-engine's bare-name handler registry | BareNames, DynaFnDecisions, Pure | [C] (or [R]: bare-name resolution is product) | V |
| Subsumed, WalledBodies (Kind.ENGINE_MACHINERY), PlatformPure.UPSTREAM_BODIES, Implementation.Reason.ENGINE_MACHINERY | builtin (127), platform (127, 129, 108) | upstream engine Pure bodies carried and walled | typer, inliner | [C]/[R] | V |
| SqlPostProcessors | lowering (306) | legend-engine's connection post-processors, recognized from corpus shapes | BodyPlanner | [C] borderline | V |
| ErrorKind / CompileKind / AssertKind upstream sentences (59 literals, RULED) | error/ | lite's errors worded in legend-pure/engine sentences | everywhere | [R] (ruled product wording; comments explain by upstream) | V (via guard) |
| QueryDoor (+TestOnly), "door" package | planner (234), door/ | the product's query door; ModelFromText/Parse doors | product | [R]-ish: "door" is product vocabulary here, fine | V |
| MountProvider (`engine()`), LegendHttpServer `--engine` | server (22) | which modules a server serves | edge EngineMount | A5 | V |
| PureSpelling, PureSql, PureModelContext, PureCollection, PureDateLiteral, PureLspServer, PureComposer | various | "Pure" = the LANGUAGE | product | not compat | V |
| PureComposer.Style, ConnectionSpecification#carryingTestData, Answer.Stated, PlanJson#sitesOf/loadStepJson ..., TestDataPlanner.SeedFacts etc. | various | 88 members only the edge calls (EdgeOnlyMembersTest READ_API) | edge only | [C] until each is ruled product | V (guard) |
| PlannedStep.Extension, ProgramState.addExtension | planner | test-runner extension step | test runner | test machinery, not compat | V |
| DecisionProbe | builtin (153) | dev probe hook ("deleted at step 4") | tr probe/Shadow | dev probe, not compat | V |
| TdsLegacy | builtin (71) | legend-pure's TDS function names | typer | Pure language (product) | V |
| False positives: GraphEdges/CypherToPure Edge (graph edges), IqDialect/IqFunctions Engine (Sybase IQ engine), SystemCatalog/SystemRoutes "engine" (embedded DuckDB), SqliteRegex.Edge | - | - | - | none | V |

### Test runner
| Type / member | File (lines) | What | Callers | Kind |
|---|---|---|---|---|
| Edge, NoEdge, Extension, ExtensionCodec | testexecutionplan (42, 48, 16, 23) | the compat edge's ledger hook and its plan data (ServiceLoader: compat/EdgeCodec) | TestRunner, TestDoor, TestPlanJson, HostJson, ExecuteOptions | [C] V |
| TestPlan.extensionsByStep; TestPlan.Side.Printed; HostJudgment.EdgeJudged; PrintedAnswer (+4 variants) | testexecutionplan (TestPlan 717, PrintedAnswer 141) | edge data in the test plan | TestRunner, TestRun, HostSideBatching, HostJudgments, TestPlanJson | [C] V |
| EdgeRun, EdgeHearing, NoEdgeRun | testexec (26, 71, 70) | the run's hook to the edge (judged, printed, caught) | TestRunner, BodyRun, TestExecution, Audience, PureTestRunner | A4 (the assert's one conversation) but 3 members + many call sites | V |
| EdgeJudgedPlans, JudgePlans.edgeRecord | testplan (86) | plans TypedJudgedAtEdge | AssertVerdicts | [C]/A4 | V |
| UpstreamPlans (`engineSeedSql*`), NoUpstreamPlans | testplan (45, 43) | legend-engine's seed SQL text hook | SeedSqlForms, PlanningOptions; impl compat/EnginePlanTexts | [C] V |
| SeedSqlForms | testplan (97) | setUpDataSQLs' "ENGINE-TEXT" assert surface | test planner | [C] V |
| RefereeCopy (`DATABASE = H2`) | testplan (85) | the SQL-text replay referee's H2 copy of every seed | TestKinds, EffectPlanner | [C] V |
| EffectPlanner.refereeDdl / Statement(text, refereeText) | testplan (313) | every DDL also rendered in the referee's H2 "on EVERY session" | test planner | [C] V |
| TestDoor.Recorded, TestKinds referee copies | testplan (219, 581) | the raw-SQL ledger records | TestDoor | [C] V |
| AssertListener.refereed, IsolatedRun REFEREED, PureTestRunner.Result.refereeOutcome/refereeMatched, refereedAhead | testexecutionplan/testexec/test | the referee's verdict reported | PureTestRunner | [C] V |
| Audience (PRODUCT) | test (47) | options + edge run + door admit for an audience | PureTestRunner, compat (2 impls) | [C] (a door-ish object in the test runner) | V |
| ExecuteOptions/PlanningOptions: `edge`, `style`, `judges`, `upstreamPlans`, `catalogPreloaded`, `recording()`, `withStyle/withUpstreamPlans/withJudges` | testdoor (118), testplan (127) | non-default only from compat/HarnessDoor, compat/EngineProjectAudience | test planner | [C] V |
| PureTests.excludedByEngine / engineSuiteOrder / toFix / excludeAlloy | test (130) | legend-engine's exclusion marks and suite order | PureTestRunner | [R] (report-only) | V |
| CanonicalDivergence | testexec (488) | R1 instrument; "the harness publishes the table" | AssertRuns, HostJudgments, VerdictCensus | [C] measurement-only | V |
| HostEquality AS_WRITTEN refs | testexec (67) | host judge knows the doors' comparisons | host judge | [C] | V |
| LiteWords, PureAsserts | testexec | lite's words / decisions | product | not compat (comments cite upstream) | V |

---------------------------------------------------------------------------------------------------
## 2. String literals in code naming upstream (comments excluded; tokenized)

Families (strs2.py): UPSTREAM API names (engine's plan/test/SQL-text machinery: sqlstring::toSQLString, toDDL, sqlQueryToString, postProcessor, testDataGeneration, tests::csv::toCSV, assertSameSQL, h2::assertEqualsH2Compatible, alloy, executionPlan, router, extension, meta::legend::executeLegendQuery, mayExecuteLegendTest, compileLegendGrammar, PCT, metamodel::execute::*) = 222; edition-only lite functions = 105; text naming legend-engine/legend-pure (refusal sentences, source paths) = 20; upstream/edge/harness/corpus/PCT/referee words in messages = 79; `_pct*` internal names = 18 (lowering/KeyedPivot); H2 LEGACY/null ordering = 2. **Total 446 literals in 78 files.** (Plus 59 upstream error sentences pinned by CompatSpellingGuardTest in error/*, which my regex does not match.) Pure-language model names (meta::pure::metamodel, meta::relational::metamodel types/datatypes, meta::pure::mapping, meta::core::runtime) are NOT counted: product.

Top files (count: what):
178 builtin/Pure.java (edition-only 102, upstream API 76: native declarations of engine functions); 45 builtin/NativeFn.java (43 upstream API handles + refusal sentence); 31 compiler/element/type/PlatformTypes.java (executeInDb, toSQLString..., `meta::pure::test::pct::PCT`, assertEqualsH2Compatible); 18 lowering/KeyedPivot.java (`_pct*` names); 13 builtin/SystemMetamodel.java (router ops, alloy); 12 platform/PlatformPure.java; 10 platform/WalledBodies.java (sqlQueryToString etc.); 9 protocol/cypher/CypherToPure.java (false positive "edge"); 8 platform/CoreFn.java; 6 platform/ImplementationTable.java ("upstream body"); 6 builtin/Subsumed.java (legend-engine source paths); 5 protocol/PureComposer.java ("upstream writes none"); 5 testdatagen/TestDataPlanner.java; 4 each protocol/MappingOperation, testdatagen/TestDataGenerationNatives, compiler/spec/typed/ContextReading, compiler/spec/SourceSubst; 3 each planner/FramePlanner (executeLegendQuery JSON), compiler/spec/ResultEnvelopeSplice, compiler/spec/GeneratorSplice, TR testexec/NoEdgeRun; 2 each parser/QuotedSpecParser (meta::legend::compileLegendGrammar), parser/section/ConnectionSectionGrammar, protocol/{RelationalOperations,ServiceTestComposer,MappingComposer,ProtocolEmitter}, normalizer/RelationReads, resolver/ClassSources, compiler/spec/GenerateTestDataChecker, compiler/spec/edition/PureOnlyTexts, diagnostics/Diagnostics, TR testplan/RefereeCopy, TR testexecutionplan/NoEdge, TR testexec/{SideShapes,HostEquality}; 1 each exec/H2Connector, sql/dialect/{H2,Trino,Postgres,MongoDb}, parser/SpecParser, model/ConnectionSpecification (LocalH2DatasourceSpecification), server/LegendHttpServer, platform/Feature.
Branching on them: NativeFn.Handle/JavaRoutine enums (switch by registered handle, not string), StepAfterInlining.noValueOfTheCores, Comparisons table, EditionRules/OfTheDatabase rows, GrammarLevel ifs (29), H2.freedByTheEngine, Scalars.ENGINES_UNCHECKED_INSIDE, Feature.answered.

---------------------------------------------------------------------------------------------------
## 3. Components/variants/params existing only for compatibility (non-default set only in edge/ or compatibility/)
- compiler.spec.typed.TypedPrinted, TypedJudgedAtEdge (sealed variants of TypedSpec): readers in core: Lowerer (refuses), CollectionLanes (refuses), OrderView, StatementEffects; tr: TestPlanner, AssertVerdicts, EdgeJudgedPlans, JudgePlans, HostJudge.
- database.PlanStyle: settings (MODE=LEGACY...), objectReferenceConnection, writers -- non-PRODUCT only edge/PureText.EDGE_CONNECTION, compat/HarnessText; read by PlanEnv (objectReferenceConnection, dialect), PlanMaker, PlanAllocations, SystemCatalog, SystemRoutes, TestPlanner, BodyDriver.
- parser.GrammarLevel.LEGEND_ENGINE: set by edge/ModelInput + the parser's own defaults; 29 branches.
- Compiler.compileFailures(.., GrammarLevel, Edition), TypedQuery.inEdition: set by edge doors.
- platform.Feature set (from query text or ExecuteOptions.withFeatures): read by planner BodyPlanner/ProductStatements -> OfTheDatabase.settle.
- testdoor.ExecuteOptions / testplan.PlanningOptions: edge (Edge), style, judges, upstreamPlans (only compat/HarnessDoor, compat/EngineProjectAudience); catalogPreloaded (PureTestRunner for the corpus) -> read by TestPlanner, TestDoor, TestKinds, BodyDriver, core PlanMaker/ProgramKinds.catalogPreloaded.
- testexecutionplan: Edge.records(), TestPlan.extensionsByStep, Side.Printed(print: Extension), HostJudgment.EdgeJudged(judgment: Extension), PrintedAnswer; readers: TestRunner (edge.records() branches x3, printed), TestRun, HostSideBatching, HostJudgments, TestPlanJson/HostJson (codec).
- testexec.EdgeRun passed by every caller of TestExecution.runProgram/runFixture (param named `referee`).
- test.Audience; AssertListener.refereed; PureTestRunner.Result.refereeOutcome/refereeMatched.
- EffectPlanner.Statement's referee text; TestKinds' referee copies; TestDoor.Recorded.
- 88 edge-only public members (EdgeOnlyMembersTest READ_API), e.g. door.Parse#engine*, ConnectionSpecification#carryingTestData, PureComposer#lambda(Style), PlanJson#sitesOf, TestDataPlanner.SeedFacts..., ExecuteOptions#withStyle/withUpstreamPlans/withJudges/recording, EditionRows record ctors.

---------------------------------------------------------------------------------------------------
## 4. Comments and javadoc about compatibility
6,352 mentions in 776 of 1,138 files (749 excluding "door"): legend-engine/"the engine" 2,377; edge/compatibility 948; door 784; upstream 627; corpus 627; legend-pure 485; PCT 172; harness 153; referee 97; appeal 82.
Caveat: "door" includes the product's own query door; "engine" includes Sybase IQ's engine; "edge" includes graph edges (CypherToPure). Approx +/-10%.
By package (files with/total, mentions): compiler 152/261 832; protocol 118/166 783; lowering 69/92 653; sql 59/104 515; TR testplan 40/46 502; parser 33/43 426; builtin 10/11 325; resolver 46/59 259; planner 26/33 250; TR testexec 22/29 220; error 13/22 145; TR testexecutionplan 19/27 139; normalizer 23/29 136; model 33/65 132; testdatagen 5/5 118; root 4/5 112; exec 23/33 104; server 10/13 102; executionplan 9/13 78; result 9/13 72; TR test 4/4 67; platform 9/9 57; queries 2/7 56; setup 4/5 48; TR testdoor 2/2 42; lineage 5/5 36; values 2/2 32; door 2/2 29; others <20.
Top 20 files: builtin/Pure 221; lowering/Scalars 156; lowering/Lowerer 120; testdatagen/TestDataPlanner 93; parser/SpecParser 91; sql/dialect/AnsiSqlRenderer 83; protocol/sql/iq/IqDialect 74 (mostly IQ corpus, FP); protocol/ProtocolEmitter 69; protocol/Protocol 68; Compiler 68; parser/ElementParser 67; TR testplan/AssertVerdicts 67; sql/dialect/H2 57; compiler/spec/Typer 55; queries/SavedQueries 51; parser/TokenStreamCursor 49; protocol/cypher/CypherToPure 48 (FP graph edges); compiler/element/type/PlatformTypes 48; error/ErrorKind 47; sql/SqlFn 45.

---------------------------------------------------------------------------------------------------
## 5. Test-runner classes that are compatibility's by content
| Class | Lines | Callers |
|---|---|---|
| testplan/RefereeCopy | 85 | TestKinds, EffectPlanner (DATABASE), compat CompatEdge |
| testplan/UpstreamPlans + NoUpstreamPlans | 45+43 | SeedSqlForms, PlanningOptions, ExecuteOptions; impl compat/EnginePlanTexts |
| testplan/SeedSqlForms | 97 | BodyDriver/test planner (setUpDataSQLs assert surface) |
| testplan/EdgeJudgedPlans | 86 | AssertVerdicts.planHost |
| testexecutionplan/Edge, NoEdge, Extension, ExtensionCodec | 42+48+16+23 | TestRunner, TestDoor, TestPlanJson, HostJson, options; impl compat/EdgeCodec, edge recorders |
| testexecutionplan/PrintedAnswer | 141 | TestRunner, compat/PrintedSides |
| testexec/EdgeRun, EdgeHearing, NoEdgeRun | 26+71+70 | TestRunner, BodyRun, TestExecution, Audience, PureTestRunner, HostJudgments |
| test/Audience | 47 | PureTestRunner, TestObserver; impls compat (2) |
| testexec/CanonicalDivergence | 488 | AssertRuns, HostJudgments, VerdictCensus (harness-published measurement) |
| Parts: TestPlan (Side.Printed, extensionsByStep), HostJudgment.EdgeJudged, TestPlanJson/HostJson extension codec, TestRunner edge recording (~42 refs), EffectPlanner referee DDL, TestKinds referee seeds, TestDoor.Recorded, PureTestRunner referee result, AssertListener.refereed, IsolatedRun REFEREED, PlanningOptions/ExecuteOptions compat fields | ~250 lines est. (N) | |
Total whole classes: ~1,330 lines in 15 files; plus ~250 lines of parts in ~14 files.

---------------------------------------------------------------------------------------------------
## Other shipped modules (main code)
- wasm/src/main: 3 files, 11 mentions, comments only (planner/TabExports, Boundary: "legend-engine's routes are the edge's" module).
- native/src/main: 2 files, 9 mentions, comments only (nativelib Compiler, SavedStores).
- sdlc-server (3 files, 36) and depot-server (3 files, 10): mirror UPSTREAM legend-sdlc/legend-depot APIs ("DEPARTURE" notes) -- a different upstream, by design.
- base (3 files, 9), json, arrow_ipc, warehouse: comment mentions only.

---------------------------------------------------------------------------------------------------
## CONSOLIDATED: what the core and the test runner would have to stop knowing
| # | Group | Where | Rough size | V/N | What fixed looks like |
|---|---|---|---|---|---|
| A | Edition code read AFTER the type-checker | planner/BodyPlanner (OfTheDatabase.settle, EditionRules.installedRows), resolver/ClassSources + StoreResolver + UserCallInliner (OutsideAStoreQuery), planner/Placement, resolver/StampedCode, platform/Feature (engine flags settled by the planner) | 8 files, ~450 lines + ~10 call sites | V | the typer emits ordinary calls; nothing after it imports compiler.spec.edition or Feature |
| B | Edition-only functions in lite's catalog and their lowering | builtin/Pure (69 Lite constants, ~45 signatures, DOORS_COMPARISONS), builtin/Comparisons, lowering/AsWritten, lowering/PureTexts, Scalars arms (37 refs, ENGINES_UNCHECKED_INSIDE), SqlFn as-given variants, ROUND-as-given arms in 9 dialects | ~15 files, ~1,500 lines (N est.) | V names, N size | either ruled product functions with neutral docs, or gone |
| C | Door-written typed nodes in the core's typed tree | TypedPrinted, TypedJudgedAtEdge + Lowerer, CollectionLanes, OrderView, StatementEffects | 6 files, ~150 lines | V | not core TypedSpec variants |
| D | legend-engine's grammar inside the parser | GrammarLevel.LEGEND_ENGINE / refusesLiteExtensions (29 branches), engine defaults in PmcdParser/SpecParser/5 section grammars, door.Parse#engine* (edge-only), IslandLanguage.liteExtension | ~12 files, ~200 lines | V | parser has one product grammar; engine refusal is a door's admit |
| E | legend-engine's API/machinery in the catalog and planner | 222 upstream-API literals (toSQLString, executionPlan, toDDL, setUpDataSQLs, testDataGeneration, executeLegendQuery, mayExecuteLegendTest, assertEqualsH2Compatible, PCT, alloy, router); NativeFn handles + NOT_A_USERS_TO_CALL + handsEngineAQuery; StepAfterInlining; EngineHandlers(+tsv); Subsumed; WalledBodies; PlatformPure.UPSTREAM_BODIES; SqlPostProcessors | ~15 files, ~1,300 lines (N est.) | V | catalog declares product functions only; engine names live at the door |
| F | legend-engine's H2 in the product dialect | H2.ENGINE_LEXICON/FREED_BY_THE_ENGINE/NON_KEYWORDS, PRODUCT_SETTINGS vs MODE=LEGACY in H2Connector/Databases | 4 files, ~80 lines | V | H2 dialect from H2's own keywords; engine session = connection data only |
| G | PlanStyle's Writers hook + its threading | database/PlanStyle; ~30 planner signatures (PlanMaker, ProductStatements, PlanEnv, ProgramState, SystemCatalog, SystemRoutes, PlanAllocations) | 8 files | V | connection data only; no harness-overridable writer |
| H | Upstream sentences as lite's own error text | error/ErrorKind, CompileKind, AssertKind (59 RULED literals), result/RaiseWords | 4 files | V (guard) | product wording; upstream wording at the presenter |
| I | Core/test-runner members only the edge calls | EdgeOnlyMembersTest READ_API | 88 members | V (guard) | each moved to the edge or justified as product API without compat docs |
| J | Test runner's compat machinery | section 5 (Edge/NoEdge/Extension/Codec, EdgeRun/Hearing, PrintedAnswer, Side.Printed, EdgeJudged, EdgeJudgedPlans, UpstreamPlans, SeedSqlForms, RefereeCopy, referee DDL/results, Audience, options fields, CanonicalDivergence) | 15 whole files ~1,330 lines + ~250 lines of parts in ~14 files | V | test runner has one product hook at the assert (A4); referee, seed-SQL text, ledger, audience gone |
| K | Commentary explaining the core by compatibility | 776 of 1,138 files, 6,352 mentions | ~6,300 comment mentions | V (counted; ~10% FP) | product javadoc; history in records |
