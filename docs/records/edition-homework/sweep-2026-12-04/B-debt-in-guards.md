# B: debt held in guards (sweep, branch claude/c07-wip-z7trsb, 2026-12-04)

## OneEditionFinishLineTest (core) -- VERIFIED
CORE_TO_GO = 2 (pin comment "3 -> 2" build 4). Live leaving rows: C01 PlanStyle (fate DELETED, still live), C04 SqlDialect#raw (DOOR_INPUT, raw SQL's translation in harness dialects).
Live KEEP rows: C20 compiler.spec.edition.Edition, C21 CrossTypeRule, C22 builtin.Comparisons, C23 parser.GrammarLevel, C24 edge.EngineGrammar, C32 TypedPrinted, C33 edge.PrintedRelations#lift, C36 server.LegendHttpServer$Mount.
CORE_HOOKS: CrossTypeRule (3 impls incl edge.PureCrossTypes), PlanStyle$Writers (GROWN pending), ProgramRunner$ProgramSink, server.MountProvider->edge.EngineMount.
C07 row "AfterInlining" gone (build 3 commit Z) -- but AGENTS.md one-seam table still names planner.AfterInlining/StepAfterInlining as the 5th seam: STALE DOC.

## SystemOneEditionFinishLineTest -- VERIFIED
SYSTEM_TO_GO = 2 (same C01,C04). Live non-deleted system rows:
- C07 testplan.UpstreamPlans HARNESS_HOOK
- C26 PlanningOptions$JudgeMode KEEP
- C27 testexecutionplan.Edge HARNESS_HOOK (SQL-text ledger recorder)
- C28 testexec.EdgeRun HARNESS_HOOK
- C30 test.Audience HARNESS_HOOK (relabelled from DELETED, user option A)
- C31 testexecutionplan.Extension HARNESS_HOOK
- C40 PlanningOptions#catalogPreloaded KEEP
- C41 compat.UpstreamTestBodies KEEP
- C09 EngineTestText gone, fate reclassified DOOR_INPUT "PENDING THE USER'S WORD"
SYSTEM_HOOKS: PlanStyle$Writers->HarnessText (GROWN pending), ProgramSink->TestRunner$Moved, Audience (3 impls), EdgeHearing (3), EdgeRun (3), Edge (2), Extension (4 incl SqlTextAtTheDoor$Judged PENDING), UpstreamPlans (2, NoUpstreamPlans "INTERIM").
HARNESS_PROPERTIES: ~150 names pinned, incl many debug env switches (LL_TMP_DEBUG 4, LL_SHADOW 3, LEGEND_LITE_STAMP_TRACE, LL_STAMP_COUNT...).
DOOR_NAMINGS: 11 files; PctPlanRouteAudienceTest 11->14 GROWN pending; DoorEditionsTest pinned 5 with comment "4 -> 1" (comment inconsistent with pin: hollow note).

## EdgeSeparationTest -- VERIFIED
COMPAT_CLASSES 1: testplan.UpstreamPlans (B2, a compat class in a product package). CODE_OPEN 0, TEST_OPEN 0, CSG_OPEN 0, OPEN_LINES 0, BUILD_OPEN 0, EDGE_ONLY_SQLFN 0.
HOOKS_RULED 4: UpstreamPlans->(product pkg); NoUpstreamPlans->UpstreamPlans ("interim"); testdoor.ExecuteOptions->UpstreamPlans; PlanningOptions->UpstreamPlans. All compat.
Its line total also includes EdgeAuditOpenTest.AUDIT_OPEN (pinned 0), EdgeOnlyMembersTest.OPEN, lens lines (ProductFormsUseTheirArgumentsTest, UpstreamBranchesTest, EdgeOnlyDataTest L-B lines).

## EdgeOnlyDataTest -- VERIFIED
OPEN 15: READ_API 4 (SqlDdl$DropSchema; EnumFacts#decodes/#enums/#properties); DEAD 4 (Evaluation$Site#origin,#path; SqlDml$LoadCsv#types; SqlDml$InsertFromTable) -- "deleted in train 17" promised 2026-11-18, STILL PRESENT (verified in SqlDml.java, Evaluation.java:105) => stale IOU; RULED 4 (PrintedAnswer$BooleanValue/IntegerValue/Lines/Text, build C); RULED_PENDING 3 (ExecutionPlan$Sql#tree "proposal A drop unread MIR tree"; ExecutionPlan$DecimalDigits#precision,#scale "PENDING THE USER'S WORD" since 2026-11-18).
IN_MEANING 0; RULED_IN_MEANING 2 (TypedViewRelation, SqlExpr$PlanParam#valueType).
Compat share: PrintedAnswer 4 + EnumFacts 3 (by the edge) = 7-8 compat; DEAD 4 and Sql#tree/DecimalDigits 3 = product debt.

## HookRulingTest -- VERIFIED
RULED hooks 5: server.MountProvider, testexec.EdgeRun, testexec.EdgeHearing (judged, printed), testexecutionplan.Edge (effect, seed, seeded, effectRan), testplan.UpstreamPlans. All compat.
HOOK_ENTRIES 3: Execution#runOnProjectDatabases(..PlanStyle..), TypedQuery#projectPlan(..PlanStyle), PlanStyle#withWriters (GROWN, pending the user's word).
PRODUCT_REFUSALS 4 (do-nothing objects = hooks per AGENTS.md): NoEdgeRun, NoEdgeRun$Hearing, NoEdge, NoUpstreamPlans (INTERIM).
SPELLING_HOOKS 2: SqlDialect#raw, #raiseMessage (edge overrides). HOOK_ARGUMENT_TYPES 0, FACADES 0.
## HookLambdasTest -- VERIFIED
LAMBDA_HOOKS 1 (PlanStyle -> PlanStyle$Writers, GROWN pending). CLASS_HOOKS 4 (NoEdgeRun, NoEdgeRun$Hearing, NoEdge, NoUpstreamPlans). FACET_FORWARDERS 2 (PlanningOptions#upstreamPlans, SeedSqlForms#upstream). DIRECT_FACTORIES 0.

## EdgeOnlyMembersTest -- VERIFIED
OPEN 0. READ_API 84 (public product members only the edge uses, "not counted"): e.g. EditionRows$DatabaseRow/<init> x2, $Of, $WhenTyped x2, $TraceWords; TypedQuery#inEdition; CrossTypeComparisons#in; ExecuteOptions#recording/withJudges/withUpstreamPlans/withStyle and PlanningOptions twins; JudgeMode#valueOf; PrintedAnswer 4 ctors; EnumFacts 4; ~20 TestDataPlanner facts; Compiler$Target, QueryPlan, PlanJson halves. ~30 name a door/edition/upstream directly; all 84 exist for the edge (surface the edge reaches).
RULED_J21 5: door.Parse#engineDocumentJson, #engineLambdaJson, #engineRecords, PmcdParser#parseDocument(String,boolean), SpecParser#lambdaJson(String,boolean) -- legend-engine grammar level reached by edge alone. All compat.

## CoreContractLedgerTest -- VERIFIED
CONTRACT_MEMBERS (count 9: core members test-runner+compat call directly) = 1,368; finish = the core's named entries (~360 per the public-API proposal). Debt ~1,000.
TEST_ONLY_DOORS (count 5: core test-only units the test machinery calls) = 253; finish = 0. 
PENDING growths: count 9: 1,366->1,377->1,378->1,381->1,382 (build 1: TypedJudgedAtEdge ctor+accessors, TypedQuery#resolved, SourceSubst#letName/#freeVarsOfBody, Census#incKeyed); count 5: 240->250 (build 1), 250->254 (build 3: RoutineCall#of, TypedTestDataGen#params, TestDataGenerationNatives#classifyArg, EnumMappings#of), 240->241 (build 4: PlanStyle#withWriters). 13 PENDING marks in file. All compat/test-runner-facing.

## JavaEvalLedgerTest (core) -- VERIFIED
EVICT_SIZE 10 rows, 1,882 stripped lines (shrink-only ceilings): PCT ValueBridge 417, ModelPacker 318, PctExecuteNative 94 (PCT = 829); edge AggAwareActivities 250 (GREW 226->250 2026-12-03, found late), edge EnginePlans 57 (edge = 307); planner BodyPlanner 290, LetPlanner 191, FramePlanner 167, SidePlanner 60, SystemRoutes 38 (product = 746). Compat share 5/10 rows, 1,136/1,882 lines.
EVICT_NAMES 6 rows, ALL pinned 0 (EnginePlans, Ddl, JsonSourceFrame, TestDataGenerator, ValueBridge, PctExecuteNative): hollow pins, evictions landed; candidates to delete.
## SystemJavaEvalLedgerTest -- VERIFIED
EVICT_SIZE 22 rows, 7,183 lines. Top: AssertVerdicts 1,184; DatabaseJudge 891; compat SqlTextAtTheDoor 864 (766->797->865 PENDING THE USER'S WORD x2, then 864); VerdictSql 858; HostJudgments 624; BodyDriver 490; Equality 343; compat SqlTextVerdicts 312; SideShapes 281; HostJudge 260; EffectPlanner 225; JudgmentFacts 123; AssertRuns 121; compat SqlTextReads 116 (new); TdsCompare 107; PureAsserts 99; compat SqlTextRuns 62; Verdicts 62; AssertErrorRuns 57; EdgeJudgedPlans 54 (new, PENDING); HostSideShapes 27; DatabaseVerdicts 23.
Compat share: 4 rows (SqlText*) = 1,354 lines; the rest the test runner's judges (5,829). Register: EdgeJudgedPlans.java NEW PENDING; plus 2 other "NEW, PENDING" register rows (lines ~995, 1004, 1042).
compat.CompiledPureHostForms: an enum named for a deleted hook (HostForms), now only FLOAT_ULPS=2 + withinUlps used by spec RefereeVerify; "2-ULP bound stays until B3's lift" -- vestige/IOU.

## EditionReadsLedgerTest (core) -- VERIFIED
CORE_READS 48 kinds / 66 call sites of edition/door carriers. 21 kinds/29 sites in compiler.spec (the type-checker, the allowed reader). AFTER the type-checker: 27 kinds / 37 sites: root Compiler/TypedQuery 5/10 (Edition.LITE, PlanStyle.PRODUCT/dialect/objectReferenceConnection); edge 10/13; planner 10/12 (PlanStyle.PRODUCT/dialect/objectReferenceConnection in BodyPlanner, OutputPlan, PlanAllocations, PlanEnv, PlanMaker, ProductStatements, SystemCatalog, SystemRoutes; Feature.answered); server.LiteV1Planning 1; setup.CsvSeed -> SqlDialect.raw 1. Most are PlanStyle reads (C01, fate DELETED).
2 GROWN-pending marks (PureText -> PlanStyle.PRODUCTS/<init>, build 4).
## SystemEditionReadsLedgerTest -- VERIFIED
48 kinds / 54 sites, all in test machinery: compat 19/21, testplan 13/14, testexec 7/9, testdoor 5/5, test 4/5. Readers of Audience, EdgeRun, EdgeHearing, Edge, NoEdge.NONE, NoUpstreamPlans.NONE, UpstreamPlans.engineSeedSql*, PlanStyle.*, SqlDialect.raw, PlanningOptions.catalogPreloaded/withJudges. 3 PENDING marks (HarnessText withWriters; planJson admit/options at legend-engine's project door).

## OneEqualityLedgerTest -- VERIFIED (by counting lines)
LINES pin 12,070 (comparison code across 20 files; must reach the one equality). MEASURED NOW 12,112 (+42): the pin note says "THIS TEST IS RED on the build's branch until the user rules" (raise to 12,112 or delete 42 lines). => a guard knowingly RED, pending the user's word (not phrased with the exact phrase).
CLEAN_EQUALITY_CEILING 1,500 (5 clean classes). DOORS_RULES_LINES 314 (lowering/AsWritten 276 + KindFamilies 38): compatibility doors' comparison rules IN THE CORE's lowering -- compat debt in core. MOVED_IN 4 (EqMember 370, EqNot 145, EqDistinct 110, EqEnum 112).
## OneEqualityGuardTest (core) -- VERIFIED
OUTSIDE 33 files / 148 comparing-instruction sites outside the equality classes (TaggedLists 32, Equalities 22, TestDataPlanner 15, Scalars 14, SideEqualities 11, Lowerer 7 ...); PASSES 3 files/5 (SqlRewriter 3, EnumValueTables, ExistsJoins); DIALECTS 14 files/23 (SameValuesForm 6, CarrierStrategies 5, ...); CHECKER 6 named methods in SideEqualities. Compat share: AsWritten 1; the rest product (second-equality debt).

## ModeBranchCensusTest -- VERIFIED: HOLLOW (report-only)
BRANCHES 1 (Boolean.getBoolean); never fails on a count ("report-only until the program's guard phase makes it shrink-only"). Only asserts it can see edge.PureText. Core main still has 21 env/property debug switches (LL_TMP_DEBUG x3, LL_SHADOW, LL_TDG_DEBUG x2, LEGEND_LITE_*_TRACE ..., TypedQuery legend.plan.roundtrip) -- pinned only as names in SystemOneEditionFinishLineTest.HARNESS_PROPERTIES.
## UpstreamBranchesTest -- VERIFIED
SITES 0 (closed); UPSTREAM_SHAPES 1 ("unionAlias"), EDGE_SHAPE_READERS 1 (foldedAggregate) -- tripwires, no debt.

## CompatSpellingGuardTest (core) -- VERIFIED
REGISTER 56 rows of upstream's spellings in core main, all terminal: RULED 46, STAYS 10, none open. ALL compat vocabulary in the core: legend-pure's error sentences (error/CompileKind 11, AssertKind 9, ErrorKind 20 rows), +0000 (5 files), sql/dialect/H2 ENGINE_LEXICON x3 and SET NON_KEYWORDS (legend-engine's session in the product's H2), TDSNull x11 occurrences (PlatformTypes, TdsChecker, TdsNullForms 3, Typer 4, Scalars 2), TestDataPlanner createRowIdentifier/createTableRowIdentifiers. WORDED_BY_HOOK 0. System twin: TestRunnerSpellingRows 1 row (HostJudgment "No error was thrown").
## ErrorShapeGuardrailTest (core) -- VERIFIED
BROAD_CATCH_COUNTS 22 files / 33 broad catches (GraphEmission 4, LegendHttpServer 4, Compiler 2, HandleStore 2, PureLspServer 2, ProgramRunner 2, ValidateDesugar 2, ...; EngineEnvelope 1 edge). CATCH_RETURNS_VALUE 32, ENDS_WITH_FQN 18, DEFAULT_LITERAL_FALLBACKS 5 (invariant 4 debt, ceilings above zero).
## SystemErrorShapeGuardrailTest -- VERIFIED
11 files / 31 catches: HostAsserts 6, DatabaseAsserts 6, PureTestRunner 4, ServiceTestRunner 4 (compat), BodyDriver 3, AssertVerdicts 3, SqlTextVerdicts 1 (compat), IsolatedRun, TestRunner, EdgeJudgedPlans 1 (NEW PENDING), HostSides.

## TestMachineryLedgerTest -- VERIFIED: all counts at 0 (RUNNER_FILES/LINES, TEST_ONLY, EDGE_TEST_FACING, HARNESS). Tripwire only; HARNESS_DIRS names core/src/edge_harness which no longer exists (by design: "none may come back").
## ParkedWorkLedgerTest (+System twin adds VerdictSql.java to PARK-2) -- VERIFIED
REGISTER 28 anchors over 19 parked items: PARK-1 xstore per-end predicates; PARK-2 (x2) no CSE pass; PARK-3 toString pure ISO vs DB cast; PARK-4 ~groupBy wrapper; PARK-6 (x4) args typed more than once; PARK-7 Any ranked; PARK-8 extra tie-breaks; PARK-9 admits what legend-pure rejects; PARK-10 (x2) ranking not ported; PARK-11 legacy TDS by name; PARK-20 list of decimals not bound; PARK-21 (x4) unbound param kinds; PARK-22 engine JSON spans; PARK-25 shared namespace misses services/data/...; PARK-26 include under two spellings; PARK-27 decimal literal past DECIMAL(38); PARK-28 ~func signature unmatched; PARK-37 2^63 wrap; PARK-38 element kinds not compiled; PARK-39 class mappings skipped.
Compat-fidelity share: PARK-3, 7, 8, 9, 10, 22 (~8 anchors) relate to legend-pure/engine fidelity; rest product.

## OneSeamLedgerTest -- VERIFIED
HOOK_CALL_SITES 25 hooks / 216 call sites (the OLD measure; AGENTS.md's amended finish line "calls from outside a hook's place -> 0" is NOT measured by any guard yet). Biggest: SqlDialect 110 (a hook only because the harness subclasses dialects, C04), EditionRows 26, CrossTypeRule 10, AnsiSqlRenderer 10, Edge 9, LiteV1Api$Models 6, ResultSink 5, TypedPrinted$Print 5, Audience 4, ExtensionCodec 4, ... PlanStyle$Writers 1 (GROWN pending), TypedJudgedAtEdge$Judgment 0 (NEW, PENDING). Two pinned at 0 call sites (TypedJudgedAtEdge$Judgment, LiteV1Api$Runner) -- hooks with no caller: candidates to delete.
WHAT_AM_I 18 "flags in disguise, to delete": CrossTypeRule#answersAKeptComparisonByItsTypes, #readsBodies; EditionRows#edition, #impossibleCastIsTheDatabases; LegendHttpServer$Routes#rawPath; AnsiSqlRenderer#floatLiteralKind, #labelsResults, #supportsQualify, #writesGridReports; SqlDialect#dropsStagedTablesWithTheirTransaction, #floatLiteralKind, #inProcess, #keysSnapshot, #needsStaticPivot, #relational, #stagesSharedRelations, #writesEachReadOfAWithAgain; Edge#records.

## SystemArchitectureTest named maps -- VERIFIED (counted from source)
EDGE_SQL 6 edge classes that build SQL (EnginePlans, EngineSeedText, PureText, compat.HarnessText, TestDataRoutes, PureV1Routes) -- all compat.
EDGE_DIALECT_OVERRIDES 2 (compat.HarnessText$DuckDb, $Postgres: the harness subclasses product dialects = C04's raw translation).
EDGE_VALUE_SPELLERS 3 (PureValueText, Presenter, compat.UpstreamTestBodies) -- BURNDOWN A10.
ENGINE_CELL_WRITER_CALLERS 3 (PureV1Writer, compat.PrintedSides, compat.TdsObjectsWriter) -- "legend-engine's result frame written twice" (A10).
ADMITS 5 (EngineComparisons.query/.asTheDatabases, PureComparisons.asPures, UpstreamTestBodies.admitted/.admittedForPure); READS_WITHOUT_ADMITTING 3-4 (PureText, HarnessText, EdgeServer...).
STATIC_STATE 57 statics: CONSTANT_ARRAY 22, MEASUREMENT 21, RESOURCE 6, RUN_GUARD 4, CACHE 4. 13 of them test-machinery measurement state (TestCensus x2, VerdictCensus x3, CanonicalDivergence x8 incl V7_* and QUARANTINED_WALL_TESTS).
PROTOCOL_DESUGAR_DEBT 36 classes / 288 protocol-constructor calls outside parser/normalizer (shrink-only; measured 389 on 2026-09-22) -- product debt (G1/AGENTS layer contract).
SYSTEM_PLANNER_ENTRIES ~20 entries (listed callers of planner internals from test runner) -- the contract surface.
FACET_KINDS 1 (testplan.UpstreamPlans), PRODUCT_FACET_OBJECTS 1 (NoUpstreamPlans).

## DialectBoundaryTest (+System) -- VERIFIED
RAW_H2_CALLERS 0, DATABASE_TYPE_CASES 0, DIALECT_CONSTRUCTIONS 0, JDBC_URLS 0. DATABASE_TYPE_DECISIONS 1 (Databases.java) + system 1 (RefereeCopy.java, compat referee). DATABASE_NAME_DECISIONS 3 files / 14 (ConnectionSectionGrammar 12, PmcdParser 1, MappingProtocolParser 1 -- parser reading legend-engine's database names).
## PlanTypesAreDataTest -- VERIFIED
PINNED 0. PROSE_RESIDUE 2 (Failure.message; Failure.unjudgedReason -- "removed with that path (B3)", compat appeal path). FACTS default-deny; 3 new compat fact rows PENDING THE USER'S WORD: SqlTextAtTheDoor$Judged.spellings, Appeal$InListSeed.zone, SqlTextAtTheDoor$Judged.contract (+planBindings, sortKeys moved). Compat records in plan data: Appeal$*, SqlTextAtTheDoor$Judged.*, PrintTail$*, PrintedSides$*, JsonWalk$Member, AggAwareActivities$Routed, RefereeLoad.
## OpenClassMembersTest / OpenLineMarkedTest -- VERIFIED
MEMBERS 1 class (testplan.UpstreamPlans, 5 members). Edge-reads floor lowered 100->80->15->10 (PENDING; a floor that follows deletions -- weak/hollow-ish check: "reads > 10").
@OpenLine in main code: exactly ONE -- test-runner/src/main/java/com/legend/testplan/UpstreamPlans.java:28 @OpenLine("B2").
## WalledBodies (core/src/main/.../platform/WalledBodies.java) + SpecBodyCensusTest -- VERIFIED
16 REASONS keys (some are $prop$ prefixes) = 28 walled bodies in the census (pin <= 28; 26->28 2026-12-04 PENDING THE USER'S WORD: legend-pure's testIsPrimitive, testIsEnum). ALL 28 are upstream Pure bodies: ~25 legend-engine machinery (SQL printer sqlQueryToString, DbConfig$prop$*, PostProcessor(s) ids, DynaFunctionToSql, NullOrderingSupport, SchemaState$prop$*, MultiExecutionContext.allContexts, Extension.fetchSerializerExtension, ExternalFormat*Descriptor constraints) + 3 legend-pure PCT tests (testNewGenericFunc, testIsPrimitive, testIsEnum). Compat share 28/28.

## Core guards, second sweep -- VERIFIED by extraction (counts from source)
- DoorInputsRegistryTest: REGISTRY 2 door inputs (edition permanent; grammar level permanent) of CEILING 5; CORE_DOORS ~20 classes outside the reader touching an input (Compiler, TypedQuery, SpecCompiler, Typer ...).
- DataMechanismCensusTest: 15 data mechanisms, 12 Deleted, 5 BOUNDED (kept by ruling): M4 service-suite data via synthetic connection, M9 package setups/fixtures the harness provides between plan and run, M15-fixtures harnesses seed by JDBC, M17 data parsed never loaded, M18 data: payload in statement. Harness share: M4, M9, M15.
- ObservabilityGuardrailTest: ENV_FLAGS 23 env debug flags in main; STDERR_PRINTS ceiling 32; STRING_DISPATCH_SITES ceiling 87.
- PlatformNamesGuardrailTest: FUNCTION_FQN_LITERALS_MAX 347; BARE_NAME_ARMS_MAX 188 (stringly function dispatch).
- CodeShapeGuardrailTest: METHOD_LIMIT 250; MUTABLE_FIELD_ALLOWLIST 185 (incl Typer.edition, Typer.crossTypes, Typer.compared...); SET_ID_SPELLING_OWNERS 2.
- FallbackLedgerTest: 12 files / 32 registered fallbacks (invariant 4 "NO FALLBACKS" debt): MappingNormalizer 9, ViewRelation 5, JoinChainEmission 4, UnionSynthesis 4, DeclaredCoercions 2, MappingValidation 2, +6 singles; NEVER_FIRED_FLOOR 5.
- FixtureWriteCensusTest: 124 sites / 922 fixture writes, CEILING 951.
- IdentityGuardrailTest: 14 pins / 792.
- WriterCarriageGuardTest: 79 entries / 144 (writer carriage registered).
- LegacyReachbackCensusTest FILE_FLOOR 250; JdbcSurfaceCensusTest FILE_FLOOR 778 (floors, not debt).
- TenetRatchetTest: RESULT_SET_ACCESSOR_SITES 9.
- ShadowWalkerCensusTest: 5 shadow walkers / 8 (collectInheritanceMembers 2, declaredPlatformKind 3, nearestMappedAncestor, hasMappedSubclass, pureKindOf).
- LiteralJoinCensusTest: ContextReading 13, GeneratorSplice 2 (constant joins).
- ComparisonDoorReadsRatchetTest: 6 pins, 5 at 0, Comparisons.emptySideByPlace 1 (a door comparison read after the type-checker) -- compat.
- SqlTextRatchetTest: 3 files /16 SQL-shaped literals (TsParser 14, TsPrinter 1, CypherToPure 1).
- HarnessDisciplineTest: 9 files / 33 (RefereeVerify 11, EagerCorpusCompileProbe 8, CrossStoreGuard 5, MinimalCorpus 2, MinimalCorpusTest 2, MetamodelSeeds 2, DuckDbWorkspaces, PlanMaker, DataSources) -- harness/corpus (compat) mostly.
- CompatResourceTest: prelude.pure TDSNull x4 (legend-engine's word in the product's prelude), floor 6.
- RawSqlLedgerTest: RAW_SOURCE_CTORS 3 (Lowerer, AliasPrefix, MirJson).
- RaiseTextGuardTest: EXEMPT 4 (CanonicalRenderSql, PureSql, Scalars, MongoDb).
- ShippedArtifactRootsTest REACH_OPEN/ROOTS_OPEN 0; DanglingStateGuardTest KNOWN_DANGLING 0; SkipCensusTest DISABLED_PINS 0: no debt.

## Compatibility test-runner guards, other -- VERIFIED by extraction
- PlanStyleSurfaceTest: STYLE_METHODS 8, STYLE_SURFACE 19 (PlanStyle grew into a record in build 4: GROWN pending x2) -- while C01 says PlanStyle's fate is DELETED.
- HookRulingsAgreeTest: RULED_UNCOUNTED ~4 (EdgeRun, EdgeHearing, ... HOOK-RULED, uncounted).
- RefereeAppealsCensusTest: 6 referee/appeal classes (SqlReplayReferee, Appeals, Appeal, PlannedAppeals...) in compat.
- PlannerSurfaceTest: EDGE_DOORS 6, EDGE_BOUNDARY 18, ENGINE_EXPORTS 8 (legend-engine's routes surface).
- ProductFormsUseTheirArgumentsTest: RULED 3 (NoUpstreamPlans args unread).
- SqlFnSortedTest: NO_WRITER 7 SqlFn members no dialect writes (DAYNAME, EPOCH_SECONDS, FROM_EPOCH_MS ...); BOTH_WRITERS 3.
- GuardNamesExistTest: ABSENT_ON_PURPOSE 80 tripwire names (a guard that checks guard names exist; sample of 34 names from other guards all exist -- verified).
- System twins: SystemHarnessDiscipline 9/16, SystemFixtureWriteCensus 11/29, SystemLiteralJoinCensus 6/11, SystemOneEqualityGuard 2/15, SystemCodeShape MUTABLE_FIELD_ALLOWLIST 21.
- test-runner ValueTextCensusTest 17/62.
## spec / pct / parser-equivalence -- VERIFIED
- spec ratchets.tsv: dynafn.unsupported 41; engine.handlers.undeclared 142; implementation.kinds.Refused 131, Unimplemented 69; implementation.unrowed 109; upstream.paths 91; corpus excluded 148. SpecBodyCensusTest STDLIB_FAILURES_MAX 6, walls <=28.
- corpus host-judge goldens: FAIL 132 (duckdb) / 121 (h2).
- door-parity-duckdb.tsv: bodies 2613, IDENTICAL 591, UNEXPLAINED 1096, DOOR_REFUSES 212, PRODUCT_REFUSES 714. h2: IDENTICAL 597, UNEXPLAINED 997, DOOR_REFUSES 335, PRODUCT_REFUSES 684.
- PCT channel B ledger.tsv: 234 expected failures (duckdb-lite 59, h2 29, postgres 26, bigquery 22, databricks 21, mysql 18, sqlite 17, mariadb 16, clickhouse 9, snowflake 9, duckdb 4, trino 4).
- PctDisciplineTest ADAPTER_MAX_LINES 626 (legend-pure PCT adapter).
- parser-equivalence OwnDialectCensusTest 23/81; PctParseCensusTest PARSED_FLOOR 236 (floor).
- tools/deps: no debt lists; //core:ladder_report still deps //test-runner:runner_tests_lib (AGENTS.md's named follow-up) -- VERIFIED in core/BUILD.bazel:3503.

## STALE / HOLLOW
1. OneEqualityLedgerTest: knowingly RED (measured 12,112 vs pin 12,070) pending the user -- verified by line count.
2. ModeBranchCensusTest: report-only, cannot fail on count.
3. JavaEvalLedgerTest EVICT_NAMES: 6 rows all pinned 0 (evictions landed): dead weight.
4. EdgeOnlyDataTest DEAD rows (4): "deleted in train 17" (2026-11-18), still present -- verified.
5. OneSeamLedgerTest: measures the OLD number (hooks/call sites); AGENTS.md's amended finish line (calls from outside a hook's place) unmeasured; 2 hooks at 0 call sites.
6. AGENTS.md one-seam table row 5 names planner.AfterInlining / StepAfterInlining hook -- AfterInlining.java deleted (build 3, Z); OneEditionFinishLineTest C07 gone. Doc stale (verified file absent; AGENTS.md mentions it 2x).
7. C01 PlanStyle fate DELETED while build 4 GREW it (record, Writers hook, withWriters) -- the census row and the surface guards pull in opposite directions.
8. OpenClassMembersTest floor ">10 reads", lowered 100->80->15->10 in one day: weak.
9. compat.CompiledPureHostForms: enum named for a deleted hook, only FLOAT_ULPS/withinUlps left.
10. SystemOneEditionFinishLineTest DOOR_NAMINGS: DoorEditionsTest pin 5 with notes "4 -> 1" then GROWN -- muddled note (inferred, low confidence).
11. EdgeOnlyDataTest RULED_PENDING DecimalDigits (since 2026-11-18) and ExecutionPlan$Sql#tree "proposal A": user questions open 16 days.

## ALL "PENDING THE USER'S WORD" / "GROWN, pending" marks (55 raw lines in pending-raw.txt; ~30 distinct marks)
Main code (3): Typer.java:404 and compiler/spec/edition/PlanHandles.java:15 (lite refuses executionPlan, commit Y, S427); compat/SqlTextAtTheDoor.java:60 (Census#incKeyed contract member).
Build 4 / PlanStyle record + Writers hook (8): OneEditionFinishLineTest CORE_HOOKS; SystemOneEditionFinishLineTest SYSTEM_HOOKS; OneSeamLedgerTest; HookRulingTest HOOK_ENTRIES withWriters; HookLambdasTest LAMBDA_HOOKS; PlanStyleSurfaceTest x2; EditionReadsLedgerTest x2 (PureText->PlanStyle.PRODUCTS/<init>); SystemEditionReadsLedgerTest (HarnessText withWriters); CoreContractLedgerTest count 5 240->241.
Build 1 / SQL-text door (one-seam) (~12): CoreContractLedgerTest count 9 1,366->1,377->1,378->1,381->1,382 and count 5 240->250; OneSeamLedgerTest TypedJudgedAtEdge$Judgment hook; SystemOneEditionFinishLineTest C09 fate -> DOOR_INPUT, Extension impl SqlTextAtTheDoor$Judged; SystemJavaEvalLedgerTest SqlTextAtTheDoor 766->797->865, register NEW EdgeJudgedPlans, SqlTextAtTheDoor, SqlTextReads; SystemErrorShapeGuardrailTest EdgeJudgedPlans catch; PlanTypesAreDataTest Judged.spellings, InListSeed.zone, Judged.contract; OpenClassMembersTest floor 100->80; (OneEqualityLedgerTest +42 red, same build, different wording).
Build 3 / commit Y-Z (~10): CoreContractLedgerTest count 5 250->254; SystemJavaEvalLedgerTest register UpstreamDdlTexts; tests pinning lite's executionPlan refusal: ElementConsumptionTest, PlanHandleOnLitesTestDoorTest, PlanHandleOnLitesDoorTest, PlanHandleEditionTest, DatabaseHalfDe5Test, BodyRouterParityTest x2, core/edge_tests.bzl:36.
Build 4 audit (3): SystemOneEditionFinishLineTest DOOR_NAMINGS PctPlanRouteAudienceTest 11->14 and DoorEditionsTest; SystemEditionReadsLedgerTest planJson admit/options x2.
Landing prep: SpecBodyCensusTest walls 26->28 (testIsPrimitive, testIsEnum).
Old (2026-11-18): EdgeOnlyDataTest DecimalDigits precision/scale ("size before the user").
