# Census: compatibility concepts in the core's built-in library and system store

Read-only census, 2026-12-04. Working tree: branch `claude/c07-wip-z7trsb` at `64774559`. Nothing was built or run.
Marks used: **[read]** = verified by reading code or files; **[grep]** = measured by a grep or script (scripts and
outputs are in `/tmp/claude-0/s/840299938062/scratchpad/census-library/work/`); **[inferred]** = judged from names
or context, not proven.

---

## A. How the library is built

1. **The generator** **[read]**: `spec/src/gen/java/com/legend/generators/PreludeGenerator.java` (1,796 lines). It runs
   as a build action (`spec/BUILD.bazel :gen_prelude`, `bazel run //:update_generated`), and
   `PreludeGeneratorTest` regenerates the file in memory to check the committed copy is current. It writes
   `core/src/main/resources/com/legend/builtin/prelude.pure`, which is the generator's output and is not edited by hand.
2. **Its inputs** **[read]**: the pinned legend-engine checkout (three roots, `ENGINE_SPEC_ROOTS`: relationalStore,
   `legend-engine-core-pure`, and the service DSL), the whole legend-pure checkout, `m3.pure`, the engine relational
   corpus tree (`CORPUS_ROOT`) plus `UpstreamFiles.LIBRARY_FILES`/`SHAPE_FILES` (used only for the "T4 receipts", not to
   decide what goes in), **the text of `core/src/main/java`** (Pure.java's hand declarations, plus every FQN the Java
   names), and `SystemMetamodel.source()`.
3. **The rule that puts a declaration in** ("T1" demand, lines ~400-540) **[read]**:
   - (1) **legend-pure's nine platform roots, whole** (`UpstreamFiles.PLATFORM_ROOTS`: m3 core, precise primitives, the
     diagram, graph, mapping, path, store and tds DSLs, and `platform_store_relational`), minus the decided exclusions
     (`meta::protocols::` except the vX_X_X m3 template, `meta::pure::metamodel::path::`) and test packages;
   - (2) **"Java demand"**: every spec class or enum whose FQN appears in a non-comment line of ANY `.java` file under
     `core/src/main/java`. **That includes `com/legend/edge`**: if the edge's Java names an engine class, the generator
     puts it in the core's library;
   - (3) every FQN or bare type that `SystemMetamodel`'s Pure source names;
   - (4) **every Profile in legend-engine's whole checkout** (`src/main/resources`, outside test packages);
   - (5) the types named in the signatures of **legend-engine's `native function` declarations** under the engine roots;
     those natives themselves are emitted too, as "respelled natives" that are declared but not implemented;
   - (6) one engine bodied function kept by membership (`ENGINE_LIBRARY_FUNCTIONS`: `removeAll`);
   - (7) the closure of everything above (`Spec.close`).
   "The corpus names it" is explicitly not a reason to include something (T2).
4. **Same for every edition** **[read]**: yes. `Compiler.boot()` (Compiler.java ~458-480) builds ONE boot layer from
   `Prelude.parsedModel()` and `SystemMetamodel.elements()`. It is cached under one hash of the two sources and joined
   into every graph. No edition, door or grammar parameter reaches it. Today there is **no notion of a declaration that
   exists for one edition's code only**. The edition mechanism (`compiler.spec.edition.EditionRows`, supplied by the
   edge as a service, `edge/EngineEditionRows`, `edge/PureEditionRows`) maps and refuses *functions and rules*
   (calledFunctions, typedFunctions, databaseRows, `PureOnlyTexts`). It never supplies or withholds a *declaration*.
   `bareNames` likewise reads `engine-handlers.tsv` (legend-engine's Handlers.java bare-name registry, 830 rows) for
   every door (`compiler/BareNames.tiered`).
5. **How a class gets rows** **[read]**: a library class has rows only if `SystemMetamodel`'s mapping
   (`meta::lite::metamodel::MetamodelMapping`) maps it to a system table. Graph-lifetime tables are seeded by
   `planner/MetamodelSeeds.rows(table, ctx)`. Query-lifetime tables are given no seed there (`List.of()`) and are filled
   with inline rows under a handle's scope instead (`env.planRows()` / `constructed.register`). Every other library
   class has no rows and is only a type.
6. **Adding declarations from outside the core** **[grep]**: `Runner.registerLibrarySource` (named in AGENTS.md)
   **does not exist in the tree** (no match anywhere). Its successor is test-only:
   `spec/src/test/.../rcorpus/MinimalCorpus` loads the engine's `LIBRARY_FILES` (programs) and `SHAPE_FILES` (classes
   and enums only) into the corpus graph and refuses `meta::pure::functions::` (`refusePlatformNamespace`, guarded by
   `LibraryPlatformNamespaceGuardTest`). When a graph declares an element that the prelude also declares, the graph's
   copy yields and the prelude wins (`Compiler.withoutPreludeShadows`; the prelude's foot lists 128 such "T4
   receipts", most of them engine classes). There is no hook in core, edge, test-runner or compatibility main code that
   adds declarations per edition.

## B. Census of the prelude's declarations

**Measured size** **[grep]** (parse of prelude.pure, `work/decls.tsv`): 687 elements in 193 `###Pure` sections, made up
of 485 classes, 23 enums, 43 profiles, 70 bodied functions and 66 native-function declarations. The caller's "671
declarations, metamodel 208, relational metamodel 175" could not be reproduced. My count by package (classes, enums and
profiles, 551 in all) is: relational::metamodel 126, pure::metamodel 98, pure::mapping 40, pure::functions 40,
executionPlan 20, relational::mapping 19, diagram 18, external::language 17, relational::functions 15,
external::format 13, tds 12, profiles 11, graphFetch 11, external::store 11, and so on. The rest of the library is
outside prelude.pure:
- 18 hand classes in `Pure.java` (12 m3 primitives and others);
- 1,020 native signatures in `Pure.java` (597 distinct FQNs);
- the system layer in `SystemMetamodel.java`: 1 store, 1 mapping, 2 lite datatype classes, 11 `meta::lite::metamodel`
  classes and associations, and 35 functions.

**By origin** **[read: the section header names the spec file]**:

| origin | classes | enums | profiles | fns | natives | total |
|---|---|---|---|---|---|---|
| legend-pure (platform roots, in by rule 1) | 321 | 13 | 13 | 68 | 32 | 447 |
| legend-engine | 164 | 10 | 30 | 2 | 34 | 240 |

**Kinds of the 551 types** (classes, enums and profiles). Groups were assigned by package prefix with a script
(`work/classify.py`); the evidence for each group is the Java that names it (`work/class_refs.tsv`).

| group | n | kind | evidence |
|---|---|---|---|
| legend-pure m3, functions' types, profiles | 133 | LANGUAGE | rule 1 (legend-pure platform whole) |
| legend-pure relational m2 (`meta::relational::{metamodel,mapping,runtime}`) | 122 | LANGUAGE by origin / UNSURE as product | mapped by the system store (Database, Schema, Table, Column, TableAlias, 23 data types, the operation nodes, RootRelationalInstanceSetImplementation...). The readers are Pure reflection programs (below) |
| legend-pure mapping / store / runtime / router / external::store | 53 | LANGUAGE | rule 1. Result, Activity and RelationalActivity are among them |
| legend-pure diagram 18, graph 4, milestoning 9 | 31 | LANGUAGE | rule 1. The server's DiagramService does not read the Pure classes **[grep]** |
| legend-pure PCT harness (`meta::pure::test::{pct,surveyor,fct}`) | 8 | UPSTREAM-ONLY (test machinery) | needed only by the natives executeTest, executePCTTest and loadPCTManifest |
| engine TDS (`meta::pure::tds`) | 11 | PRODUCT | `PlatformTypes.TABULAR_DATA_SET/TDS_ROW/TDS_NULL_FQN`; the user ruled ".csv in product" |
| engine relation / math / regexp helpers (`_Range`, `Rows`, `JoinKind`, RowMappers...) | 8 | PRODUCT | OverChecker, JoinChecker, Lowerer |
| engine graphFetch AlloySerializationConfig | 1 | PRODUCT | GraphEmission |
| **engine execution plan** (`meta::pure::executionPlan::*` 19, graphFetch::executionPlan 3, SQLExecutionNode, RelationalInstantiationExecutionNode, SQLResultColumn, QueryMetadata, PreAndFinallyExecutionSQLQuery, VarPlaceHolder) | 28 | UPSTREAM-ONLY | every query door refuses plan handles by name (S427, `StepAfterInlining.REFUSING`). Rows come from `edge/EnginePlanRows` alone |
| **engine SQL AST and mappers** (`meta::relational::metamodel::` engine part: CreateTableSQL, UpsertSQLQuery, CommitQuery, RelationalMapper/DatabaseMapper/SchemaMapper/TableMapper, RelationalLambda..., TableTDS) | 22 | UPSTREAM-ONLY | no Java FQN reference at all **[grep]**; in by closure **[inferred]** |
| **engine SQL generator** (`sqlQueryToString` 13: DbConfig, DbExtension, GenerationState, ToSql...; `sqlstring::SQLResult`) | 14 | UPSTREAM-ONLY | named in the signatures of setUpDataSQLs and toSQL. SQLResult is the type of toSQL's handle (S427) |
| **engine router** (`router::metamodel/routing/extension`, `graphFetch::routing`, StoreQuery, TabularDataSetImplementation, ModelUnit) | 12 | UPSTREAM-ONLY | only `RouterExtension` is named, by SystemMetamodel's `routerExtensions` body |
| **engine extensions** (Extension, ModuleExtension, SerializerExtension, FeatureExtension, GrammarExtension, TdsToRelationExtension, StoreContract) | 7 | UPSTREAM-ONLY (concept), though `Extension` is in product signatures | `extensions:Extension[*]` is a parameter of execute, executionPlan and toSQL in Pure.java |
| **engine external format / binding / dataQuality / EmbeddedData** | 17 | UPSTREAM-ONLY | only WalledBodies names two of them; the T4 receipt list shows corpus demand |
| **engine native-signature types** (io::http 4, java compiler 7, vcs 3, CompilationResult/Failure, ProfileResult, TestedByResult) | 18 | UPSTREAM-ONLY | in by rule 5, for natives lite does not implement |
| **engine profiles** (java-generation 10, json schema 4, avro, rosetta, openapi, powerbi, graphQL, sql, SDT, elasticsearch, dataSpace, generation, dq, rule, cipher, enterprise, paramTest, PCTRelationQualifier) | 30 | UPSTREAM-ONLY (names only) | rule 4 |
| engine connections / runtime (`pure::alloy::connections` 9, RelationalDatabaseConnection, ModelChain/JsonModel/PureModel connections, EngineRuntime, PackageableRuntime, RelationalExecutionContext) | 16 | UNSURE | ContextReading reads Mapper, SchemaNameMapper and TableNameMapper; ConnectionSpecification reads LocalH2. The deciding question: does lite's own runtime grammar promise these connection kinds as Pure values? |
| engine JSON (`meta::json` JSONElement...) | 8 | UNSURE | JSON natives are product SCALAR_RULEs (`JsonLane`), but AGENTS says the JSON walk is legend-engine's door only |
| engine lineage (`scanProperties` Res/PropertyPathNode/PropertyPathTree, RelationTree, ColumnWithContext) | 5 | UNSURE, leans upstream | written only by the scan handles. No server route reads lineage **[grep]** |
| engine test-data generation (RelationalCSVData/Table, TableRowIdentifiers, RowIdentifier, TestDataGenResult, TemporalMilestoningDates) | 6 | UNSURE | the core has `testdatagen/` and the product door does not refuse the natives. The only routes are the edge's `TestDataRoutes` **[grep]** |
| engine AggregationAwareActivity | 1 | UNSURE | census C15 ruled "routedTo" a product fact. The printed text is the edge's |

**Totals for the types**: LANGUAGE 339 (some of whose 122 relational-m2 classes are arguable); PRODUCT 20; UPSTREAM-ONLY
156 (28 + 22 + 14 + 12 + 7 + 17 + 18 + 30 + 8); UNSURE 36. **Natives in prelude.pure (66)**: the footer says "64
upstream natives the platform does not implement... a call fails at lowering". The 34 from legend-engine include
compileJava, legend::compile/compileVS/compilePMCD, cipher, readFile, traceSpan, versionHistory, ide::debug,
parseSqlStatementToJson, runSqlDialectTestQuery and isOptionSet. The 32 from legend-pure are reflection natives
(newClass, reactivate, pathToElement...), PCT natives, and fetchDbImportedKeysMetaData/loadValuesToDbTable. All 66 are
declared but not implemented, so every one is either upstream-only or a language gap.

## C. The system store (SystemMetamodel, 33 tables)

| tables | filled by (today) | read by | kind |
|---|---|---|---|
| classes, properties | MetamodelSeeds (planner), from ModelContext | `Class.all()` and property reflection | LANGUAGE (legend-pure PCT getAll; METAMODEL_STORE_HANDOFF) |
| mappings, mapping_includes, mapping_includes_closure, mapping_store_resolutions, class_mappings, set_ancestry, group_by_mappings, enumeration_mappings, enum_value_mappings, enum_value_sources, property_mappings | MetamodelSeeds | the mapping navigations: SystemMetamodel's bodies for classMappingById, rootClassMappingByClass, allPropertyMappings, resolvePrimaryKey, superMapping, extractDBs... | UNSURE. The functions are legend-pure's (platform_dsl_mapping) except extractDBs and allSuperSetImplementations, which are engine's. They were built "by witness" for the engine corpus's typeInference family (MetamodelQueryFunctionsTest javadoc), but the product door can run them (`ProductRun` opens `SystemDatabase.leases`) |
| databases, schemas, relational_elements, data_types, view_column_mappings | MetamodelSeeds / OpSeeds | store reflection: mainTable, schema(), table(), column(), inferRelationalType (engine), dataTypeToSqlText | UNSURE, the same as above |
| **plans, plan_nodes, plan_template_functions, plan_function_parameters, plan_node_closure, plan_connections, plan_connection_sqls (7)** | **only `edge/EnginePlanRows.rows`, called from `edge/EnginePlans` (line 237), the harness's step after inlining** **[read]**. MetamodelSeeds gives them none. `PlanAllocations.registerPlanRows` hands the call to the installed step, and the product's step (`REFUSING`) refuses it | legend-engine tests' plan reads | **UPSTREAM-ONLY.** On `origin/claude/build-noplantext-f4703r` `EnginePlanRows` is deleted, while SystemMetamodel there still declares all seven (13 mentions of plan_nodes) **[grep]**: tables declared with **no writer** |
| functions, value_specifications | resolver `FunctionBodyRows` (ElementReferences:292) | `$lambda.expressionSequence` reflection | UNSURE: m3 is legend-pure's, the use is the corpus's |
| vs_primary_key_columns | FunctionBodyRows via `lineage/PkInference` | `inferPrimaryKeyColumnNames` (an engine pureToSqlQuery function) | UPSTREAM-ONLY [inferred] |
| relation_trees, relation_tree_nodes, relation_tree_node_columns, column_contexts | planner `PlanAllocations.registerLineageRows/ColumnLineageRows` (core's `lineage/`) | scanRelations and scanColumns handles; relationTreeAsString (4) and relationTreeLines | UNSURE, leaning UPSTREAM (lineage is legend-engine's API; there is no product route) |
| results, activities | planner `PlanAllocations.registerActivityRows` (called by ProgramFrames, test-runner TestKinds and BodyDriver) | `execute(...).activities`. **Ruled product** for an inline execute (QueryDoorTest `anInlineLazyExecuteReadIsPlanned`, "M3f, D15") | PRODUCT by ruling. Result, Activity and RelationalActivity are legend-pure classes. The AggregationAwareActivity kind is engine's |

The 35 functions SystemMetamodel declares are: 20 are legend-pure library functions reimplemented over rows (the
prelude footer's "system-owned"); the others are allNodes, routerExtensions,
expressionSequenceReturnsAtLeastToOneDataType, inferPrimaryKeyColumnNames, inferRelationalType ×2, extractDBs,
relationTreeAsString ×4, relationTreeLines, getLowerBound, allSuperSetImplementations and a second
propertyMappingsByPropertyName. At least the first four are UPSTREAM-ONLY **[inferred by package]**.

## D. Natives (Pure.java catalog, 1,020 overloads) that are upstream-only

Measured from native-claims.tsv **[grep]**, as names (overloads in brackets):
- **Plan, SQL and DDL text, 11 (19)** (S427): executionPlan (6), toSQL, toSQLString, toSQLStringPretty (2),
  toNonExecutableSQLString, planToString, planToStringWithoutFormatting, createSchemaStatement, createTableStatement
  (2), dropSchemaStatement, dropTableStatement (2). Every product door refuses them by name
  (`planner/StepAfterInlining.refusal`, installed as `REFUSING`). They are answered at the edge
  (`edge/EnginePlans`, `SqlTextInputs`; `compat/SqlTextAtTheDoor`/`SqlTextVerdicts`; `compat/EnginePlanTexts` on the
  noplantext branch).
- **Plan, routing and orchestration wrappers, 8 (17)**: executionPlan::execute, withFeatureFlags, preval (2),
  alloyConfig (5), relationalMapperPostProcessor, the 3 relational postProcessors (ContextOption),
  concatenateTemporalTdsQueries. They are read through by the core's resolver and typer (ExecuteChainAssembly,
  StoreResolver, ContextReading), so they are not refused.
- **legend-engine test and service machinery, 7 (10)**: setUpDataSQLs (3), setUpDataSQLsV2, mayExecuteAlloyTest,
  mayExecuteLegendTest, objectReference ×3. The setups are EFFECTs, which `QueryDoor` refuses on the product door and
  the test road runs (`testplan/Seeds`, BodyDriver).
- **Raw database effects, 9 (15)**: executeInDb (3), executeInDbToTDS, dropAndCreateTableInDb (2),
  dropAndCreateSchemaInDb (2), loadCsvToDbTable, createTempTable (2), dropTempTable, fetchDb*MetaData ×4 (carriers).
  `QueryDoor` refuses EFFECT and RAW_SQL on product doors; PCT and the corpus run them.
- **Lineage 4 (5) and test-data generation 4 (5)**: UNSURE (see section B).
- `meta::relational::tests::csv::toCSV` (3): a Verdict family, printed at the edge (`PrintedRelations`).
- `router::execute` (3) and `executeLegendQuery` (2): product-reachable when read inline. A let-bound one is refused
  (`LET_EXECUTE`).

Together that is about 41 names / 66 overloads in the catalog that are UPSTREAM-ONLY or UNSURE. On top of these come
the 66 unimplemented natives in prelude.pure.

## E. What a split would touch (facts only)

- **Literal FQN mentions of UPSTREAM-ONLY names** in `core/src/main/java` **[grep, `work/up.py`]**: Pure.java 151,
  NativeFn.java 48, PlatformTypes.java 32, SystemMetamodel.java 33, WalledBodies 7, CoreFn 6, plus 8 more files with
  1-4 each. The edge has 1.
- **Uses of the upstream constants** (`PlatformTypes.EXECUTION_PLAN/SCAN_*/EXECUTE*/SET_UP_DATA_SQLS/TO_CSV/EXECUTE_IN_DB*/...`,
  `NativeFn.Handle/JavaRoutine/DdlStatement/ContextOption/PlanWrapper/ObjectReference/Carrier`): **33 non-edge core
  files, 107 sites**, listed in `work/upsites.txt`. These include the planner (PlanAllocations, StepAfterInlining,
  AfterInlining, BodyPlanner, QueryDoor, LetPlanner, FramePlanner, ProductStatements), the resolver (StoreResolver,
  ElementReferences, RoutingContext, ObjectReference*, Substitution, DriverPkAppend), the typer (NativeDispatch,
  ExecuteChainAssembly, UserCallInliner, GeneratorSplice, ResultEnvelopeSplice, OrderView, Overloads, AssertConditions,
  ContextReading, TypedSubst, CatalogGrids) and the lowering (Lowerer, SqlPostProcessors, PlatformRegistrations).
- **The S427 refusal alone**: 14 core files name the plan, SQL or DDL text natives (StepAfterInlining.noValueOfTheCores
  names `PlatformTypes.EXECUTION_PLAN`, `NativeFn.DdlStatement` and `RoutineCall`). `PlatformTypes.handleRowClass` maps
  the handles to row classes (ExecutionPlan, RelationTree...).
- The system store's Pure source spells the plan, lineage and activity classes in Java string constants
  (`PLAN_NODE_KINDS`, `CONNECTION_KINDS`, `DATASOURCE_KINDS`, `ACTIVITY_KINDS`). `MetamodelSeeds` has a `case` that
  names all 16 query-lifetime tables.
- **The generator's Java-demand rule** means any FQN the edge's Java names (edge is under `core/src/main/java`) is pulled
  into the core's library. A split needs that input changed.
- **Guards that look at this** **[read]**:
  - `PreludeGeneratorTest`: the file is current.
  - `CompatResourceTest`: prelude.pure and the .tsv files are scanned for compatibility *spellings* only, with one pin
    (TDSNull ×4).
  - `CompatSpellingGuardTest` / `CompatConstantPoolTest`: Java sources and constants, for spellings.
  - `UpstreamBranchesTest`: lowering/resolver/testexec branches on upstream shapes.
  - `PlatformNamesGuardrailTest`: FQN `equals` literals outside PlatformTypes.
  - `NativeCatalogGovernanceTest`: the lite-internal natives.
  - `LibraryPlatformNamespaceGuardTest`: the corpus loader.
  - `EdgeSeparationTest`, `ArchitectureTest.noProductClassReachesTheEdge`: product→edge dependencies.

  **None of them** classifies a prelude declaration, a native signature or a system table by audience, and none counts
  upstream-only *declarations* or *tables*. A Pure resource's declarations and `SystemMetamodel`'s table definitions are
  unguarded with respect to compatibility.

## F. Size and key facts

**Size**: about 160-200 library types are upstream-only (156 firm, 36 unsure). Add 2 engine functions, 66 unimplemented
upstream natives in prelude.pure, about 41 names / 66 overloads of catalog natives (of which 11/19 are refused
outright), 8 of the 33 system tables (the 7 plan tables and vs_primary_key_columns; another 4 lineage tables are
unsure), about 4-11 system functions, and about 33 core files / 107 Java sites that name them.

**Key facts**:
1. The library is one boot layer, identical for every edition. The edition mechanism covers functions only, never
   declarations, and nothing outside the core can add a declaration per edition today.
2. The generator's inclusion rule is driven partly by *upstream's* files (all engine profiles, the types in the engine
   natives' signatures) and by *any FQN the core's Java names, the edge included*. Compatibility code therefore pulls
   declarations into the core automatically.
3. The seven plan tables are written by the edge alone today. On the noplantext branch they have no writer but are
   still declared.
4. The upstream-only names are known to the core in about 107 places outside the edge (refusals, handles, wrappers,
   effects). Many of these are the core *refusing* or *reading through* the names, so removing the declarations moves
   or removes those refusals too.
