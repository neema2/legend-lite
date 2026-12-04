# Deleting `PlanStyle` whole: findings (read-only, branch claude/c07-wip-z7trsb, 2026-12-04)

Assumption from the brief: `Writers` is deleted by other work, so `style.dialect(type)` becomes `Databases.dialect(type, style.settings())`.
"Inferred" marks anything I did not read directly.

## Headline facts (read before the sections)

1. **H2's settings never change a written SQL text.** `H2` keeps its settings in one field (`sql/dialect/H2.java:240`, set at `:250-252`), and the only place it reads them is `databaseSettings()` (`H2.java:112-113`). The one caller of `databaseSettings()` in main code is `planner/Targets.java:83` (`Targets.settings(dialect)`), which turns them into the plan target's `DatabaseSettings`. **So the settings are target data and nothing else.** Every `style.dialect(type)` call that only *writes SQL* (float-literal kind, activity SQL, catalog statements, `withDialect`) gives the same text with either settings list.
2. **The settings matter at exactly two places, and a connection is in hand at both:** `PlanMaker.decide` (`PlanMaker.java:547-551`), which feeds `Targets.of`/`repeatable`, and the test planner's body dialect (`TestPlanner.java:50`), which reaches `JudgePlans.target` (`JudgePlans.java:49-58`), then `Targets.repeatable`. Both call `Compiler.executesOn(ctx, runtime)` first, and it returns `Target.Declared(type, connections)` (`database/Target.java:24`), so the `ConnectionDefinition`s are right there.
3. **The system catalog does not need the settings.** Its target is built with `catalogDialect` (`SystemCatalog.java:54-55, 104, 122, 145-151`), which is `Databases.dialect(type)` on product settings, whatever the style is. `SystemCatalog.dialect(runtime, style)` (`:36-39`) and `SystemRoutes.Route.dialect(style)` (`SystemRoutes.java:31-33`) only choose the dialect that writes the statement text, which point 1 makes independent of settings. **They can lose the style today without changing any answer.**
4. **The object reference's connection is a single per-door constant, and it is meaning, not connection data.** On the edge it is `engineTestConnection("GMT")` (`edge/PureText.java:131`), the same for every database and every program. The resolver builds the reference's prefix from the typed `alloyConfig(... includeObjectReference)` call (`resolver/GraphEmission.java:3060-3081, 3190-3196`; `StoreResolver.java:3358`). That makes it a good fit for an **edition row the type-checker writes**, not for a connection field.
5. **Five PlanMaker methods take a `PlanStyle` and never read it:** `staging` (`PlanMaker.java:864-865`), `countOf` (`:943-944`), `count` (`:958-960`), `keyed` (`:1072-1073`) and `rowsOrGridKeyed` (`:1132-1134`). `typed` (`:984-985`) only passes it on (`:1011, 1015, 1024`). `OutputPlan.java:103` passes `PlanStyle.PRODUCT` to `countOf`, which ignores it.

---

## 1. The carriers

### core/src/main

| Class (file:line) | Holds or takes | Gets it from | Hands it to |
|---|---|---|---|
| `database/PlanStyle.java:27` | the record itself; `PRODUCT` `:62`; `dialect(type)` `:71-73` | n/a | n/a |
| `edge/PureText.java:138-139` | `EDGE_CONNECTION` constant; `dialect(type)` `:158-162` | built from `ENGINES_H2_SETTINGS` `:117-118` and `ENGINES_TEST_CONNECTION` `:131` | every edge door, plus `compat.HarnessText` |
| `edge/HostAnswers.java:253, 307` | a local variable | `PureText.EDGE_CONNECTION` | `TypedQuery.plan(runtime, style)` (arrowPlan; jsonPlan, inferred to take the same path) |
| `edge/EdgeServer.java:41-42` | argument | `PureText.EDGE_CONNECTION` | `Execution.runOnProjectDatabases(..., style, output)` |
| `edge/PureV1Routes.java:285, 290, 390` | argument | `PureText.EDGE_CONNECTION` | `TypedQuery.executionPlan(.., style)`, `TypedQuery.plan(.., style)`, `ProductStatements.lowerTestDataSeed(.., style)` |
| `Execution.java:74-81, 85-90` | parameter | its caller (PCT test code, EdgeServer) | `TypedQuery.executionPlan/projectPlan(.., style)` |
| `TypedQuery.java:218-293` | parameter of `plan`, `executionPlan`, `projectPlan`, `planned` | its caller; the overloads without a style pass `PRODUCT` (`:219, 263, 279`) | `PlanMaker.plan(this, runtime, features, projectDatabase, style)` `:291-293` |
| `planner/PlanMaker.java` | parameter of `plan` `:91-92`, `program` `:377-378`, `programmed` `:422-425`, `repeatableTarget` `:536-540`, `decide` `:547-551`, plus the unused ones above | its doors | `decide` gives `style.dialect(type)` `:550`; `SystemCatalog.dialect(.., style)` `:154, 430, 672`; `ProgramState` `:449`; `ProductStatements.prepare(.., style)` `:595, 631, 676` |
| `planner/PlanMaker.java:202, 215, 527` | `PlanStyle.PRODUCT` | constant | snapshot copy (`copyInto`) and `runtimeTarget` |
| `planner/ProgramState.java:38, 72, 102` | field and `style()` | PlanMaker | `ProductStatements`, `SystemCatalog.dialect`, test-runner `TestKinds` |
| `planner/ProductStatements.java:82-124, 219-220, 467, 473-478` | parameter | PlanMaker, test-runner | `PlanEnv.of(ctx, runtime, null, style, features)` `:220` |
| `planner/PlanEnv.java:33-46` | record component `style` | `PlanEnv.of` `:55-62` | `floatLiteralKind()` `:77-81`; `configure()` gives `objectReferenceConnection()` `:185-195`; copied by each `with*` |
| `planner/PlanAllocations.java:148-149` | reads `env.style()` | PlanEnv | `dialect(type)` for an activity's SQL |
| `planner/SystemCatalog.java:36-39` | parameter | PlanMaker | `style.dialect(engine)` |
| `planner/SystemRoutes.java:31-33, 69-70` | parameter of `Route.dialect`; `env.style()` | PlanEnv | `style.dialect(engine)` |
| `planner/OutputPlan.java:103` | `PlanStyle.PRODUCT` | constant | `PlanMaker.countOf` (unused) |
| `Compiler.java:963-966` | `PlanStyle.PRODUCT` | constant | `Lowerer.withObjectReferenceConnection("")`; `PRODUCT.dialect(type).floatLiteralKind()` |

### test-runner/src/main

| Class (file:line) | Holds or takes | From | To |
|---|---|---|---|
| `testplan/PlanningOptions.java:39, 66, 108` | record component `style`, `withStyle` | `ExecuteOptions` | TestPlanner, BodyDriver |
| `testdoor/ExecuteOptions.java:33, 75-76` | `NONE` built with `PlanStyle.PRODUCT`; `withStyle` | doors (HarnessDoor.dressed, EngineProjectAudience) | `PlanningOptions.withStyle` |
| `testplan/TestPlanner.java:50-51, 59-60, 203` | `options.style()` | PlanningOptions | `dialect(type)` (the body dialect); `GeneratedTestData.planned(.., style)`; `TestDoor.planned(.., style, ..)` |
| `testplan/TestDoor.java:111, 121-139, 178` | parameter; `PRODUCT` for facts | TestPlanner | `PlanMaker.program(.., style)` `:139`; `PlanMaker.repeatableTarget(.., style)` `:178` |
| `testplan/BodyDriver.java:76, 160` | `options.style()` | PlanningOptions | `PlanEnv.of(.., style, ..)`; `withTarget`, through `style.dialect(..)` |
| `testplan/GeneratedTestData.java:44, 54, 199, 212, 227-228` | parameter | TestPlanner | `PlanEnv.of(.., style, ..)` |
| `testplan/TestKinds.java:199, 277, 354, 394, 405, 466, 489` | `program.style()` (ProgramState) | ProgramState | `ProductStatements.*` |
| `testplan/JudgePlans.java:99, 410`; `DatabaseAsserts.java:460` | `env.plan().style()` | PlanEnv | `ProductStatements.*` |

### compatibility/*/src/main

| Class | Holds or takes | From | To |
|---|---|---|---|
| `compat/HarnessText.java:43` | `HARNESS_CONNECTION = EDGE_CONNECTION.withWriters(..)` | PureText | HarnessDoor |
| `compat/Harness.java:52-60, 84-86` | `Function<HarnessDoor,PlanStyle>`: `bodyStyle` (PCT_BODIES, EDGE_TESTS) or `harnessStyle` (CORPUS) `:30-41` | its enum constants | `HarnessDoor.style(harness)` |
| `compat/HarnessDoor.java:46, 54, 63, 89-97, 178-186, 244-249, 270-273` | `bodyStyle` (LITE: `PRODUCT`; PURE and ENGINE: `EDGE_CONNECTION`) and `harnessStyle` (`HARNESS_CONNECTION`) | enum constants | `dressed()`: `options.withStyle(style(harness))` |
| `compat/EngineProjectAudience.java:50` | `ExecuteOptions.NONE.withStyle(PureText.EDGE_CONNECTION)` | PureText | the test runner |

The wasm boundary (`wasm/src/edge/.../EdgeBoundary.java:61`) and the server's own routes name `PlanStyle` only in comments. They go through `TypedQuery`/`Execution` overloads that pass `PRODUCT`.

### Chains, door to point of use

- **Product query:** `Execution.run(..)` or `TypedQuery.plan/executionPlan/projectPlan(runtime)`, which passes `PlanStyle.PRODUCT` (`TypedQuery.java:219/263/279`), then `PlanMaker.plan`, then `decide` (`dialect`, which gives the target's settings), then `ProgramState`/`ProductStatements`, then `PlanEnv`, which leads to `floatLiteralKind` and `configure` (the object reference).
- **Product test body:** `ExecuteOptions.NONE` (`PRODUCT`), then `PlanningOptions`, then `TestPlanner.plan` (`:50` dialect), then `BodyDriver.ExecEnv.of`, which gives `PlanEnv` and `JudgePlans.target` (settings via `Targets.repeatable`). In parallel, `TestDoor.planned`, then `PlanMaker.program`/`repeatableTarget`.
- **Edge server doors:** `EdgeServer.runner`, `PureV1Routes.generatePlan/loweredSeed` and `HostAnswers.arrowPlan/jsonPlan` all pass `PureText.EDGE_CONNECTION` into `Execution`/`TypedQuery`/`ProductStatements`, and from there the same chain as the product.
- **Harness (corpus, PCT bodies, edge tests):** `HarnessDoor.options/dressed`, then `Harness.style(door)` (`bodyStyle` or `HARNESS_CONNECTION`), then `ExecuteOptions.withStyle`, then the test-body chain. **PCT channel A** (test code, `pct/.../PctPlanRoute.java:121-124, 159`) calls `Execution.run(.., door.style(PCT_CASES), ..)`.
- **legend-engine project tests:** `EngineProjectAudience.java:50`, then `ExecuteOptions`, then the test-body chain.

## 2. The points of use

Only three operations read a `PlanStyle`. `settings()` is never read directly in main code: it reaches its use only through `dialect(type)` (`PlanStyle.java:71-73`). The other two are `objectReferenceConnection()` and `dialect(type)`.

| # | Site | What it does | Settings matter? | Connection in hand? |
|---|---|---|---|---|
| U1 | `PlanMaker.decide` `PlanMaker.java:547-551` (callers: `plan` `:97+`, `programmed` `:426`, `repeatableTarget` `:538-540`) | the dialect of the program's target, which then gives `Targets.of/repeatable` and the target's settings (`Targets.java:24-28, 35-42, 61-74, 82-86`) | **YES**, the only route for H2's MODE into a product or edge plan | YES: `Compiler.executesOn(ctx, runtime)` returns `Target.Declared(type, connections)` (`Compiler.java:809-863`; `Target.java:24`). Later, `Targets.settings(database, dialect)` holds the plan `Database.Declared(connection)` (`ExecutionPlan.java:1205`). |
| U2 | `TestPlanner.java:50-51` | the body's dialect, which goes to `BodyDriver.ExecEnv.of`, then `JudgePlans.target(executesOn, dialect)` (`JudgePlans.java:49-58`), then `Targets.repeatable`, which gives the settings | **YES** | YES: `executesOn(typed.context(), runtimeFqn)` on the same line; `JudgePlans.target` reads `d.connections().get(0)` |
| U3 | `BodyDriver.java:160-162` (`withTarget`) | re-dialects the PlanEnv for a catalog target or back to the runtime | no (text only) | YES for the runtime's case (`executesOn`); none for the catalog's (engine type only) |
| U4 | `PlanEnv.floatLiteralKind()` `PlanEnv.java:77-81` | the float literal kind of the runtime's database | no (`floatLiteralKind()` does not read settings) | YES (`executesOn(ctx, runtimeFqn)`) |
| U5 | `PlanAllocations.java:148-149` | the dialect an activity's lite SQL is rendered in | no | YES (`executesOn`) |
| U6 | `SystemCatalog.dialect` `SystemCatalog.java:36-39` (from `PlanMaker.java:154, 430, 672`) | the catalog statement's dialect | **no**: the catalog's target is `catalogDialect` (product), `:54, 104, 122, 145` | **NO user connection**: only the catalog's engine type. It can read `Databases.dialect(type)` (the product's), which is what its target already uses. |
| U7 | `SystemRoutes.Route.dialect` `SystemRoutes.java:31-33`, `onCatalog` `:69-70` | same as U6, for a test body | no | **NO user connection** (engine type). Same answer as U6. |
| U8 | `PlanEnv.configure` `PlanEnv.java:185-195` | `Lowerer.withObjectReferenceConnection(style.objectReferenceConnection())` | n/a | the runtime and frame are in hand (`frame.timeZone()` `:156-158`, `frame.databaseType` `ExecutionContext.java:56-57`), but see section 4: the value is not derived from them today |
| U9 | `Compiler.lowerResolved` `Compiler.java:963-966` | `PRODUCT.objectReferenceConnection()` (`""`) and `PRODUCT.dialect(type).floatLiteralKind()` | no | runtime yes (`executesOn`). **No door at all**: the product's road. It needs `""` and `Databases.dialect(type)`. |
| U10 | `PlanMaker.java:202, 215, 527`; `ProductStatements.java:467`; `OutputPlan.java:103`; `TestDoor.java:111` | `PlanStyle.PRODUCT` constants (copyInto, runtimeTarget, seeds, countOf, facts) | U1-type where they reach `decide` | yes (or unused, countOf) |

**Where no user connection is in hand:**
- **U6 and U7, the system catalog.** They need no settings: the target is product-made, the text is settings-independent, so they read `Databases.dialect(engine)`.
- **U9 and the product's `lowerResolved`.** No door, so the product's values apply.
- **The PCT/test-body facts call.** `TestDoor.java:111` uses `PlanStyle.PRODUCT` for facts, which read neither value (inferred from the comment at `TestExecution.facts` in AGENTS.md: "plans, never runs").
- **No site needs the settings before a runtime is chosen.** `TestPlanner.plan` resolves `runtimeFqn` (`:48`) before it asks the dialect.

## 3. H2's settings

- **The model connection (`model/ConnectionDefinition.java:33-39`)** has `qualifiedName, storeName, databaseType, specification, authentication, rowMappers`. **There is no settings field.** The model `ConnectionSpecification` variants (`model/ConnectionSpecification.java:60-137`: InMemory, LocalFile, LocalH2, EmbeddedH2, StaticDatasource, Trino, ...) carry no session settings either.
- **The typed frame (`compiler/spec/typed/ExecutionContext.java:50-62`)** carries `timeZone` and `databaseType` read from an inline runtime (`ContextReading.java:70-73`). There are no H2 settings.
- **The plan's connection (`executionplan/Connection.java:16`, built by `planner/ConnectionPlans.of` `:23-26`)** has no settings either.
- **The plan target already carries settings as data:** `ExecutionPlan.Target(..., settings, ...)` (`:1044`), `DatabaseSettings(required, readBack)` (`:1115-1131`) with `THE_DATABASES_OWN` for a declared database lite does not make. Exec reads only these (`exec/PlanSessions.java:307-431`, `SystemDatabase.java:124`, `JdbcStatements.java:232`, `exec/Sessions.java:538-576`). **Exec needs no change.**
- **`SqlDialect.DatabaseSettings`/`Setting`** (`SqlDialect.java:84-105`) is the dialect's declaration. `Targets.settings(dialect)` (`Targets.java:82-86`) copies it into the plan. `Targets.settings(database, dialect)` (`:35-42`) writes it only when `madeInProcess(database)` (`:47-55`): Platform, System, or an in-memory Declared connection. Any other database gets `THE_DATABASES_OWN`.
- **`H2.java`:** `PRODUCT_SETTINGS = MODE=REGULAR, DEFAULT_NULL_ORDERING=LOW` (`:57-58`), the constructor `H2(List<Setting>)` (`:250-253`), and `settings(required)` (`:66-75`, which builds the read-back SELECT).
  - **H2's reads of its settings: one, `databaseSettings()` `:112-113`.**
  - No rendering method reads them. The null order is written on every sort key (`H2.java:51-53` comment; `ExecutionPlan.java:1113-1114`: "The product's answers do not depend on them").
- **`Databases.java:73-110`:** `PRODUCT_SETTINGS` and `dialect(type, settings)`. Only the `H2` arm passes the settings (`:89`).
- **No other dialect reads settings.** Every other dialect's `databaseSettings()` (DuckDb `:97`, Postgres `:103`, MariaDb `:235`, SQLite `:189`, ClickHouse `:189`, Trino `:138`, BigQuery `:133`, Databricks `:85`, Snowflake `:93`, MongoDb `:2593`) is its own constant, and their constructors take no settings (`Databases.java:88-104`). (`protocol/sql/iq/*`'s `settings()` is an unrelated SQL-input dialect.)
- **Is there a place on a connection to state "this H2 runs MODE=LEGACY"?** **No. A field would be new.** It would go on the model `ConnectionDefinition`, or the plan `Connection`, or as a third arm of how `Targets.settings` chooses. Neither Pure's grammar nor legend-engine's protocol has such a field. legend-engine's MODE=LEGACY is its own Java H2 setup (`PureText.java:108-116`, citing H2Manager/H2Defaults). **So the value can never come from the program's text. A door or harness must supply it.**

## 4. The object reference's connection

**Trace:**
- `PlanStyle.objectReferenceConnection` (`PlanStyle.java:27`) is read by `PlanEnv.objectReferenceConnection()` (`PlanEnv.java:193-195`), then `PlanEnv.configure` (`:185-188`) calls `Lowerer.withObjectReferenceConnection` (`Lowerer.java:203-212`, null until handed).
- `Lowerer.java:1912-1919`, when `g.objectRefPrefix() != null`, calls `SnapshotEnvelope.asorWrap(g, connection, ..)` (`SnapshotEnvelope.java:~112-118`), which writes the connection as a string literal segment after `g.objectRefPrefix()`.
- The prefix comes from the resolver: `StoreResolver.java:3358`, then `GraphEmission.asorPrefix` (`:3190-3196`), then `AsorRef.head` (`model/AsorRef.java:43-46`). It is enabled by the typed `alloyConfig(..)` call's `includeObjectReference` argument, decoded at `GraphEmission.java:3060-3081`.

**The value on each door:**
- Product: `""` (`PlanStyle.PRODUCT`, `:62`; `Compiler.java:963`).
- Every compatibility door, legend-pure's included: `ENGINES_TEST_CONNECTION = engineTestConnection("GMT")` (`PureText.java:131, 141-149`). That is a hand-written JSON of an H2 `RelationalDatabaseConnection` (`h2Default`, `h2Local`, timeZone `GMT`).
- **It is a constant per door, not derived from the program's connection.** Its javadoc (`:120-130`) says it is the connection legend-engine's tests' `testRuntime()` declares, "before the harness moves a lane's connection off H2".

**Could it be derived from the program's connection?**
- *From the planning runtime's `ConnectionDefinition`: no.* On the corpus that is `rcorpus::Conn`, the lane's database (DuckDB or H2), which the harness made (`spec/.../MinimalCorpus.java:309-316`). Deriving from it would write DuckDB on the DuckDB lane, which S362 says legend-engine never does.
- *From the frame (`ExecutionContext.timeZone`/`databaseType` of an inline `testRuntime()`): partially. This is inferred.* It works only when the reference is under such a frame. It would also need a writer for legend-engine's connection JSON for every connection kind, and it would change the product's answer for any product query with an H2 frame (S362 says the product names none). So it would need an edition gate anyway.
- *As an edition row: yes, and it is the natural fit.* `compiler/spec/edition/EditionRows.java` already holds a value of the same kind, `traceWords()` (`:46-58`, written by `TraceComments.java` as an ordinary typed string join). An `objectReferenceConnection()` row works the same way: lite's `""`, legend-engine's (and, to keep today's answers, legend-pure's) the JSON. The type-checker would write it into the typed `alloyConfig` call (for example as a lite native with one more String argument, decoded by `GraphEmission`'s ALLOY_CONFIG arm). `PlanEnv.configure`, `Lowerer.withObjectReferenceConnection` and the field all go away. Nothing after the type-checker sees an edition. **It is meaning written into the program, not a connection field.**
- Caveat: legend-pure's door today gets the engine's connection too (one constant, `PureText.java:132-139`). Whether legend-pure's code ever reaches `includeObjectReference` is unmeasured (inferred: rare or never, since it is a legend-engine graphFetch config).

**S362, quoted** (`docs/SEMANTICS_REGISTER.md:247`):
> | S362 | representation (an object reference's bytes) (RULED by the user, 2026-11-17 ~23:05: "Yes to the rule", relayed by the orchestrator) | legend-engine's ASOR object reference carries, as its fifth segment, the protocol JSON of its H2 test connection (`RelationalDatabaseConnection`, `h2Default`, `h2Local`, timeZone GMT, type H2), whatever database the query ran on | the product's reference keeps the layout (`001:010:`, len10 segments) with the connection segment EMPTY (`0000000000::`): it names no connection it was not made from; one layout, one decoder | the user's rule: the product follows its own definition, the same on every database; legend-engine's bytes stay at the edge, byte-exact (the audit's J12) | lite: `lowering/LoweringForms#objectReferenceConnection` (the product's `ProductLoweringForms`: empty; the edge's `edge/EdgeLoweringForms.ENGINE_TEST_CONNECTION`), `model/AsorRef.head`, `lowering/SnapshotEnvelope.asorWrap`; `lowering/AsorRefRoundTripTest` | E-SQL (J12) |

Its "lite:" column is stale: `LoweringForms` and `EdgeLoweringForms` were deleted on 2026-12-03 (`AsorRef.java:32-35`). Note also "whatever database the query ran on": the row itself treats the value as legend-engine's constant meaning, not as a function of the connection.

## 5. The door's input

- **Admission today is TypedQuery to TypedQuery.**
  - `TypedQuery.inEdition` (`TypedQuery.java:60`), called by `edge/PureComparisons.java:29` (`Edition.PURE`) and `edge/EngineComparisons.java:24, 35, 41` (`Edition.ENGINE`).
  - `PureV1Routes.asLegendEngine` (`:382-384`); `HostAnswers.hosted` (`:463-480`, which compiles the client's model with `Compiler.compileModel(model)` and types the query in engine's edition).
  - `HarnessDoor`'s `admitsBody`/`admitsQuery` (`HarnessDoor.java:44-64`: `UpstreamTestBodies::admittedForPure`, `EngineProjectAudience::read`, `PureComparisons::asPures`, `EngineComparisons::asTheDatabases`).
- **A door that rewrites the runtime of the program it admits:** `HarnessDoor.underTheRuntime` (`HarnessDoor.java:215-243`, the ENGINE door's `Send`). It wraps the last statement in a `TypedFrom` whose `ExecutionContext` names the runtime *by reference*. It touches no connection: the connection stays whatever the model's runtime element binds.
- **Where the connection itself is made, which is the real candidate site:**
  - **Corpus:** `MinimalCorpus.java:309-316`, `PureModelContext.withExecutionOverlay(new RuntimeDefinition(RUNTIME, ..), new ConnectionDefinition(CONNECTION, null, BACKEND.type(), InMemory, NoAuth))`. This is test code in `spec/`. The harness door is chosen once per JVM (`HarnessDoor.PROPERTY`, inferred). Note the corpus runs LITE and ENGINE/PURE doors over the same harness, choosing `bodyStyle` or `harnessStyle` per door (`Harness.java:30-41`). With settings on the connection, the overlay must be made per door. The harness's door table is the seam for that.
  - **PCT:** `core/src/test/.../testbackend/StorelessRuntime.java:22-92`, which declares `storeless::Connection` in *Pure text*. The Pure grammar has no syntax for H2 settings, so PCT would need a programmatic overlay (as the corpus has) or a new grammar extension.
  - **Service tests:** `compatibility/test-runner/.../compat/ServiceTestRunner.java:489-496` builds a `ConnectionDefinition` and `withExecutionOverlay`. This is compatibility main code, a natural site.
  - **pure/v1 (product edge, `core/edge`):** the connection is the *client's*, from the request's model (`HostAnswers.java:476`; PureV1Routes' `model.with(models, ctx -> ..)` `:271`). Putting LEGACY there would need a **model-rewriting door input** that does not exist today: admission is query-only. *Open question (not measured):* does pure/v1 need MODE=LEGACY at all? It applies only where the client's H2 is in memory (`Targets.madeInProcess`).
- Test sessions opened outside a plan also read the style's settings: `core/src/test/.../testbackend/TestBackend.java:44, 127`, `H2Backend.java:40-68`, `TestBackends.java:31-36` (`h2UrlSettings(style)`). Exec then checks them against the plan (`JdbcStatements.verifySettings`, per AGENTS.md 3(c)). These would need to read the same connection data.

## 6. The guards that name it

Live rows only; comment-only mentions are excluded. Test call sites that just pass `PRODUCT`/`EDGE_CONNECTION` are listed at the end.

| File | Kind of row | Count |
|---|---|---|
| `core/src/test/.../EditionReadsLedgerTest.java` | carrier list entry `"com.legend.database.PlanStyle"` (`:52`); dependency pins `X -> database.PlanStyle.{PRODUCT,dialect,objectReferenceConnection,PRODUCTS,<init>}` (`:149-152, 169, 171, 173, 209, 212, 219, 221, 230, 231, 236, 238, 239`) | 1 + 16 |
| `compatibility/test-runner/.../SystemEditionReadsLedgerTest.java` | pins `:30, 31, 42, 45, 61, 164` | 6 |
| `compatibility/test-runner/.../PlanStyleSurfaceTest.java` | the whole file: pinned methods (`STYLE_METHODS` `:59-76`), whole surface (`STYLE_SURFACE` `:186-210`), Writers criterion (a), withWriters callers, planted kind | whole class (~5 tests) |
| `compatibility/test-runner/.../HookRulingTest.java` | hook-entry allowlist rows naming a PlanStyle signature (`:208, 210, 216`); hooks list `PlanStyle.Writers` (`:230`); the "entry takes a PlanStyle" rule (`:272-308`); `PRODUCT.objectReferenceConnection().isEmpty()` (`:497`); product-style implementer check (`:554-567`) | 3 rows + 4 checks |
| `compatibility/test-runner/.../PlannerSurfaceTest.java` | surface rows with `PlanStyle` signatures (`:1118-1120, 1146, 1148, 1187`); road rows (`:1265-1270`); call-table rows (`:2435-2444`) | 6 + 5 + 5 |
| `core/src/test/.../ArchitectureTest.java` | `PLANNER_ENTRIES_ONLY` rows with `PlanStyle` in signatures (`:948, 988`); rule "a door taking a PlanStyle" (`:1821-1861`) | 2 + 1 rule |
| `compatibility/test-runner/.../SystemArchitectureTest.java` | entry rows (`:337, 340`); the style-implementer and `PlanStyleFacetsTest.STYLES` rule (`:2549-2595`); `:2810`; the edge's static-PlanStyle-field rule (`:2830-2843`) | 2 + 3 rules |
| `core/src/test/.../OneEditionFinishLineTest.java` | census row C01 `live(.., "com.legend.database.PlanStyle", Fate.DELETED)` (`:96`, already targeting deletion); `notInAPlan` (`:290`); `CORE_HOOKS` Writers (`:309`); `hookTypes` (`:506`); planted bite (`:538`, `executionplan/PlantedStyleInAPlan`) | 5 |
| `compatibility/test-runner/.../SystemOneEditionFinishLineTest.java` | `JudgePlans#shapeOf(PlanStyle)` row (`:78`); Writers hook pin (`:208`) | 2 |
| `compatibility/test-runner/.../OneSeamLedgerTest.java` | `PlanStyle$Writers` pin (`:190`) | 1 |
| `compatibility/test-runner/.../HookLambdasTest.java` | pin (`:53`), hook list (`:212`), planted lambdas (`:484-493`) | 3 |
| `compatibility/test-runner/.../EdgeOnlyMembersTest.java` | `withStyle` rows (`:443, 445`) | 2 |
| `compatibility/test-runner/.../ProductFormsUseTheirArgumentsTest.java` | hooks set `PlanStyle.Writers` (`:450`) | 1 |
| `compatibility/test-runner/.../PlanStyleFacetsTest.java` | `STYLES` list (`:24-34`) | 1 list |
| `core/src/test/.../CodeShapeGuardrailTest.java` | allowlisted mutable field `"Lowerer.objectReferenceConnection"` (`:334-337`) | 1 |
| `compatibility/test-runner/.../CoreContractLedgerTest.java` | count pins (count 9) that move when the `PlanStyle` members called from outside go; the members are named in comments `:87-137, 177` | numeric pins |
| `compatibility/test-runner/.../GuardNamesExistTest.java` | rows naming `PlanStyle#graphKeyDate`/`traceCell` and `LoweringForms#objectReferenceConnection` (`:137, 148, 156`), already deleted names | 3 |
| `test-runner/src/test/.../HostOnlyCompatibilityTest.java` | planted style (`:56-103`) | 1 test |
| `compatibility/test-runner/.../doorparity/DoorParity.java` | a measure that splits a style into its two parts (`:198, 271-344`) | 1 helper |
| Planted classes | `core/src/test/.../executionplan/PlantedStyleInAPlan`, `planner/PlantedDialect`, `planner/PlantedMethodReference`, `server/PlantedPrepare`, `server/PlantedTestProgram`, `PlantedUpstreamWriters`; `test-runner/src/test/java/planner/PlantedHostDoors`; `compatibility/.../testexec/PlantedConnectionDataMaker` | 8 files |

Callers in test code that pass a style (each changes mechanically): `TestBackend`, `H2Backend`, `InProcessBackend`, `TestBackends`, `testing/Lean`, `planner/Lowered`, `integration/DeliveryFixtures`, `FloatLiteralKindTest`, `EdgeH2SessionTest`, `EngineTablePlacementTest`, `testdatagen/PlannerViews` (core); `testing/Program` (test-runner); about 20 edge, integration and testplan tests in `compatibility/test-runner/src/test`; and `pct/.../PctPlanRoute`, `PctBackend`, `EdgeNetPlantedTest`, `PctPlanRouteAudienceTest`, plus `spec/.../MinimalCorpus.java:530` and `DoorParityCorpusTest`. Full counts: `grep -rc PlanStyle` lists 62 test files.

## 7. Honest read

**Feasible: yes, and smaller than it looks**, because the two values are of different kinds and neither needs to be threaded.
- **Settings:** they are target data the dialect never reads while writing. Settings-free dialects need no style. The only settings-bearing step is `Targets.settings(database, dialect)` (U1, U2), where the plan's `Database.Declared(connection)` is already in hand.
- **Object reference:** it is legend-engine's meaning, constant per edition. It belongs as an edition row the type-checker writes into the `alloyConfig` call, like `traceWords`. Then `PlanEnv.configure`, `Lowerer.withObjectReferenceConnection`, `Compiler.java:963` and U8 all go.

**The hardest part is the supplier of the H2 settings, not the planner.**
- The Pure grammar and legend-engine's protocol have no place for MODE=LEGACY, so it never comes from the program.
- The harness can state it on the connection it already builds (corpus overlay, ServiceTestRunner). PCT's connection is Pure text and needs an overlay.
- pure/v1's connection is the client's. Putting LEGACY there needs a new kind of door input that rewrites the model, or the user's ruling that pure/v1 runs H2 on the product's settings (an answer that may move, unmeasured).

**The smallest design:**
- (a) Delete the five unused parameters.
- (b) U3 to U7 and U9 call `Databases.dialect(type)`.
- (c) Give the model `ConnectionDefinition` one data field of H2 session settings, carried by `ConnectionPlans.of` into the plan `Connection`. `Targets.settings` reads it for an in-process Declared database; Platform and System keep the product's.
- (d) The edition row for the reference's connection.
- (e) `ExecuteOptions`/`PlanningOptions` lose `style`.

**The hidden flag to avoid:**
- Any branch on that field: `settings.isEmpty() ? PRODUCT_SETTINGS : settings`, `contains(MODE=LEGACY)`, or a boolean like "legendEngineConnection". The field must be carried verbatim into the plan.
- The "none stated" case must mean H2's own defaults, written once where a connection is built, never a fallback in the planner.
- Likewise, a connection field `objectReferenceText` that only compatibility fills would be a door's choice smuggled onto the product's connection. That is why the reference belongs in the edition rows.
