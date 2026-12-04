# Build 5: the guard (the one-edition program, 2026-12-04)

*The scoreboard spike's measure (`claude/spike-scoreboard-f4703r`, `OneSeamScoreboardTest`, which pinned nothing) made
the guard: every number read from the compiled classes, every pin exact. Branch `claude/build-guard-f4703r`, from the
working branch `claude/c07-wip-z7trsb`. Main code untouched: the build adds a guard, its bytecode reader and its plants.*

**The user's words this build serves (2026-12-04):** "make sure everything sticks to our tenets of not checking or
building new hidden flags or enums or 'ifs' or workarounds or hooks that change behavior or hidden checks for what
edition is being run - does it make sense? Do we have some guards that enforce this somehow". The honest answer before
this build was "mostly, with four blind spots found only by audits" (the build plan, section 1a). This build closes
three of the four mechanically (function doors, flags carried as data, edge-only types checked outside the edge) and
says plainly what still sees the fourth (a catch that continues on another path) and what no guard sees.

## The headline (the report line)

On the working branch with builds 4 and 1 merged (`105b8e4`), the guard's first pinned reading (the same with the
working branch merged again at `d5c35e1`):

```
calls from outside a hook's place 197 -> 0 (17 of them through an instance wrapper); flags 24 -> 0; hook types 30, each listed (9 with a place, 21 UNPLACED)
ways into each point: AFTER_INLINING 5 -> 1; DOOR_INPUT 0 -> 1; HARNESS 0 -> 1;  (layers, reported: PRESENTER 24; TYPE_CHECKER 17;)
function doors 13 (17 rows with their edge classes); flag doors (kind FLAG) 5 -> 0 (64 rows of 45 code units, every kind); edge-only types checked outside the edge 15 -> 0 (4 more held by EdgeOnlyDataTest, 6 at their hook's place)
```

The first shrinks, with the same measure (the guard copied into a scratch worktree at each commit, nothing committed
there):

| Tree | Calls from outside a hook's place (instance wrappers among them) | Flags | Hook types | Ways into the step after inlining | Function doors (rows) | Flag doors (rows) | Edge-only checks |
|---|---|---|---|---|---|---|---|
| `8e9252d`, the base (before builds 4 and 1) | 271 (25) | 27 | 35 | 5 | 13 (17) | 52 (71) | (measured with the earlier M7 rule) |
| `d44b2af`, build 4 merged | 247 (18) | 26 | 34 | 5 | 13 (17) | 52 (71) | (measured with the earlier M7 rule) |
| `105b8e4`, builds 4 and 1 merged (the pins) | 197 (17) | 24 | 30 | 5 | 13 (17) | 45 (64) | 15 |
| `d0dd56e`, build 3's head (its branch, in its audit fixes; not merged) | 193 (17) | 24 | 27 | 0 | 8 (10) | 38 (47) | 15 |

So build 4 took 24 calls from outside (271 -> 247) and build 1 took 50 (247 -> 197). Build 1's own session measured with
the prototype (static wrappers only, method references to a wrapper not followed): 244 -> 178 with builds 4 and 1; this
guard also follows an instance wrapper and a method reference to a wrapper, which is the difference (271 against 244 on
the base: 25 through instance wrappers, 2 through references).

## What each measure counts, and what it cannot see

Every measure reads the jars of the guard target's product, authored doors and edge
(`ArchitectureTest.coreAndTheHostsDoors`, the import the first guard reads). "The edge" is the packages
`com.legend.edge` and `com.legend.compat` (`OneSeamLedgerTest.EDGE_PACKAGES`); "ours" is `com.legend` and the authored
doors' `planner` package.

**M1. The hook types.** A hook type is a type of ours outside the edge that an edge class implements or extends (an
interface or an abstract class), that a lambda or method reference written in the edge stands for, or -- new against the
first guard -- a CONCRETE class outside the edge that an edge class extends (the harness's subclasses of the product's
DuckDB and Postgres SQL writers, which the first guard did not see). Each is pinned with its place, a row of `PLACES`
(below), or UNPLACED. A new hook type fails; a place that names a type that is no hook any more fails (a stale row).
*Cannot see:* a hook held as a JDK function value (that is M5); a hook the edge reaches by reflection.

**M2. The calls into a hook from outside its place (the headline number, target 0).** Every call and method reference
written outside the edge to a method of a hook type, from a class that is not the hook's place (and is not one of the
type's own implementers calling itself). Through a wrapper too: a method outside the edge and outside the place that
calls the hook -- a static one, as the first guard counts it, and an INSTANCE one (new, on the orchestrator's finding
from build 4's audit: `PlanStyle#dialect` calls the hook part `PlanStyle$Writers` once and is called from eight classes,
which a static-only rule cannot see) -- and each call of that wrapper from another class is a call from outside too.
Pinned per hook type, with the total. *Cannot see:* a wrapper of a wrapper (one level only); a call to a wrapper through
a subtype's name (the receiver typed as a subclass of the wrapper's class); a call made by reflection.

**M3. The ways into each POINT place.** A place is one class. A POINT is a place in a flow that should have ONE way in:
the door before the planner, the harness's run entry (and, until build 3 deletes it, the planner's step after
inlining). Its ways in are the calls from another class outside the edge to a method of the place's class that reaches
its hook (to a fixed point inside the place). Pinned per point, target 1. A LAYER is a place the product passes through
on many of its own roads, which are no decisions by who is asking -- the type-checker reading the edition rows, the
result library writing to the door's writer, an error worded from its record -- and its ways in are REPORTED, never
pinned. The two kinds are explicit in the code (`OneSeamScoreboardTest.Kind`, each `Place` carrying its kind).
*Cannot see:* a way in through an instance method of another class that is itself only a relay (one level).

**M4. The flags.** A hook type's "what am I" method: no parameter, answering a boolean or an enumeration (the first
guard's rule, over M1's hook types, so the concrete SQL writers' own capability questions count too). A named list,
target none.

**M5. The function doors (blind spot 1).** Every method, constructor (a record's among them: its components) or field of
ours outside the edge, typed as a `java.util.function` type, `Runnable` or `Callable`, that an edge class fills: a call
or a method reference whose target takes such a parameter, or a field write of such a field. Pinned as rows
"(what it fills) <- (the edge's top-level class)"; a new row fails. *Cannot see:* a JDK functional interface outside
those (a `Comparator`); a function handed over inside a collection or an `Object`.

**M6. The flag doors (blind spot 2).** Every method or constructor of ours outside the edge with a parameter (a record's
component among them) typed `boolean`, `Boolean` or an enumeration declared outside the edge, that an edge class calls.
Rows "(signature) <- (the edge's top-level class)". Every row is pinned, and every row carries a KIND and a one-line
reason (the orchestrator's ruling, 2026-12-04): `DATA`, `EDGE_ALONE`, `EDITION` or `FLAG`, defined in the section on
the flag doors below. The headline counts the rows of kind FLAG, to zero. THIS IS THE ONE PLACE THE GUARD HOLDS A LIST A PERSON KEEPS:
the detection is mechanical (a new row of any kind fails), the kind is a judgement a reviewer checks, because no reading
of the classes can tell a literal the program wrote from a constant a door chose. A new row is added with a dated note; a
FLAG row, or a row re-kinded from FLAG, only on the user's word. The table of all 64 rows with their kinds is below.
*Cannot see:* a flag that is no parameter's type -- a
nullable field the edge leaves null where the product tests for null, a String label compared with a literal, an
`int` code; a field the edge writes directly (only parameters are read).

**M7. The edge-only types checked outside the edge (blind spot 3).** Every `instanceof`, cast and pattern-switch label
written outside the edge, of a type of ours that only the edge implements or makes, or of an edge type itself. A type is
edge-only when each of its concrete types is the edge's or is made by the edge alone (its makes classed as
`EdgeOnlyDataTest` classes them: a record's own code and the plans' codecs copy, never make) and no lambda outside the
edge stands for it; a type made by nobody (reflection, a codec, dead code) is no edge-only type. The checks are read
from the bytecode by `TypeCheckSites`, a JDK-only class-file reader (a type switch's labels are no instruction: they are
the class constants a `SwitchBootstraps.typeSwitch` call site takes as its bootstrap arguments). Rows
"(type) <- (the checking top-level class) (kind)", target none. Not counted, and listed beside: a check of a type that
`EdgeOnlyDataTest` already holds (a row "variant X: by the edge" there: today `sql.SqlDdl$DropSchema`, 8 checks in the
dialects' render switches, its READ_API row), and a check written at its hook type's own place (the place reading its
own hook, as M2 does not count a call at a place: `EditionRules` casting `EditionRows` and its `WhenTyped` rows,
`LegendHttpServer` casting its `MountProvider`). *What EdgeOnlyDataTest covers of this:* it checks that every record
component, enumeration constant and sealed variant of four packages (`sql`, `executionplan`, `testexecutionplan`,
`compiler.spec.typed`) has a real product use, so a variant the edge alone MAKES there is already one of its rows; it
reads no `instanceof`, cast or switch, no type outside those packages, and no interface only the edge implements. *Cannot
see:* a cast javac writes for an erased generic is a cast here, as a written one is (so a cast row can be no decision at
all; the rows say their kind); a test by class name or `getClass()` comparison.

**M8. A catch that continues on another path (blind spot 4): no new measure.** What holds it today:
- `ErrorShapeGuardrailTest.broadCatchCountsPinnedPerFile` (the core's guard, `//core:guardrails`) and its subclass
  `SystemErrorShapeGuardrailTest` (`//compatibility/test-runner:guardrails`): a SOURCE scan that counts, per file, the
  `catch (...)` clauses naming `RuntimeException`, `Exception` or `Throwable` anywhere in the parameter (a multi-catch
  included), against a per-file ceiling (`BROAD_CATCH_COUNTS`). The core's run reads the core's main sources
  (`core/src/main/java`, the edge's product half `com.legend.edge` among them, and `core/src/main/duckdb`); the system run
  reads those and where their files moved -- the test runner's main sources (`test-runner/src/main/java`) and
  compatibility's (`compatibility/test-runner/src/main/java`, `compatibility/test-harness/src/main/java`) -- with the
  test runner's and compatibility's rows. So all three modules have a census of broad catches. A count above its ceiling
  fails; a count below it passes (a ceiling, not an exact pin).
- `ErrorShapeGuardrailTest.catchThatReturnsValueOnlyShrinks`: a catch of any type whose body returns a value other than
  `null`, `Optional.empty()`, `true` or `false`, counted over the same sources, one global ceiling (32).
- `ArchitectureTest.theTestRoadsPlanRowsCatchNamedConditionsAlone` (bytecode): the planner's `PlanAllocations` and
  `FramePlanner` catch only three named conditions; bitten by `planner.PlantedBroadCatch`.
- *What none of them sees:* a catch of a NARROW type (`IllegalStateException`, `LegendCompileException`, a refusal's own
  type) that continues on another path, anywhere but those two planner classes; a catch that continues without
  returning a value (it sets a variable, falls through, tries another branch); the wasm and native edges' own source
  trees (`wasm/src/edge`, `native/src/edge`). Nothing is built here: each module has a census, so the build plan's
  hidden-switch checklist (its line 7) stays the reviewer's for a narrow catch. A proposal, not built: a bytecode rule
  over the try-catch blocks of the core's and the test runner's classes, pinning every handler that does not end in a
  throw, per method, exact.

**What no guard sees, said plainly.** A value-level flag (a nullable field a door writes, a label compared with a
literal, an `int` code); a decision by a NAME (a function's, a test's, a dialect's) compared with a literal, which the
checklist's line 6 holds; a wrapper of a wrapper; reflection; a narrow catch that continues. Each is the hidden-switch
checklist's, in every build's audit.

## The flag doors (M6), each row with its kind

The orchestrator's four kinds (2026-12-04), each checkable in one line:
- `DATA`: a value that is carried, written, bound or counted; no product or test-runner code chooses a behaviour by WHO
  handed it.
- `EDGE_ALONE`: a code unit no class outside the edge calls (checked by the guard).
- `EDITION`: the code's edition, or an edition row's data, read by the type-checker's one reader -- the ruled permanent
  exception (`AGENTS.md`, tenet 6, 2026-11-25), not a flag (checked: a parameter typed `Edition`, or an owner that is
  `EditionRows` or nested in it).
- `FLAG`: a value the door, the harness or the edge CHOOSES and product or test-runner code branches on. The reviewer's
  test: if a value is passed ONLY by the edge or compatibility and the product's own callers never pass it, it is a
  flag; if the product's own callers pass every value the edge passes, it is the product's own option (`DATA`). Each FLAG
  row says its status: "to go: how" or "for the user: what is asked".

Counts: DATA 48, EDITION 7, FLAG 5, EDGE_ALONE 4 (64 rows, 45 code units). The headline: "flag doors (kind FLAG) 5 ->
0". The `PureComposer.Style` check the orchestrator asked for: lite's own query print (`LiteV1Planning.queryPrint`) passes
both styles to `PureComposer.lambda(Json$Obj, Style)`, so that row is DATA; the product's model print passes `STANDARD`
alone and `PRETTY` reaches `ModelComposer.model(PureModelContextData, Style)` from legend-engine's grammar route alone, so
that row is FLAG. The door's `nonExecutable` post-processor (`compat.SqlTextAtTheDoor`), first proposed FLAG, is DATA by
the reviewer's test, measured by build 1's session: the product sets it too, from a program's own connection
(`ContextReading.postProcessors`), and the door writes it for the one function legend-engine defines by it
(`toNonExecutableSQLString`).

| # | Row: (signature) <- (the edge's class) | Kind | Reason (a FLAG row's with its status) |
|---|---|---|---|
| 1 | `Compiler.compileFailures(java.lang.String, parser.GrammarLevel, compiler.spec.edition.Edition) <- edge.ModelInput` | FLAG | the door's choice of grammar, read by the parser; the one-edition program's F02, 2026-12-03 (its edition, beside it, is the code's: tenet 6). Status: for the user: whether the grammar a text is written in is the code's own, as its edition is |
| 2 | `Compiler.compileModel(java.lang.String, parser.GrammarLevel) <- edge.ModelInput` | FLAG | the door's choice of grammar, read by the parser; the one-edition program's F02, 2026-12-03. Status: for the user: whether the grammar a text is written in is the code's own, as its edition is |
| 3 | `protocol.ModelComposer.model(protocol.Protocol$PureModelContextData, protocol.PureComposer$Style) <- edge.PureV1Routes` | FLAG | PRETTY is passed by legend-engine's grammar route alone (upstream's default when the request names none); the product's own model print passes STANDARD. Status: to go: the product's model print takes the style as lite's query print does (then DATA) |
| 4 | `test.Audience.options(boolean) <- compat.ServiceTestRunner` | FLAG | the harness's session policy (FRESH_PER_TEST, or the test's effects) handed to the audience's own options; the product's audience ignores it. Status: to go: the harness's audience makes its session choice itself |
| 5 | `testdatagen.TestDataPlanner.seed(compiler.element.ModelContext, protocol.spec.LambdaFunction, java.lang.String, boolean, testdatagen.TestDataPlanner$Queries) <- edge.TestDataRoutes` | FLAG | viewRoot=true is passed by legend-engine's test-data route alone (the test runner passes false); the planner words its refusal by it. Status: to go: the route words its own refusal (the presenter), the planner refusing one way |
| 6 | `Compiler.compileFailures(protocol.Protocol$PureModelContextData, compiler.spec.edition.Edition) <- edge.ModelInput` | EDITION | the door sets the edition its code is typed in, read by the type-checker's one reader |
| 7 | `TypedQuery.inEdition(compiler.spec.edition.Edition) <- edge.EngineComparisons` | EDITION | the door's admit setting its code's edition, read by the type-checker's one reader (called by the edge alone) |
| 8 | `TypedQuery.inEdition(compiler.spec.edition.Edition) <- edge.PureComparisons` | EDITION | the door's admit setting its code's edition, read by the type-checker's one reader (called by the edge alone) |
| 9 | `record compiler.spec.edition.EditionRows$WhenTyped.<init>(compiler.spec.edition.EditionRows$Fact, model.FunctionId) <- edge.EngineEditionRows` | EDITION | an edition row's own data, read by the type-checker's one reader |
| 10 | `record compiler.spec.edition.EditionRows$WhenTyped.<init>(compiler.spec.edition.EditionRows$Fact, model.FunctionId) <- edge.PureEditionRows` | EDITION | an edition row's own data, read by the type-checker's one reader |
| 11 | `record compiler.spec.edition.EditionRows$WhenTyped.<init>(compiler.spec.edition.EditionRows$Fact, model.FunctionId) <- edge.UpstreamTies` | EDITION | an edition row's own data, read by the type-checker's one reader |
| 12 | `record compiler.spec.edition.EditionRows$WhenTyped.<init>(compiler.spec.edition.EditionRows$Fact, model.FunctionId, java.lang.String) <- edge.EmptyCellTexts` | EDITION | an edition row's own data, read by the type-checker's one reader |
| 13 | `protocol.PureComposer.lambda(java.lang.String, protocol.PureComposer$Style) <- edge.PureV1Routes` | EDGE_ALONE | called by legend-engine's grammar route alone |
| 14 | `record sql.SqlDdl$DropSchema.<init>(java.lang.String, boolean) <- edge.EnginePlans` | EDGE_ALONE | made by the edge alone (EdgeOnlyDataTest's READ_API row) |
| 15 | `record sql.SqlDdl$DropSchema.<init>(java.lang.String, boolean) <- edge.EngineSeedText` | EDGE_ALONE | made by the edge alone (EdgeOnlyDataTest's READ_API row) |
| 16 | `record testexecutionplan.PrintedAnswer$BooleanValue.<init>(java.lang.Boolean) <- compat.PrintedSides` | EDGE_ALONE | made by the edge alone (the ruled hook EdgeHearing#printed's answer, build C) |
| 17 | `database.Databases.dialect(model.ConnectionDefinition$DatabaseType, java.util.List) <- compat.HarnessText` | DATA | the connection's database type: connection data, which the goal's table rules data, not a hook |
| 18 | `database.PlanStyle.dialect(model.ConnectionDefinition$DatabaseType) <- edge.PureText` | DATA | the connection's database type: connection data, which the goal's table rules data, not a hook |
| 19 | `error.ModelException.<init>(error.LegendCompileException$Phase, java.lang.String) <- compat.UpstreamTestBodies` | DATA | the phase of an error being written |
| 20 | `executionplan.DataStores.read(executionplan.DataRef$Namespace, java.lang.String) <- compat.CompatEdge` | DATA | the namespace of the plan's own data reference, read as the plan's load read it |
| 21 | `json.Json$Obj.getBoolOr(java.lang.String, boolean) <- edge.TestDataRoutes` | DATA | a field of the request, read with the JSON library's default |
| 22 | `json.Json$Writer.writeBool(boolean) <- edge.Presenter` | DATA | a Boolean value the presenter writes |
| 23 | `json.Json.bool(boolean) <- edge.Presenter` | DATA | a Boolean value the presenter writes |
| 24 | `protocol.PureComposer.lambda(json.Json$Obj, protocol.PureComposer$Style) <- edge.PureV1Routes` | DATA | the product composer's own layout option, the request's field: lite's own query print (LiteV1Planning.queryPrint) passes both styles |
| 25 | `sql.SqlExpr$Call.of(sql.SqlFn, [Lsql.SqlExpr;) <- edge.TestDataFetches` | DATA | an operator of the statement the edge writes |
| 26 | `sql.SqlExpr$Call.of(sql.SqlFn, [Lsql.SqlExpr;) <- edge.TestDataRoutes` | DATA | an operator of the statement the edge writes |
| 27 | `sql.SqlExpr$Column.physical(java.lang.String, java.lang.String, boolean) <- edge.TestDataFetches` | DATA | whether the column was declared quoted (the allocation's quoted alias) |
| 28 | `testdatagen.TestDataGenerator.onDate(java.lang.String, model.DatabaseDefinition$TableDefinition, java.lang.String, sql.SqlFn, java.lang.String) <- edge.TestDataFetches` | DATA | a comparison operator of the milestoning filter the edge writes |
| 29 | `testdatagen.TestDataPlanner.plan(compiler.element.ModelContext, protocol.spec.LambdaFunction, java.lang.String, java.util.List, testdatagen.TestDataGenerator$MilestoningDates, boolean, testdatagen.TestDataPlanner$Views, testdatagen.TestDataPlanner$Seed, testdatagen.LitePrinting) <- edge.TestDataRoutes` | DATA | the request's own hashStrings |
| 30 | `testexecutionplan.TestCensus.inc(testexecutionplan.TestCensus$Key) <- compat.CompiledPureHostForms` | DATA | a counter's key: the census counts it, nothing branches on it |
| 31 | `values.PureDateLiteral$Precision.atLeast(values.PureDateLiteral$Precision) <- edge.Presenter` | DATA | the precision of the date value being written |
| 32 | `values.PureDateLiteral$Precision.atLeast(values.PureDateLiteral$Precision) <- edge.PureValueText` | DATA | the precision of the date value being written |
| 33 | `record compiler.spec.typed.ExecutionContext$PostProcessors.<init>(java.util.Map, boolean, boolean) <- compat.SqlTextAtTheDoor` | DATA | a program-level post-processor the product reads from a program's own connection (ContextReading.postProcessors); the door writes it for the one function legend-engine defines by it, toNonExecutableSQLString (toSQLString.pure:83-86) |
| 34 | `record compiler.spec.typed.ExecutionContext.<init>(java.util.Optional, java.util.Optional, java.util.List, java.util.Map, java.util.List, java.util.List, compiler.spec.typed.ExecutionContext$PlanConnection, boolean, java.lang.String, java.lang.String, compiler.spec.typed.TypedNewInstance, java.lang.String, boolean, java.util.List, compiler.spec.typed.ExecutionContext$PostProcessors, java.util.Set) <- compat.SqlTextAtTheDoor` | DATA | a copy of the program's own context, its booleans as written; the door's choice is the PostProcessors row |
| 35 | `record compiler.spec.typed.TypedCBoolean.<init>(boolean, compiler.element.type.ExprType) <- compat.LineageTreeLines` | DATA | the lineage function's own default for an argument the program leaves out |
| 36 | `record compiler.spec.typed.TypedCBoolean.<init>(boolean, compiler.element.type.ExprType) <- compat.SqlTextReferee` | DATA | a sample value the referee's replay binds to a Boolean parameter |
| 37 | `record compiler.spec.typed.TypedCBoolean.<init>(boolean, compiler.element.type.ExprType) <- compat.UpstreamPrints` | DATA | a value the run answered, read back as a literal |
| 38 | `record compiler.spec.typed.TypedCBoolean.<init>(boolean, compiler.element.type.ExprType) <- edge.PureCrossTypes` | DATA | legend-pure's answer to a cross-type comparison the program wrote: false, as its edition defines it (the door's ruled rewrite) |
| 39 | `record compiler.spec.typed.TypedCrossTypeComparison.<init>(compiler.spec.typed.TypedSpec, compiler.spec.typed.TypedCrossTypeComparison$Kind, java.lang.String, compiler.element.type.Type, compiler.element.type.Type, protocol.SourceInfo) <- edge.PureCrossTypes` | DATA | the comparison's kind, computed by the product (EqualityClasses.heldCrossing) from the call the program wrote |
| 40 | `record executionplan.ExecutionPlan$Column.<init>(java.lang.String, java.lang.String, executionplan.ExecutionPlan$Multiplicity, java.lang.String, sql.SqlDdl$ColumnType, executionplan.ExecutionPlan$Precision) <- edge.PureV1Writer` | DATA | a result column's multiplicity and precision |
| 41 | `record model.ConnectionDefinition.<init>(java.lang.String, java.lang.String, model.ConnectionDefinition$DatabaseType, model.ConnectionSpecification, model.AuthenticationSpec) <- compat.ServiceTestRunner` | DATA | the test runtime's connection: connection data, which the goal's table rules data, not a hook |
| 42 | `record model.RelationalOperation$BooleanOp.<init>(model.RelationalOperation, model.LogicalOp, model.RelationalOperation) <- edge.TestDataFetches` | DATA | the mapping's own operator, copied |
| 43 | `record model.RelationalOperation$Comparison.<init>(model.RelationalOperation, model.ComparisonOp, model.RelationalOperation) <- edge.TestDataFetches` | DATA | the mapping's own operator, copied |
| 44 | `record protocol.spec.AppliedFunction.<init>(java.lang.String, java.util.List, java.util.List, protocol.SourceInfo, boolean, boolean, boolean) <- compat.UpstreamPrints` | DATA | how a call of the program the door's rewrite writes is spelled (property call, grouped, infix): plainly |
| 45 | `record protocol.spec.KeyExpression.<init>(protocol.spec.ValueSpecification, boolean, boolean) <- compat.UpstreamPrints` | DATA | how a key of the program the door's rewrite writes is spelled (isAdd, isLocal): plainly |
| 46 | `record sql.SqlDdl$CreateSchema.<init>(java.lang.String, boolean) <- edge.EnginePlans` | DATA | the statement's own IF NOT EXISTS |
| 47 | `record sql.SqlDdl$CreateSchema.<init>(java.lang.String, boolean) <- edge.EngineSeedText` | DATA | the statement's own IF NOT EXISTS |
| 48 | `record sql.SqlExpr$BoolLit.<init>(boolean) <- edge.EngineSeedText` | DATA | a Boolean literal of the statement the edge writes |
| 49 | `record sql.SqlExpr$BoolLit.<init>(boolean) <- edge.TestDataFetches` | DATA | a Boolean literal of the statement the edge writes |
| 50 | `record sql.SqlExpr$Call.<init>(sql.SqlFn, java.util.List) <- edge.InProtocol` | DATA | an operator of the statement the edge writes |
| 51 | `record sql.SqlExpr$Call.<init>(sql.SqlFn, java.util.List) <- edge.PlanEnumForm` | DATA | an operator of the statement the edge writes |
| 52 | `record sql.SqlExpr$Case.<init>(java.util.List, sql.SqlExpr, sql.SqlExpr$Reason) <- edge.PlanEnumForm` | DATA | why the CASE stands in the statement: copied, or its declared type |
| 53 | `record sql.SqlExpr$Case.<init>(java.util.List, sql.SqlExpr, sql.SqlExpr$Reason) <- edge.TestDataRoutes` | DATA | why the CASE stands in the statement: copied, or its declared type |
| 54 | `record sql.SqlExpr$Cast.<init>(sql.SqlExpr, sql.SqlType, sql.SqlExpr$Reason) <- edge.PlanEnumForm` | DATA | why the cast stands in the statement: copied, or its declared type |
| 55 | `record sql.SqlExpr$Cast.<init>(sql.SqlExpr, sql.SqlType, sql.SqlExpr$Reason) <- edge.TestDataRoutes` | DATA | why the cast stands in the statement: copied, or its declared type |
| 56 | `record sql.SqlExpr$JsonArrayAgg$Key.<init>(sql.SqlExpr, boolean) <- edge.TestDataRoutes` | DATA | the aggregate's own sort direction |
| 57 | `record sql.SqlExpr$PlanParam.<init>(java.lang.String, sql.SqlExpr$PlanParam$ValueType, boolean, sql.TypeFact, sql.DeclaredKind) <- edge.EngineParams` | DATA | the parameter's declared value class and optionality, the program's |
| 58 | `record sql.SqlSelect.<init>(java.util.List, boolean, sql.SqlSource, sql.SqlExpr, java.util.List, sql.SqlExpr, sql.SqlExpr, java.util.List, java.lang.Long, java.lang.Long, java.util.List) <- edge.EngineAllocations` | DATA | the statement's own DISTINCT |
| 59 | `record sql.SqlSelect.<init>(java.util.List, boolean, sql.SqlSource, sql.SqlExpr, java.util.List, sql.SqlExpr, sql.SqlExpr, java.util.List, java.lang.Long, java.lang.Long, java.util.List) <- edge.PlanEnumForm` | DATA | the statement's own DISTINCT |
| 60 | `record sql.SqlSelect.<init>(java.util.List, boolean, sql.SqlSource, sql.SqlExpr, java.util.List, sql.SqlExpr, sql.SqlExpr, java.util.List, java.lang.Long, java.lang.Long, java.util.List) <- edge.PlanText` | DATA | the statement's own DISTINCT |
| 61 | `record sql.SqlSelect.<init>(java.util.List, boolean, sql.SqlSource, sql.SqlExpr, java.util.List, sql.SqlExpr, sql.SqlExpr, java.util.List, java.lang.Long, java.lang.Long, java.util.List) <- edge.TestDataFetches` | DATA | the statement's own DISTINCT |
| 62 | `record sql.SqlSelect.<init>(java.util.List, boolean, sql.SqlSource, sql.SqlExpr, java.util.List, sql.SqlExpr, sql.SqlExpr, java.util.List, java.lang.Long, java.lang.Long, java.util.List) <- edge.TestDataRoutes` | DATA | the statement's own DISTINCT |
| 63 | `record sql.SqlSource$Join.<init>(sql.SqlSource, sql.SqlSource, sql.SqlSource$Join$Kind, sql.SqlExpr) <- edge.PlanText` | DATA | the join's own kind |
| 64 | `record sql.SqlSource$Join.<init>(sql.SqlSource, sql.SqlSource, sql.SqlSource$Join$Kind, sql.SqlExpr) <- edge.TestDataFetches` | DATA | the join's own kind |

## Found on the way (each held by a pin now; none changed: this build changes no main code)

- **A function door build 1 added at the door:** `compiler.spec.AssertConditions.unrolledElement(..., BiFunction hook)`
  filled by `compat.SqlTextAtTheDoor` (M5). The parameter is older (the test runner's `AssertVerdicts` passes `rawHook`,
  and `UserCallInliner` carries it as a nullable field, branching on null: `hook == null ? new UserCallInliner(specs) :
  new UserCallInliner(specs, hook)`); what is new is the compatibility door filling it directly. A hook passed as a JDK
  function and a "null means the product" branch, both of the kinds the build plan's checklist names.
- **A second reader of the edition rows:** `compiler.spec.edition.OfTheDatabase#where` calls `EditionRows.databaseRows`
  beside the one reader `EditionRules` (M2: EditionRows reads 1 from outside its place), and casts `EditionRows` and its
  `DatabaseRow` (M7).
- **The product's planner tests door-made nodes:** `TypedJudgedAtEdge` (build 1's SQL-text assert node, made by
  `compat.SqlTextAtTheDoor` alone) is tested by `instanceof` or a switch label in `StatementEffects`, `Lowerer`,
  `CollectionLanes`, `AssertVerdicts` and `TestPlanner`; `TypedPrinted` (the print rule's node, made by the door alone) in
  `OrderView`, `Lowerer`, `CollectionLanes`, `HostJudge` and `JudgePlans` (M7). Each is a node the door writes and the core
  branches on by its type: the kind of check the user's rule names ("hidden checks for what edition is being run"),
  though here a node's own shape (most refuse or route it as data).
- **A call to `getClass()` on a door's record:** `testplan.JudgePlans#plannedSide` calls `getClass()` on a
  `TypedPrinted$Print` (for an error message's class name, not a branch); the measure counts it as a call into the hook
  type, and its four callers through the wrapper.
- **The door writes a post-processor:** `compat.SqlTextAtTheDoor#nonExecutable` copies the program's execution context
  and sets `nonExecutable = true`, which the planner applies (`ProductStatements`, `BodyPlanner`). Raised as a FLAG; by the
  reviewer's test it is DATA (build 1's session measured it): the product sets it from a program's own connection too,
  and the door writes it for `toNonExecutableSQLString`, which legend-engine defines by it.
- **A route's constant the planner words its refusal by:** `edge.TestDataRoutes` calls `TestDataPlanner.seed(...,
  viewRoot = true, ...)` where the test runner passes `false` (a FLAG row of M6).

## THE FINISH TABLE (a proposal; nothing in it is ruled)

The orchestrator's ask (2026-12-04): "for EVERY hook type: the place you propose (one of the goal's places, named as one
class) or LAYER (a part of the product every door passes through: say which layer and why a product would have it with
no compatibility at all) or TO GO (which build deletes it) ... The bottom line of the table is what the headline would
read after builds 2 and 3 land if the user accepts the proposal, and exactly what is left." It is measured, not
reckoned: the guard's `PROPOSED` map and its report test `theFinishTableReportsTheProposal` (the test's undeclared
output `one-seam-finish-table.txt`), the same measure run with the proposed places. A LAYER's calls are reported, not
counted (the user's list, C2); a type TO GO is counted until its build lands.

On the merged tree (`105b8e4`):

| Hook type | Proposal | Place / layer: the one class, and why | Now | Counted under it | Reported at a layer |
|---|---|---|---|---|---|
| `compiler.spec.CrossTypeRule` | LAYER | the type-checker applying its comparison rule (the edition rows' reader): every door's code is typed, and a product type-checks with no compatibility | 1 | 0 | 15 |
| `compiler.spec.NativeDispatch$Routine` | TO GO | build 3 (the plan texts' hooks) | 1 | 0 | 0 |
| `compiler.spec.OrderedAsserts$AtAssert` | DOOR_INPUT | compiler.spec.OrderedAsserts: a door's rewrite of an order-dependent assert (program -> program); the product refuses it | 3 | 0 | 0 |
| `compiler.spec.edition.EditionRows` | LAYER | the type-checker reading the edition rows: every door's code is typed in its edition, lite's own rows included | 1 | 0 | 26 |
| `compiler.spec.typed.TypedJudgedAtEdge$Judgment` | DOOR_INPUT | compiler.spec.typed.TypedJudgedAtEdge: the door's record on the SQL-text assert's node, opaque between the door and the edge | 0 | 0 | 0 |
| `compiler.spec.typed.TypedPrinted$Print` | PRESENTER | testplan.JudgePlans: the door's note of the print it took off, read where a side is planned for the edge to print (JudgePlans: "the one place that sees both") | 5 | 0 | 0 |
| `database.PlanStyle$Writers` | LAYER | the SQL writer: every door's statements are written by a dialect chosen by connection data; the harness supplies H2's as one more | 9 | 0 | 9 |
| `error.ErrorRecord$Words` | LAYER | an error worded from its record: every door words the product's errors | 0 | 0 | 1 |
| `planner.AfterInlining` | TO GO | build 3 (the step after inlining, deleted whole) | 0 | 0 | 0 |
| `result.ResultSink` | LAYER | the result writer: every door's answer is streamed to the writer it asks for (JSON, CSV, Arrow are the product's own) | 1 | 0 | 15 |
| `server.LegendHttpServer$Mount` | DOOR_INPUT | server.LegendHttpServer: which doors a server serves | 0 | 0 | 0 |
| `server.LegendHttpServer$Routes` | DOOR_INPUT | server.LegendHttpServer: which doors a server serves | 0 | 0 | 0 |
| `server.LiteV1Api$Models` | DOOR_INPUT | server.LiteV1Api: how lite's routes read their model, reused by legend-engine's door with its own input | 6 | 1 | 0 |
| `server.LiteV1Api$Runner` | DOOR_INPUT | server.LiteV1Api: lite's routes' runner, reused by legend-engine's door | 0 | 0 | 0 |
| `server.LiteV1Planning$Runner` | DOOR_INPUT | server.LiteV1Api: lite's routes' planning runner, reused by legend-engine's door | 2 | 1 | 0 |
| `server.MountProvider` | DOOR_INPUT | server.LegendHttpServer: which doors a server serves | 0 | 0 | 0 |
| `sql.SqlRewriter` | TO GO | build 3 (its edge subclass, edge.InProtocol, deleted) | 1 | 0 | 0 |
| `sql.dialect.AnsiSqlRenderer` | LAYER | the SQL writer (the harness's H2 text subclasses the product's dialects) | 11 | 0 | 11 |
| `sql.dialect.DuckDb` | LAYER | the SQL writer (the harness's H2 text subclasses the product's DuckDB dialect) | 2 | 0 | 2 |
| `sql.dialect.Postgres` | LAYER | the SQL writer (the harness's H2 text subclasses the product's Postgres dialect) | 0 | 0 | 0 |
| `sql.dialect.SqlDialect` | LAYER | the SQL writer: every door's statements are written by the product's dialects, one a database, with no compatibility at all | 119 | 0 | 119 |
| `test.Audience` | HARNESS | test.PureTestRunner: the harness's door table, read at the runner's entry | 0 | 0 | 0 |
| `testdatagen.TestDataPlanner$Queries` | DOOR_INPUT | testdatagen.TestDataPlanner: the test-data route planning its seed's queries in its code's edition | 2 | 0 | 0 |
| `testdatagen.TestDataPlanner$Views` | DOOR_INPUT | testdatagen.TestDataPlanner: the test-data route fetching a view | 1 | 0 | 0 |
| `testexec.EdgeHearing` | HARNESS | testexec.BodyRun: the run's one hearing of the harness, at an assert (print, word, judge) | 5 | 1 | 0 |
| `testexec.EdgeRun` | HARNESS | testexec.TestRunner: the harness's run, opened once at the run's entry | 3 | 0 | 0 |
| `testexecutionplan.Edge` | HARNESS | testexec.TestRunner: the referee's ledger the run records | 9 | 4 | 0 |
| `testexecutionplan.Extension` | LAYER | the test plan's codec: a test plan is portable data (goal G11) and carries a harness's record as an opaque extension, read back by that harness alone (a plan format's extension point; as a place, every codec caller is a way in) | 2 | 0 | 2 |
| `testexecutionplan.ExtensionCodec` | LAYER | the test plan's codec: the harness's record's reader and writer, found by the codec | 4 | 0 | 4 |
| `testplan.UpstreamPlans` | HARNESS | testplan.SeedSqlForms: legend-engine's setup SQL for a seed (setUpDataSqls), the harness's; its plan texts go with build 3 | 9 | 5 | 0 |

**The bottom line on the merged tree:** calls from outside a hook's place 12 -> 0 under the proposal (197 now); 204
reported at a LAYER (the SQL writer 141, the type-checker's reader 41, the result writer 15, the test plan's codec 6, an
error's words 1); TO GO 8 (the step after inlining 6, `NativeDispatch$Routine` 1, `SqlRewriter` 1). Ways into each point
under the proposal: DOOR_INPUT 6 -> 1, HARNESS 7 -> 1.

**On build 3's head (`d0dd56e`, its branch in its audit fixes, not yet merged), the same proposal:** calls from outside
a hook's place 10 -> 0 (193 now; hook types 27: the step after inlining, `NativeDispatch$Routine` and `SqlRewriter` gone);
204 reported at a LAYER; TO GO 0. What is counted there is exactly what the merged tree's list below names but for
`afterInlining`: `LiteV1Planning` 2, the hearing's `printed` 1, the ledger recorder asked at planning 4, `UpstreamPlans`'
check and its wrapper's callers 3. Build 2 leaves one preparation; it deletes no hook type in its branch's diff today, so
the bottom line after builds 2 and 3, if the user accepts the proposal, reads 10 (`build-5-finish-table-d0dd56e.txt`).

**Exactly what is left, and what it means for the definition the user rules:**
- `LiteV1Planning` reads the model and runs on its own (2 calls), beside `LiteV1Api`, the proposed place: the lite
  routes' two classes would be one place, or the planning half routed through the route.
- `TestRunner$Moved#printed` calls the run's hearing outside `BodyRun`, the hearing's proposed place (1): the run's three
  calls to the harness at an assert (print, word, judge) in one class.
- `TestDoor#planned` asks the referee's ledger recorder (`testexecutionplan.Edge`) at PLANNING (3, and the test
  planner's call of it, 1), where its place is the run: the ledger asked at two times, planning and run.
- `UpstreamPlans` (legend-engine's seed SQL, the harness's): the test planner's `check` and its callers through the
  wrapper (TestPlanner#plan, TestExecution's two), and, until build 3 lands, `afterInlining`.
- The ways in: DOOR_INPUT's six are lite's own roads into product features that host a door's hook (lite's server route
  and the authored door into `LiteV1Api`, the test runner into `TestDataPlanner` and into `OrderedAsserts`): those
  features are LAYERs with a door's variant, or the variant moves to the door before the planner. HARNESS's are the test
  door's three entries into `TestRunner` and two assert judges into `BodyRun`.
- 21 of the 30 hook types have no place in `PLACES` today; under the proposal every one has a fate. The definition the
  user rules: a POINT counts its calls and its ways in to zero and one; a LAYER is reported; a type TO GO counts until
  deleted.

## The places (`PLACES`): a proposal, not ruled

| Hook type | Place | Kind | The one class |
|---|---|---|---|
| `compiler.spec.edition.EditionRows` | TYPE_CHECKER | LAYER | `compiler.spec.edition.EditionRules` |
| `compiler.spec.CrossTypeRule` | TYPE_CHECKER | LAYER | `compiler.spec.Typer` |
| `planner.AfterInlining` | AFTER_INLINING | POINT | `planner.StepAfterInlining` (build 3 deletes the step whole: the row leaves with it) |
| `result.ResultSink` | PRESENTER | LAYER | `result.Batcher` |
| `error.ErrorRecord$Words` | PRESENTER | LAYER | `error.ErrorRecord` |
| `server.LegendHttpServer$Mount`, `$Routes`, `server.MountProvider` | DOOR_INPUT | POINT | `server.LegendHttpServer` |
| `test.Audience` | HARNESS | POINT | `test.PureTestRunner` |

Every other hook type is UNPLACED: every call into it counts. The largest group, the SQL writers the harness subclasses
(`SqlDialect` 119, `AnsiSqlRenderer` 11, `DuckDb` 2, `Postgres` 0, and build 4's `PlanStyle$Writers` 9), is 141 of the
197. If the user rules the SQL dialect a LAYER (the user's list, C2), the measure must still name its ONE class,
and a dialect is called from every lowering road: ruling it a layer reports its ways in, but its calls from outside that
one class still count, unless the user rules how a layer's calls are counted. That is the user's question, not this
build's.

## The pins and the bites

Every pin is exact: a number above its pin fails ("refused: a pin moves up only on the user's word"), a number below it
fails too ("pin it down in this change, with a dated note naming the step"); a new row of a named list fails, a row that
went fails until it is taken out. Each pin block carries its dated note (the first reading, 2026-12-04, naming builds 4
and 1 and what each took and added).

Each measure M2 to M7 bites on a planted violation, written as the first guard's bites are (planted test classes, the
measure run over them alone): `testplan.PlantedScoreboardSeam` (a hook with a "what am I" method, its place, a function
door, a flag door, an edge-only type), `compat.PlantedScoreboardEdge` (the edge's side: it implements the hook, fills the
three function doors, hands a boolean and an enumeration over and makes the edge-only type),
`testexec.PlantedScoreboardOutsider` (the test runner reaching through: a second call into the hook from outside its
place, two ways into its point, an `instanceof` and a pattern switch of the edge-only type).

| Measure | Bite test | The planted violation, and what the guard reports |
|---|---|---|
| M1, M2 | `m2_bitesASecondCallIntoAPointsHookFromOutsideItsPlace` | the hook found and placed; the outsider's call counted outside, the step's at the place; against a pin of 0: "UP 0 -> 1" |
| M3 | `m3_bitesASecondWayIntoAPoint` | two ways into the planted point; against a pin of 1: "UP 1 -> 2" |
| M4 | `m4_bitesAWhatAmIMethod` | `Hook#isTheEdges` listed; against an empty list: NEW |
| M5 | `m5_bitesAFunctionTheEdgeFills` | a method's `UnaryOperator`, a field's `Supplier`, a record's `Runnable`: three rows, NEW |
| M6 | `m6_bitesABooleanAndAnEnumTheEdgeHandsOver` | `take(boolean, Mode)` and a record's `Boolean`: two rows, NEW |
| M7 | `m7_bitesAnEdgeOnlyTypeCheckedOutsideTheEdge` | `instanceof EdgeOnly.Made` and a `case EdgeOnly e` label: their rows, NEW |

## The proposed wording for `AGENTS.md` (the user's to rule; not edited by this build)

In "The one-seam goal", replacing the paragraph "**Proof is a number.** ..." and, in the amendment, the sentence "A report
then leads with ... Until the guard measures that number, a report leads with the two old numbers and says they are the
old measure.":

> - **Proof is a number, read by `OneSeamScoreboardTest`** (compatibility's system guards; the one-edition program's
>   build 5, 2026-12-04, on the user's word). From the compiled classes, never from a list a session keeps, it pins
>   exactly (up only on the user's word; down in the change that shrinks it, with a dated note):
>   the hook types, each with its place or UNPLACED; the calls into a hook from OUTSIDE its place (a call or a method
>   reference from any class but the place's, and each call of a wrapper -- a method outside the place that calls the
>   hook, static or instance -- from another class); the ways into each POINT place (the door before the planner; the
>   harness's run entry), target one each; the flags (a hook's "what am I" methods); the function doors (a JDK
>   function-typed parameter, component or field of the core or the test runner that the edge fills); the flag doors
>   a boolean or enumeration parameter or component of the core or the test runner that the edge
>   hands over, each row with its kind -- data, the edge's alone, the edition, or a FLAG -- the FLAG rows the number, to
>   zero; the kind a reviewer's judgement checked in one line, the one list a person keeps; and the edge-only types checked outside the edge (an `instanceof`, a cast or a switch label of
>   a type only the edge implements or makes), target none. A LAYER the product passes through on its own roads (the
>   type-checker reading the edition rows, the result writer, an error worded from its record) has its ways in
>   reported, never targeted. Each place is one class, a row of the guard's `PLACES`, which moves only on the user's
>   word. Each measure is bitten by a planted violation.
> - **Every report leads with:** "calls from outside a hook's place N -> 0; flags M -> 0; hook types K, each listed",
>   then the ways into each point, then the function doors, the flag doors and the edge-only checks.
> - **What the guard does not see, held by every build's audit (the build plan's hidden-switch checklist):** a
>   value-level flag (a nullable field, a label compared with a literal, an `int` code), a decision by a compared NAME, a
>   wrapper of a wrapper, reflection, and a catch of a narrow type that continues on another path (the broad catches are
>   `ErrorShapeGuardrailTest`'s census).

And, with the user's C5 (the step after inlining deleted by build 3), the table's fifth row leaves and "five places"
reads "four places" in the amendment's point 1 and 2. `OneSeamLedgerTest` is retired on the user's word, in the same
change.

## Guard files touched

- `compatibility/test-runner/src/test/java/com/legend/OneSeamScoreboardTest.java` (new: the guard)
- `compatibility/test-runner/src/test/java/com/legend/TypeCheckSites.java` (new: its bytecode reader)
- `compatibility/test-runner/src/test/java/com/legend/testplan/PlantedScoreboardSeam.java`,
  `.../compat/PlantedScoreboardEdge.java`, `.../testexec/PlantedScoreboardOutsider.java` (new: the bites' plants)
- `compatibility/test-runner/tests.bzl` (the five files listed in `COMPAT_GUARD_SRCS`, so `:guardrails` runs the guard
  and `CompatTestsHaveATargetTest` finds them)

Not touched: `OneSeamLedgerTest` (it stays as it is until the user retires it), `AGENTS.md`, any main code, any other
guard's rows. One other guard read the new file: `ParserBoundaryArchTest.dialectIsConfinedToTheNamedClasses` scans every
source, test sources included, for the grammar level's full name, and two of M6's pinned rows spell it in their measured
signatures (`Compiler.compileModel(String, GrammarLevel)` and `compileFailures(String, GrammarLevel, Edition)`). The rows
name the type as data and reference nothing, and a core guard may hold no row naming a compatibility file (step 9's
rule), so the guard file writes the name in two parts (`GRAMMAR_LEVEL`), as that guard writes its own patterns.

## What was run

- The guard alone, on each commit of the branch: `bazel test //compatibility/test-runner:guardrails
  --test_filter=OneSeamScoreboardTest` -- 15 of 15 on `9f01f99` (the report, the finish table, the seven pinned measures,
  the six bites), and 15 of 15 again with the working branch merged at `d5c35e1` (build 1's follow-up: no pin moved).
- The guard copied into a scratch worktree (nothing committed there, the worktree and its output base deleted after),
  for its report and its finish table: the base `8e9252d`, build 4 merged `d44b2af`, build 3's head `d0dd56e`.
- The three guard targets, on `31274cb` and again on `9f01f99` for the compatibility target: `//core:guardrails` PASSED,
  `//test-runner:guardrails` PASSED, `//compatibility/test-runner:guardrails` 327 of 328, the one red
  `OneEqualityLedgerTest.theCodeThatComparesOnlyShrinks` (red by design on the working branch since build 1's merge:
  12,112 against its pin 12,070, the user's to rule). The first run of the compatibility target also read
  `ParserBoundaryArchTest.dialectIsConfinedToTheNamedClasses` red on this guard's file (above, "Guard files touched"),
  fixed in `9f01f99`.
- Not run: the corpus lanes, PCT, the database lanes, `//gates:local`. This build changes no main code: no answer can
  move. `OneEqualityLedgerTest` is red by design on the merged tree (12,112 against its pin 12,070, the user's to rule;
  not touched); `//core:guardrails_edge`'s `thePlanHandlesScansLetTheRawSqlRefusalThrough` red on the base (not this
  build's).

## The full listing

`build-5-scoreboard-105b8e4.txt` beside this page: the report the guard writes (the test's undeclared outputs,
`one-seam-scoreboard.txt`): the headline, the table per hook type, the ways into each place, every list in full, every
call from outside a hook's place by its class, method and line, and the measure written as the pins are.
Beside it: `build-5-finish-table-105b8e4.txt` (the finish table in full, every call that remains under the
proposal and every way into each point), `build-5-scoreboard-8e9252d.txt`, `build-5-scoreboard-d44b2af.txt` and
`build-5-scoreboard-d0dd56e.txt` (the guard's report on the base, with build 4 merged and on build 3's head;
`build-5-finish-table-d0dd56e.txt` beside the last), and `build-5-flag-doors.tsv` (the 64 rows of M6 with their kinds
and reasons, as pinned).
