# Count 9, read: what the test runner really needs from the core, and what is accidental

*Read-only research, 2026-11-30. Nothing in the repository was edited, built or committed.*

**What was read.** The probe's output at
`/tmp/claude-0/-home-user-legend-lite/52c06053-551e-5340-b9f4-8383e2213504/scratchpad/probe/result/`
(`contract-members.tsv`: 1,125 members; `contract-classes.tsv`: 248 classes). The probe's jars were built from
`/home/user/legend-lite` at **b014747715**, the same commit `wt-s10` was at when this task was set. `wt-s10` has
since moved two commits ahead (3f028f4a6d: `result/Collector` left the core, `exec/PlanRunner` and `ProgramRunner`
edited). A few `exec` rows may differ there. That was **not re-measured**. The sources were read in `/home/user/wt-s10`.
The probe's source is `.../scratchpad/probe/Probe.java`.

**What was produced.**
- `/tmp/claude-0/-home-user-legend-lite/52c06053-551e-5340-b9f4-8383e2213504/scratchpad/c9/members-classified.tsv`:
  every one of the 1,125 members, with its category, its cluster and its callers.
- `/tmp/claude-0/-home-user-legend-lite/52c06053-551e-5340-b9f4-8383e2213504/scratchpad/c9/classify.py`: the rules
  that sort them, so the sorting can be repeated and argued with.
- `/tmp/claude-0/-home-user-legend-lite/52c06053-551e-5340-b9f4-8383e2213504/scratchpad/c9/appendix.md`: every one
  of the 248 classes, with its member count and clusters. It is copied as Appendix A below.

Marks: **read** means the code was read (the file is named), **counted** means a script over the probe's TSV, and
**estimate** means a judgment, said as one.

---

## 0. Two things the number does not say

1. **The probe does not count the harness.** Its `MACHINERY_PACKAGES` (Probe.java line 39) list `testplan`,
   `testexec`, `testexecutionplan`, `test`, `testdoor` and `probe`. They do not list `com.legend.compat`. So the
   1,125 are the test runner's calls alone, not "the test runner, its doors and the harness" as the step-9 plan's
   section 3 defines count 9. Before S11 the harness sat in `com.legend.edge`, which was not counted either, so it
   has never been in the number.
   - **Counted** (by `javap` over the built jars `compatibility/test-runner/libtest_runner.jar`,
     `libservice_tests.jar` and `compatibility/test-harness/libtest_harness.jar`; approximate, because a name and an
     overload were matched by name): compatibility's classes make 323 signature-level references to core packages.
     That leaves out the edge (68), `json` (16) and `base` (3). 164 of the member names are not among the 1,125.
   - So count 9, as defined, is **about 1,290**.
   - The deepest compatibility callers are `UpstreamTestBodies` (85), `SqlTextVerdicts` (77), `UpstreamPrints` (70),
     `ServiceTestRunner` (69) and `SqlTextReferee` (40). Mostly they read the typed tree (`compiler.spec.typed`, 55
     new names) and the protocol (`protocol.Protocol`, 31).
   - Working lists: `.../scratchpad/c9/compat-refs.tsv` and `compat-only-core.txt`.
2. **No guard sees the test planner's reach.** `ArchitectureTest.plannersPackage`
   (`core/src/test/java/com/legend/ArchitectureTest.java`, about line 1263) matches
   `com.legend.(planner|testplan|lowering)`. So `PLANNER_ENTRIES` and the system copy, `SYSTEM_PLANNER_ENTRIES`
   (`compatibility/test-runner/src/test/java/com/legend/SystemArchitectureTest.java` line 125, 49 rows), treat the
   test planner as a planner, and they list nothing it calls. **Counted:** the test planner reaches 905 of the 1,125
   members, and it alone reaches 878. The plan's section 2.3 says the test planner sits OUTSIDE the planners' wall,
   with "every member of `planner` and `lowering` it calls a row". That is not built yet. Listing 878 rows would only
   freeze the accident, so it is worth doing once the contract has shrunk.

Two smaller notes:
- `json.*` (22 members) and `base.*` (10) are not the core: they are `//json` and `//base`, below it. They should
  leave the count, or be shown as a separate line.
- 25 of the 248 classes are depended on with no member called. They are used only as a type, in an `instanceof`, as
  a parameter or as an implemented interface (for example `ProgramKinds` and the 16 typed-node types the planner
  dispatches on).

---

## 1. What a test runner over this core really needs (from first principles and the tenets)

AGENTS.md's tenet "Asserts are a product feature, run by the test runner" says the core defines what an assert
computes: "a typed condition and message over the product's own comparison, planned and computed like any query".
Running a test is the test runner's: it reads the typed answer, decides pass or fail, words the failure and throws.
The print rule sends typed rows back to Java. D6 keeps the program road's one extension point (`ProgramKinds`) and
exec's one walker (`ProgramRunner`). D7 makes the assert's meaning "one public entry" of the contract.

So the minimal contract has six parts.

| # | Need | Its natural form in the core |
|---|---|---|
| 1 | Compile a model; find the test functions; type a test body as a program | `Compiler.compileModel`/`buildModule`, `Compiler.resolveQuery` and `queryResolved` (the program front door), the result a `TypedQuery`; `ModelContext` lookups; the parsed model's functions and stereotypes |
| 2 | Know what each assert means | ONE entry (D7): an assert call in; out its typed condition, its named sides, its message, its failure kind and family |
| 3 | Plan the body into plan data | The program road (`PlanMaker.program`, `ProgramKinds`/`ProgramState`, the kinds the query door refuses); one entry that plans a side or a condition into an **ExecutionPlan node with typed columns**; the effects and seeds a test body writes, planned by the program road |
| 4 | Hold the plan as data | `executionplan.*` and one JSON read and write |
| 5 | Run plans and read typed rows | `exec.ProgramRunner` with its callback; sessions; `PlanRunner.Rows`; `result.ResultSink`; `RunScope` (G4's run-time proof); the statement label's type |
| 6 | Shared words | Errors as records (`ErrorRecord`, `AssertKind`, `AssertFailed`, one way to raise a record); typed values (`PureDateLiteral`); the catalogue (`NativeFn.Verdict`); the typed tree and its types, read; the model facts the independent host judge compares by (equality keys, enum mappings) |

What it does NOT need, from first principles:
- the planner's internal state;
- the lowering's helpers;
- to write SQL (the MIR) itself;
- the compiler's analysis passes one by one;
- each exception's constructor;
- the platform tables.

Neither the dialect nor the savepoint statements are needed either, if the planner puts those statements in the plan.

---

## 2. The 1,125 members classified

**Counted** (`classify.py`, rules by class with member-level exceptions; every member lands in exactly one cluster).

| Category | Members | What it is |
|---|---|---|
| **GENUINE** | 244 | Part of the minimal contract in kind. 41 of them, the assert's meaning, are the right thing at the wrong width |
| **DATA** | 334 | Record accessors and constants of the plan, the typed tree, the model, the catalogue and the base libraries |
| **ACCIDENTAL** | 526 | The core's internals, reached because the test runner grew inside the core |
| **COMPAT-ONLY** | 21 | Reached only by test-runner classes that exist to serve compatibility's harness. **By caller, none:** the probe counts no `compat` class as a caller (section 0) |

By cluster:

| Cluster | Members | Its classes (members) |
|---|---|---|
| G1 typed code in | 39 | `ModelContext` 12, `TypedQuery` 7, `Compiler` 5, `model.FunctionDefinition` 4, `ParsedModel` 3, `ImportScope` 2, `StereotypeApplication` 2, `PackageableElement` 1, `SpecCompiler.ctx` 1, `protocol.spec.AppliedFunction`/`CBoolean` 2 |
| G2 assert meaning (D7), too wide | 41 | `AssertConditions` 34 (+`RenderedSide` 2), `AssertMessages` 2 (+`Split` 2), `AssertLift` 1 |
| G3 program road extension point (D6) | 30 | `ProgramState` 11, `QueryDoor$TestOnly` 11, `QueryDoor$Scan` 2, `QueryDoor.isAssert`, `PlanMaker.program` and `Program` 3, `PlannedStep$Extension`/`$Product` 2 |
| G4 plan a side or a condition (ruled a product entry) | 14 | `SidePlanner` 3 (`staged`, `over`, `overSides`) with `Bare` 5, `Staged` and `Unplanned` 2; `SideEqualities.boundOnce` 2 with `Bound` 2 |
| G5 run | 58 | `exec` 28 (`ProgramRunner` and its callback types, `PlanSessions`, `SessionSource`, `Sessions.Session`, `SystemDatabase`, `StatementOrigin`, `RaisedErrors.Positioned`, `PlanRunner.Rows`, `PlanParameters`), `result` 15, `RunScope` 5, `database.PlanStyle`/`Target` 6, `SqlDialect.failureSavepoint` and `Savepoint` 4 |
| G6 errors as records | 62 | `AssertKind` 29, `ErrorRecord` 7 (+`Frame` 3), `AssertFailed` 4, `CompileKind` 3, `DataError` 3, the `Phase` enum 3, `ErrorCode`/`ErrorKind`/`FrameKind` 6, plus `ModelException`, `NotImplementedException`, `DialectCapability` and `RaiseKind`, 1 each |
| D1 model facts read | 30 | `EqualityKeys` 11, `TypedFunction` 4, `TypedClass`/`TypedEnum`/`Property`/`TypedParameter` 6, `EnumerationMapping` 5, `MappingDefinition` 2, `plan.EnumMappings` 1, `NativeFunctionDefinition` 1 |
| D2 typed tree and protocol read | 129 | 50 typed-tree and type classes: `PlatformTypes` 11, `Type$Primitive` 9, `Multiplicity$Bounded` 7, `ExecutionContext` 5+4, `TypedFrom` 5, ... |
| D3 the plan as data | 70 | `ExecutionPlan.*` 58 (`Column` 9, `TdsResult` and `Shape` 9, ...), `PlanJson` 11 (10 wrappers only `TestPlanJson` calls), `SqlSource$Pivot.presented` 1 |
| D4 values and catalogue | 83 | `NativeFn$Verdict` 24, `$Effect` 18, `$JavaRoutine` 7, `$Handle` 4 and four more nested kinds (5 members), `plan.ResultShape` 8, `PureDateLiteral` 8, `builtin.Pure` 3, `sql.Json` 2, ... |
| D5 shared base libraries (not core) | 22 | `json.Json*` 22 |
| **A1 verdict SQL composed by the test runner** | **195** | the MIR, `sql.*`, 144 (38 constructors and factories, 42 constants); the lowering's helpers 48 (`SideEqualities` internals 31, `CanonicalRenderSql` 10, `SideOrdinal` 3, `TaggedLists`, `ValueCollections`, `CollectionRelations`, `LiteralSpelling.literal`); `SqlDialect` fusion budgets 2; `Type.kindOfSqlType` 1 |
| **A2 planner internals** | **84** | `PlanEnv` 18, `PlanMaker` 8 (`sql`, `keyed`, `rowsOrGridKeyed`, `readsGridReport`, `gridRead`, `systemBeside`, `repeatableTarget`, `runtimeOf`), `ProductStatements` 8, `LetPlanner` 6 (+`Kind` 5), `Prepared.*` 9, `BodyPlanner` 4, `lowering.TypedRows` 4 and `KeyedPivot` 1, `ConnectionPlans` 3, `resolver.StagedRows` 3, `plan.PlanColumns` 2, `SharedRelationsInPlace` 2, and `DataSources`, `SystemCatalog`, `SystemRoutes`, `Targets`, `PlanTextRoutines`, `QueryDoor.declaresTestData`, `ColumnFacts`, `exec.WireTypes`, `RenderedStatement`, `SqlDialect.renderStatement` |
| **A3 equality and assert decisions read piecemeal** | **27** | `EqForm` 4, `EqSame`, `EqTagged`, `SideEqualities.emptyKind`/`typedClass`/`refuseIdentityOnly`, `OrderView` 3, `OrderedAsserts` 3, `VariantEquality` 5, `UserCallInliner.forVerdictSource`/`reduceVerdictSource`, `StatementEffects.callsVerdict`, `CrossTypeComparisons.refuse`, `EqualityClasses.neverEqual`, `ExecuteChainAssembly.narrowSideStamps`, `ChainNormalizer.identityCondition` |
| **A4 effects and seeds planned by the test runner** | **79** | `model.RelationalDataType$*` 21 constructors, `setup.*` 18, `SqlDialect.csvLoad`/`raw`/`script`/`scriptAbort`/`render(SqlDdl)` 5, the DDL and DML MIR 4 (`SqlDdl.*`, `SqlDml.LoadCsv`), `DataRef`/`DataStores` 10, `LoadPlanner` 3, `StoreElementIdentity` 4, `DatabaseDefinition` 3, `base.DataSize` 5, `StoreCompiler.declaredType`, `Databases.dialect`, `RawSql` 2, `RuntimeDefinition` 1, `DialectCapability` 1 |
| **A5 body analysis through the compiler's internals** | **16** | `StatementEffects` 5, `UserCallInliner` 4 (`<init>`, `inlineBody`, `bindStringParam`, `referencesVar`), `SpecCompiler` 3 (`<init>`, `compile(TypedFunction)`, `typeQueryBody`), `CompiledFunction.body`, `NativeDispatch.stage`, `CrossTypeRule.AS_WRITTEN`, `Temporal.strategyOf` |
| **A6 generated test data through the generator's internals** | **33** | `testdatagen` 16, `GeneratorSplice` 8, `TypedCsvCensus`/`TypedTestDataGen` 4, `ProductStatements.lowerTestDataSeed`/`noGenerator`, `BodyPlanner.viewFetch`, `PlanEnv.generatorPlanText`, `SqlDialect.render` |
| **A7 let frames (the user ruled them a follow-up to delete)** | **47** | `FramePlanner` and `Cte`/`FrameChain` 15, `ProgramFrames` 6, `PlanAllocations` 3, `PlanEnv.frame`/`withFrame`/`stamp`/`planRows` 4, `ProgramState.frames`/`addFrameRun`, `PlannedStep$FrameRun`, `BodyPlanner.resolver` and `Bare` 4, `ResultEnvelopeSplice` 5, `LetPlanner$Kind.FRAME`, `sql.FrameCtes` 2, `SqlExpr$Star`, `StampedCode.NONE`, `StoreResolver.plainClassPipeline`, `PlanRows.scopeId` |
| **A8 measurement probes** | **21** | `probe.Shadow` 20 (`platform.*` 15, `Pure.all`, `userResolvableFunctionFqns`, `FunctionId` 2, `PlatformRegistrations.current`), `base.Attribution.now` (with `CanonicalDivergence`) |
| **A9 every exception rebuilt from a record by hand** | **20** | `testexecutionplan.Failures` calls the constructors of 10 exception classes (17 constructors), plus `LegendError.record` and `LegendCompileException.element`/`phase` |
| **A10 test words in the core's switchboards** | **4** | `Diagnostics.judgeDecline`, `judgeSend`, `on`; `Census.unplannedAssert` |
| **C1 compatibility-serving test-runner classes** | **16** | `RefereeCopy`: `setup.LoadSteps$Builder` 4, `RowLoad` 2, `CsvSeed$Step*` 3, `LoadSteps.blob`, `DatabaseType.H2`. `EngineTextPlanning`: `LiteralSpelling.inZone`/`isoTimestamp`, `PlanEnv.withOwnQueryLets`, `PostProcessors.tableReplace`. `EngineTextGates`: `PlanStyle.answers` |
| **C2 upstream's text asked through the plan style** | **5** | `planner.UpstreamPlans` 4 (`engineSeedSql`, `engineSeedSqlFromRecords`, `ddlText`, `generatedTestDataPlan`) and `PlanStyle.facet` |

### Would a narrower view do? The DATA rows, one by one

- **D1 model facts.** Yes, for the most part. The host judge reads class keys, subtypes and enum source values to
  compare independently (`testplan/JudgmentFacts`), which tenet 5 allows. One core view of a class's equality facts
  (`EqualityKeys`, enum mappings) would do. **Estimate:** about 25 members.
- **D2 typed tree and protocol.** Yes. Most of these reads exist because the test planner works out an assert's
  family, its sides and its order by walking the tree (`AssertVerdicts` 89 DATA members, `BodyClass` 47,
  `JudgePlans` 48). With the one meaning entry and one statement-facts entry, the runner reads only statements, lets,
  native calls and their arguments, lambdas and literals. **Estimate:** about 60.
- **D3 the plan.** Yes. These are plain records, and the test plan holds them. `PlanJson`'s 11 members are ten
  public wrappers only `TestPlanJson` calls (**read**: plan section 1.3). A public `PlanJson.nodes(...)` write and
  read would do. **Estimate:** about 50.
- **D4 the catalogue.** In part. D7 ruled `NativeFn.Verdict` and `AssertKind` "the first kind" (the language's own
  vocabulary), and they stay. But the runner switches on `NativeFn$Effect` (18) and `$JavaRoutine` (7) only because
  it plans effects and upstream's plan-text natives itself. **Estimate:** about 30.
- **D5 `json`.** It is not core. Drop it from the count.

### COMPAT-ONLY: does it belong at the edge?

Yes, all 21. Each reaches the core only through test-runner classes that exist for compatibility.
- `testplan/RefereeCopy`: the referee's copy of a seed. Its own header says "the edge's data".
- `testplan/EngineTextPlanning`: the facade `compat.SqlTextVerdicts` reads (`SYSTEM_PLANNER_ENTRIES` lists it for
  that caller alone).
- `testplan/EngineTextGates` and `EngineTestText`, and `TextCollector`, `TextAsk`, `TextPlanned`.

Moving those classes into `compatibility/test-harness` takes the C1 members with them. C2, `UpstreamPlans`, is
legend-engine's text: `toDDL`, an engine seed SQL form, a generator's `planToString`. The test planner asks the
style's facet for it in the middle of planning (`BodyDriver` lines 81 and 865, `Seeds` 161, `SeedSqlForms` 39 and
51; **read**). By the switch rule ("turned into a rewrite or a refusal before the planner"), the compatibility door
should rewrite those calls before planning.

To that add compatibility's own reach (section 0: about 164 more member names), mostly reading the typed tree for the
test-body door's rewrite. That reading is DATA, and it is legitimately the door's.

---

## 3. ACCIDENTAL: the deepest callers and the fixes

**Counted.** These are member uses, so a member called by two classes counts once for each. The share in
parentheses is the members that class alone reaches. 406 of the 526 accidental members have exactly one calling
class, so most clusters can be fixed one class at a time.

| Calling class | Accidental members | Into |
|---|---|---|
| `testplan.VerdictSql` | 139 (84) | the MIR, and `SideEqualities`' internals |
| `testplan.BodyDriver` | 63 (39) | `PlanEnv`, `BodyPlanner`, `FramePlanner`, `PlanAllocations`, `SystemRoutes`, `ConnectionPlans`, `DataSources` |
| `testplan.TestKinds` | 57 (40) | `ProgramFrames`, `LetPlanner`, `ProductStatements`, `Prepared`, `LoadPlanner`, `setup`, `DataRef`/`DataStores` |
| `testplan.CanonWrapSql` | 54 (25) | the MIR, `CanonicalRenderSql` 10 |
| `testplan.EffectPlanner` | 53 (48) | `RelationalDataType` 21, `setup.Ddl`, `SqlDdl`, `SqlDml.LoadCsv`, the dialect's script and CSV load |
| `testplan.HostSideBatch` | 48 (9) | the MIR (`UNION ALL`, window, slot casts) |
| `testplan.GeneratedTestData` | 38 (37) | `testdatagen` internals, `GeneratorSplice` |
| `testplan.FrameCtePlanner` | 31 (9) | the MIR and the frame records |
| `testplan.JudgePlans` | 24 (16) | `PlanMaker.sql`/`keyed`/`rowsOrGridKeyed`, `TypedRows`, `PlanColumns`, `ColumnFacts`, `Targets`, `ConnectionPlans` |
| `testplan.ScanOrder` | 23 (5) | the MIR (a test-only rewrite of a lowered side) |
| `probe.Shadow` | 21 (20) | `platform.*` |
| `testexecutionplan.Failures` | 20 (20) | 10 exception classes' constructors |
| `testplan.BodyClass`, `DatabaseAsserts`, `HostAsserts`, `BodyKinds` | 19, 19, 13, 12 | `LetPlanner`, `QueryDoor`, `PlanAllocations`, `StatementEffects`, `StagedRows` |
| `testplan.DatabaseJudge`, `AssertVerdicts`, `JudgmentFacts`, `HostJudge` | 15, 12, 5, 4 | the equality family's predicates (A3) |

The run half is close to minimal. `testexec` (87 members it alone reaches) and `testexecutionplan` (83) touch
`exec`, `result`, `error`, `executionplan` and `json`. Their only accidental rows are `Failures`' constructors (A9),
`exec.WireTypes.NAMES` (`SideShapes`) and two census words.

### Cluster by cluster

**A1, the verdict statement written in SQL by the test runner (195; `VerdictSql`, `CanonWrapSql`, `HostSideBatch`,
`ScanOrder`, `FrameCtePlanner`, `JsonKeyOrder`, `VerdictBatch`).**

Today, each assert side is lowered to MIR by `SidePlanner.staged`, and the condition by `SidePlanner.over` or
`overSides`. The test runner then composes the MIR itself. It builds:
- the verdict row (`VerdictSql.typed`, over `SideEqualities.Compared`);
- the canonical text beside each side (`CanonWrapSql`, over `CanonicalRenderSql`'s functions);
- the order of an unordered side (`ScanOrder`);
- sorted JSON keys (`JsonKeyOrder`);
- the batches: N verdicts as one `UNION ALL` (`VerdictBatch`), and one assert's sides read in one statement
  (`HostSideBatch`).

Then it renders through `PlanMaker.sql`.

The PROGRESS block's ruling of 2026-11-30 put "planning and batching the verdict statement" in the test runner. So
the MIR is in the contract today by decision, not by accident. Two ways out:
- **(a) The core plans the verdict like any query.** This is the tenet's own wording. Sketch:
  ```java
  // planner/SidePlanner: the verdict row an assert means, written by the core
  public static ExecutionPlan.TdsResult verdict(AssertMeaning meaning, List<TypedSpec> letPrefix, PlanContext ctx);
  //   one row: __verdict (Boolean, never NULL), each side's held values (__e, __a, __i), __message
  //   inside: SideEqualities.boundOnce + VerdictSql.typed + the canon, moved back to the core
  // optional, general (a lean-SQL feature as much as a test's): read N typed reads in one statement
  public static ExecutionPlan.TdsResult fused(List<ExecutionPlan.TdsResult> reads, PlanContext ctx);
  ```
  The 144 MIR members and the 48 lowering helpers leave the contract. `VerdictSql`, `CanonWrapSql`, `HostSideBatch`
  and `VerdictBatch` move back into the core. The verdict row is product-shaped (a Boolean and the side values),
  with no test words in it. What stays in the test runner is judging the row.
- **(b) Keep the ruling.** Declare the closed MIR (`sql.*`, pure data by invariant 3a) public data of the contract.
  Then shrink the lowering helpers to three or four entries, for example
  `SideEqualities.compared(Bound e, Bound a, ...)` and `CanonicalRenderSql.canon(SqlExpr, Type)`, in place of 48
  members. Cost: every change to the MIR is a contract change.

`ScanOrder` (the "assert-boundary determinism" feature of 2026-08-29) and `JsonKeyOrder` both rewrite a lowered side
after lowering. Whether they survive the strict equality rule of 2026-11-24 to 11-27 ("a side whose order the query
does not define is a compile error"; `hasSameElements`) is a decision (section 5). **Not checked:** whether lite's own
asserts still reach the case.

**A2, the planner's internals (84; `BodyDriver`, `TestKinds`, `JudgePlans`, `BodyClass`, the two `*Asserts`).**
- `PlanEnv` (18 + 6 in other clusters) is the planner's state record, with 14 components. Make it an opaque
  `PlanContext`:
  ```java
  public final class PlanContext {            // today's planner.PlanEnv, its components package-private
      public static PlanContext of(ModelContext ctx, @Nullable String runtime, PlanStyle style,
              Set<Feature> features, Set<PlanOption> options);
      public PlanContext withOptions(Set<PlanOption> o);  public PlanContext withFeatures(Set<Feature> f);
      public ExecutionPlan.Target target();
  }
  ```
- `JudgePlans` turns MIR into plan nodes by hand: `PlanMaker.sql`, `keyed`, `rowsOrGridKeyed`, `readsGridReport`;
  `TypedRows`, `PlanColumns`, `ColumnFacts`, `KeyedPivot`; `Targets.repeatable`, `ConnectionPlans`. Replace that with
  one entry that answers a plan node, not MIR:
  ```java
  public record PlannedSide(ExecutionPlan.Node node, Type.RelationType columns, boolean storeFree,
          SystemRoutes.@Nullable Route route) {}
  public static PlannedSide SidePlanner.side(TypedSpec side, List<TypedSpec> letPrefix, PlanContext ctx);
  ```
  This takes in today's `SidePlanner.staged` and `Bare` (G4) as well.
- `LetPlanner.kind`, `rhs`, `aliasOf`, `badAliasIndex`, `doesNoWork` and `Kind`: the program road already classifies
  each let (**read**: `PlanMaker` line 549 calls `LetPlanner.kind`). Expose the answer on the extension point instead
  (`ProgramState.letKind(String name)`). The test planner's walk-era classes (`BodyClass`, `BodyKinds`, the
  `*Asserts`) then stop calling the classifier themselves.
- `ProductStatements.prepare`/`env`/`scalar`/`asATestAnswers` and `Prepared.*` (9): `TestKinds` uses them to reach
  into a product statement's preparation. Either answer through `ProgramState.lowered(...)`, which already exists, or
  move the "answers as a test" half into the test runner. The PROGRESS block's audit, nit h, says the two are to be
  renamed or moved together.

**A3, the assert's decisions read piecemeal (27, with G2's 41 and many D2 reads).**

The router (`AssertVerdicts`) and the two judges ask the compiler and the lowering one question at a time: which
family, whether exact types, whether a Variant, which order, whether identity alone decides. D7 already ruled ONE
public entry. Sketch:
```java
// compiler/spec: what an assert call means -- the one entry (D7)
public record AssertMeaning(AssertKind kind, Family family, TypedSpec condition,
        List<Side> sides, @Nullable TypedSpec message, OrderView order) {
    public record Side(String name, TypedSpec value, ResultShape shape) {}
}
public static AssertMeaning AssertConditions.meaning(TypedNativeCall call, List<TypedSpec> lets, SpecCompiler specs);
```
The 34 builders (`predicateVector`, `judgedPairs`, `unrollElements`, `sameSides`, ...) become private. So do `EqForm`,
`EqSame`, `EqTagged`, `EqualityClasses`, `VariantEquality`, `OrderView`, `OrderedAsserts`, `CrossTypeComparisons`
and `ChainNormalizer.identityCondition`. The judges switch on `Family`. The host judge keeps its independent compare
over the D1 model facts. **Estimate:** 68 members become about 8.

**A4, effects and seeds (79; `EffectPlanner`, `TestKinds`' seeds, `Seeds`, `SeedSqlForms`, `TestDoor`).**

The database effects (`executeInDb`, `dropAndCreateTableInDb` and `…SchemaInDb`, `createTempTable`,
`dropTempTable`, `loadCsvToDbTable`) and a `from()`'s inline seeds are Pure platform functions. The query door
refuses them by a door rule (`QueryDoor.TestOnly`). Today the test runner writes their DDL and DML: 21
`RelationalDataType` constructors to map a typed `^BigInt()` to a column type, `setup.Ddl`, `SqlDdl`, `LoadCsv`,
and `SqlDialect.script`, `scriptAbort`, `csvLoad` and `raw`.
- **If they are product functions**, plan them on the core's program road, with the kinds still the extension:
  ```java
  public static List<ExecutionPlan.Node> EffectPlans.plan(TypedNativeCall effect, ProgramState program);
  public static List<ExecutionPlan.Node> SeedPlans.plan(TypedSpec statement, ProgramState program);
  ```
  About 79 members become about 4.
- **If they are test-only**, keep them in the runner with two narrow core entries:
  `StoreCompiler.declaredType(TypedNewInstance)`, which removes the 21 constructors, and the existing DDL records.
  About 79 becomes about 35.

`RefereeCopy`'s rows are compatibility's either way (C1).

**A5, body analysis (16; `TestPlanner`, `ProgramFacts`, `BodyClass`, `ElementConsumption`, `SeededStores`,
`TestKinds`).**
```java
public record StatementFacts(boolean effects, boolean writesStore, boolean callsVerdict, boolean holdsGenerator,
        Set<String> stores) {}
public static StatementFacts StatementEffects.facts(TypedSpec statement, SpecCompiler specs);  // a general analysis
public TypedQuery TypedQuery.inlined();   // G-half by the core, as on every path, instead of new UserCallInliner(...)
```
This also removes `SpecCompiler.<init>`, `compile(TypedFunction)` and `typeQueryBody`, and `CompiledFunction.body`,
from the contract. **Estimate:** 16 become about 4.

**A6, the generator (33; `GeneratedTestData`, its only caller for 31 of them).** The generator is a product feature
(ruled). Give it one entry:
```java
public static GeneratedBody TestDataPlanner.forBody(TypedQuery body, PlanContext ctx); // seed steps, spliced body, expectations
```
`GeneratorSplice`, `lowerTestDataSeed` and `viewFetch` then stay inside. **Estimate:** 33 become about 5.

**A7, let frames (47).** Ruled by the user on 2026-11-30 a follow-up after step 9: the eager let becomes a product
feature and the frame code is **deleted**, not moved. The contract loses all 47.

**A8, probes (21).** `probe/Shadow` calls itself "a PROBE, deleted at step 4" (**read**: its header). It measures the
core's platform tables, so it belongs in the core's own tests or is deleted. `CanonicalDivergence`'s
`Attribution.now` is measurement.

**A9, rebuilding exceptions (20).** `testexecutionplan/Failures` re-raises a recorded failure by calling each
exception's constructor. One factory in `error/` would do:
```java
public static LegendError LegendError.of(ErrorRecord record, LegendCompileException.@Nullable Phase phase);
```
That removes 20 members.

**A10, test words in the core's switchboards (4).** `Diagnostics.judgeDecline`/`judgeSend`/`on` and
`Census.unplannedAssert`. Open the label, as D7 treats labels: the core keeps `Census.incKeyed`, and the keys move to
the test runner's `TestCensus`, as S8's deferral already did for 15 keys.

---

## 4. The proposed real contract

| Part | Packages and entries the test runner uses | Today | Proposed (**estimate**) |
|---|---|---|---|
| 1. Typed code in | `Compiler` (compile, `resolveQuery`, `queryResolved`, `parseQuery`, `executesOn`), `TypedQuery` (+`inlined`), `ModelContext` lookups, the parsed model's functions and stereotypes | 39 | ~37 |
| 2. An assert's meaning | `AssertConditions.meaning` → `AssertMeaning`; `AssertLift.lift` | 41 + 27 (A3) | ~8 |
| 3a. The program road | `PlanMaker.program`, `ProgramKinds`/`ProgramState` (without frames, plus `letKind`), `PlannedStep`, `QueryDoor.Scan`/`TestOnly` | 30 | ~24 |
| 3b. Plan a side, a verdict, a batch | `PlanContext`, `SidePlanner.side`, `SidePlanner.verdict`, `fused` (optional) | 14 + 84 (A2) + 195 (A1) | ~12 (way a) / ~160 (way b: the MIR public) |
| 3c. Effects, seeds, generator | `EffectPlans.plan`, `SeedPlans.plan`, `TestDataPlanner.forBody` | 79 + 33 | ~9 (product) / ~40 (test-only) |
| 4. The plan as data | `executionplan.*`, `PlanJson` (one write and one read) | 70 | ~50 |
| 5. The run | `ProgramRunner` and its callback, sessions, `PlanRunner.Rows`, `result.ResultSink`/`Output`, `RunScope`, the label's type; savepoints planned into the plan | 58 | ~48 |
| 6. Shared words | `error.*` (+`LegendError.of`), `values.*`, the catalogue, the typed tree read, model facts | 62+20 + 129 + 30 + 83 | ~60 + ~60 + ~25 + ~30 |
| Gone | frames (deleted), probes, census words, the compatibility rows (to the harness) | 47 + 21 + 4 + 21 | 0 |
| Not core | `json`, `base` | 22 (+10 counted above) | out of the count |

**Total: about 360 of the 1,125 core members (about a third) with way (a) and effects as product. About 520 if the
MIR stays public (way b). About 400 if effects stay test-only.** These are estimates. The way to check them is to
build the entries and run the probe again, with `com.legend.compat` added to its callers.

The guard that would hold it:
- take `testplan` out of `ArchitectureTest.plannersPackage`;
- list the remaining planner and lowering rows in `SYSTEM_PLANNER_ENTRIES`;
- give the plan's section 3 count 9 a guard of its own, the probe's list pinned and shrink-only, as the plan intends.

---

## 5. Decisions for the user

1. **Where is the verdict statement written: SQL by the test runner, or a query planned by the core?** The ruling of
   2026-11-30 (PROGRESS: "planning and batching the verdict statement ... moves to the test runner") makes the closed
   MIR part of the contract: 144 `sql` members and 48 lowering helpers. The tenet's wording ("planned and computed
   like any query") points to the core planning a product-shaped verdict row (way a). This is the biggest lever:
   about 195 members.
2. **Batching:** does the fused statement (`VerdictBatch`: N verdicts as one `UNION ALL`; `HostSideBatch`: one
   assert's sides in one statement) stay a test-runner optimisation (needs the MIR), become a general planner
   feature ("read N typed reads as one statement", which the lean-SQL work could use too), or go (more round trips)?
3. **Are the database effects and inline seeds product functions planned on the core's program road, or test-only?**
   They are about 79 members either way of building it.
4. **The assert's meaning as one entry.** D7 ruled "one public entry". Today it is 41 members plus 27 equality-rule
   predicates. Should `AssertConditions.meaning(...)`, returning a family, be built, and the builders made private?
5. **`ScanOrder` and `JsonKeyOrder`.** These are test-only rewrites of a lowered side: they impose an order the query
   did not define, and sort JSON keys. Do they survive the strict equality rule (an unordered `==` is a compile
   error; `hasSameElements`), or are they deleted? If only legend-engine's tests need the order, they are
   compatibility's.
6. **`PlanEnv` as an opaque `PlanContext`**, or the 14-component record accepted as the contract.
7. **The let frames' deletion** (already ruled a follow-up): does it come before or with this cleanup? 47 members.
8. **The compatibility-serving classes still in `test-runner/`** (`EngineTextPlanning`, `EngineTextGates`,
   `EngineTestText`, `TextCollector`, `TextAsk`, `TextPlanned`, `RefereeCopy`): move them to
   `compatibility/test-harness`? And should the upstream-text natives in a test body (`UpstreamPlans`, asked as a
   facet during planning) be rewritten at the compatibility door instead, by the switch rule?
9. **Count 9's definition:**
   - add `com.legend.compat` to the probe's callers (about 164 more member names; about 1,290 in all);
   - drop `json` and `base`, which are not the core;
   - pin the list in a guard;
   - move `testplan` outside the planners' wall so the rule sees it (section 0).
10. **Small ones:** delete `probe/Shadow`, or move it into the core's own tests; one factory for raising a recorded
    error (`LegendError.of`); one entry for the generator; open the census's test keys.

---

## 6. What was verified and what was not

**Read:**
- the probe's source and its caller set;
- `ArchitectureTest.plannersPackage`; `SystemArchitectureTest.SYSTEM_PLANNER_ENTRIES`;
- `planner/ProgramKinds`, `ProgramState` (head), `SidePlanner`, `PlanEnv` (head), `QueryDoor.TestOnly`,
  `UpstreamPlans` (head), `LetPlanner`'s public members and its use in `PlanMaker`;
- `compiler/spec/AssertConditions`' public members and `assertAsPredicate`, `AssertMessages` (head);
- the heads of `testplan/VerdictSql`, `DatabaseJudge`, `TestKinds`, `BodyDriver`, `EffectPlanner`, `CanonWrapSql`,
  `VerdictBatch`, `HostSideBatch`, `FrameCtePlanner`, `JudgePlans`, `GeneratedTestData`, `ScanOrder`,
  `JsonKeyOrder`, `RefereeCopy`, `EngineTextGates`, `HostSides`, and `probe/Shadow`;
- the step-9 plan's sections 0a.3 to 0c.7, 1.3, 1.6, 2, 3 and its PROGRESS block; AGENTS.md's tenets.

**Counted:** every number in section 2 and the table in section 3. The rules that sort them are in `classify.py`, and
a few borderline members are a judgment, for example `SqlQuery.outputs` put in A1 and `SqlDialect` savepoints in G5.

**Measured approximately:** compatibility's reach (`javap` over built jars, matched by name).

**Not verified:**
- every estimate in section 4;
- that the proposed entries can carry what each caller needs;
- whether `ScanOrder`'s case still arises;
- the two commits `wt-s10` gained after the probe.

---

## Appendix A: every class of the 248, with its member count and clusters

Cluster codes as in section 2. "Type only" means the class is depended on with no member called (an `instanceof`, a
parameter, an implemented interface).

| Class (under com.legend) | Members | Clusters | Callers (simple names) |
|---|---|---|---|
| `Compiler` | 5 | G1 5 | BodyDriver GeneratedTestData PureTestRunner TestPlanner |
| `TypedQuery` | 7 | G1 7 | AssertBranch BodyClass BodyDriver BodyKinds DatabaseAsserts GeneratedTestData HostAsserts TestDoor TestKind... |
| `base.Attribution` | 1 | A8 1 | CanonicalDivergence Shadow |
| `base.DataSize` | 5 | A4 5 | TestKinds |
| `base.Nullable` | 0 (type only) | D5 (annotation) | |
| `base.RunScope` | 5 | G5 5 | IsolatedRun TestPlanner TestRunner |
| `builtin.Comparisons` | 1 | D4 1 | AssertVerdicts BodyClass |
| `builtin.DecisionProbe` | 0 (type only) | A8 (implemented by probe.Shadow) | |
| `builtin.NativeFn` | 58 | D4 58 | AssertErrorRoots AssertVerdicts BodyClass BodyDriver BodyKinds DatabaseJudge EffectPlanner ElementConsumpti... |
| `builtin.Pure` | 5 | A8 2, D4 3 | AssertVerdicts EffectPlanner Shadow |
| `builtin.Subsumed` | 1 | D4 1 | ElementConsumption SeededStores |
| `builtin.SystemMetamodel` | 2 | D4 2 | BodyClass |
| `compiler.element.EqualityKeys` | 11 | D1 11 | AssertVerdicts CanonWrapSql DatabaseJudge HostJudge JudgmentFacts SideWrap |
| `compiler.element.ModelContext` | 12 | G1 12 | AssertVerdicts BodyClass DatabaseJudge EffectPlanner ElementConsumption HostJudge JudgmentFacts SeedSqlForm... |
| `compiler.element.Property` | 2 | D1 2 | JudgmentFacts |
| `compiler.element.StoreCompiler` | 1 | A4 1 | EffectPlanner |
| `compiler.element.Temporal` | 1 | A5 1 | BodyClass |
| `compiler.element.TypedClass` | 2 | D1 2 | JudgmentFacts |
| `compiler.element.TypedEnum` | 1 | D1 1 | JudgmentFacts |
| `compiler.element.TypedFunction` | 4 | D1 4 | AssertErrorRoots AssertVerdicts BodyClass BodyDriver BodyKinds ConnectionLets DatabaseAsserts EffectPlanner... |
| `compiler.element.TypedParameter` | 1 | D1 1 | ElementConsumption |
| `compiler.element.type.ExprType` | 3 | D2 3 | AssertVerdicts BodyClass BodyDriver CanonWrapSql DatabaseJudge ElementConsumption FrameCtePlanner HostJudge... |
| `compiler.element.type.Multiplicity` | 10 | D2 10 | AssertVerdicts CanonWrapSql DatabaseJudge HostSideBatching JudgePlans VerdictSql |
| `compiler.element.type.PlatformTypes` | 11 | D2 11 | AssertVerdicts BodyClass CanonWrapSql DatabaseJudge FrameCtePlanner HostJudge JudgePlans JudgmentFacts Verd... |
| `compiler.element.type.Type` | 30 | A1 1, D2 29 | AssertVerdicts BodyClass BodyDriver CanonWrapSql DatabaseJudge EffectPlanner ElementConsumption FrameCtePla... |
| `compiler.spec.AssertConditions` | 36 | G2 36 | AssertVerdicts DatabaseAsserts DatabaseJudge HostJudge |
| `compiler.spec.AssertLift` | 1 | G2 1 | TestPlanner |
| `compiler.spec.AssertMessages` | 4 | G2 4 | AssertBranch AssertVerdicts BodyDriver |
| `compiler.spec.CompiledFunction` | 1 | A5 1 | BodyClass BodyDriver ElementConsumption SeededStores |
| `compiler.spec.CrossTypeComparisons` | 1 | A3 1 | TestPlanner |
| `compiler.spec.CrossTypeRule` | 1 | A5 1 | ProgramFacts |
| `compiler.spec.EqualityClasses` | 1 | A3 1 | DatabaseJudge |
| `compiler.spec.ExecuteChainAssembly` | 1 | A3 1 | AssertVerdicts |
| `compiler.spec.GeneratorSplice` | 8 | A6 8 | GeneratedTestData |
| `compiler.spec.NativeDispatch` | 1 | A5 1 | BodyDriver |
| `compiler.spec.OrderView` | 3 | A3 3 | AssertVerdicts DatabaseJudge HostJudge |
| `compiler.spec.OrderedAsserts` | 3 | A3 3 | BodyDriver TestPlanner |
| `compiler.spec.ResultEnvelopeSplice` | 5 | A7 5 | BodyClass BodyDriver FrameCtePlanner |
| `compiler.spec.SpecCompiler` | 4 | A5 3, G1 1 | AssertVerdicts BodyClass BodyDriver DatabaseJudge ElementConsumption HostJudge ProgramFacts SeededStores |
| `compiler.spec.StatementEffects` | 6 | A3 1, A5 5 | AssertErrorRoots AssertVerdicts BodyClass BodyDriver BodyKinds DatabaseAsserts ProgramFacts TestKinds |
| `compiler.spec.UserCallInliner` | 6 | A3 2, A5 4 | AssertVerdicts Seeds TestKinds |
| `compiler.spec.typed.Calls` | 3 | D2 3 | AssertVerdicts DatabaseJudge HostAsserts HostJudge RelationCountAsserts |
| `compiler.spec.typed.ExecutionContext` | 8 | C1 1, D2 7 | EffectPlanner EngineTextPlanning ProgramFacts Seeds |
| `compiler.spec.typed.FreeVars` | 1 | D2 1 | BodyClass TestKinds |
| `compiler.spec.typed.Lets` | 3 | D2 3 | AssertVerdicts BodyClass BodyDriver DatabaseAsserts EffectPlanner HostAsserts HostJudge ProgramFacts Seeds |
| `compiler.spec.typed.Literals` | 4 | D2 4 | AssertErrorNative BodyClass BodyDriver DatabaseJudge Seeds TestKinds |
| `compiler.spec.typed.StoreElementIdentity` | 4 | A4 4 | EffectPlanner |
| `compiler.spec.typed.TypedCBoolean` | 1 | D2 1 | AssertBranch BodyDriver DatabaseJudge HostJudge LiteralFold |
| `compiler.spec.typed.TypedCFloat` | 1 | D2 1 | HostJudge |
| `compiler.spec.typed.TypedCInteger` | 1 | D2 1 | AssertErrorNative AssertVerdicts EffectPlanner HostJudge |
| `compiler.spec.typed.TypedCString` | 1 | D2 1 | AssertErrorNative AssertVerdicts EffectPlanner HostJudge LiteralFold SeedSqlForms |
| `compiler.spec.typed.TypedCast` | 1 | D2 1 | HostJudge |
| `compiler.spec.typed.TypedCatalogGrid` | 0 (type only) | D2 (typed node type: instanceof / parameter only) | |
| `compiler.spec.typed.TypedCollection` | 1 | D2 1 | AssertBranch AssertErrorNative AssertVerdicts EffectPlanner SeedSqlForms Seeds |
| `compiler.spec.typed.TypedCopyInstance` | 0 (type only) | D2 (typed node type: instanceof / parameter only) | |
| `compiler.spec.typed.TypedCsvCensus` | 2 | A6 2 | GeneratedTestData |
| `compiler.spec.typed.TypedDistinct` | 0 (type only) | D2 (typed node type: instanceof / parameter only) | |
| `compiler.spec.typed.TypedDrop` | 1 | D2 1 | AssertVerdicts |
| `compiler.spec.typed.TypedFilter` | 0 (type only) | D2 (typed node type: instanceof / parameter only) | |
| `compiler.spec.typed.TypedFrom` | 5 | D2 5 | BodyClass BodyDriver ElementConsumption FrameCtePlanner ProgramFacts Seeds TestKinds |
| `compiler.spec.typed.TypedGetAll` | 1 | D2 1 | BodyClass |
| `compiler.spec.typed.TypedGraphFetch` | 0 (type only) | D2 (typed node type: instanceof / parameter only) | |
| `compiler.spec.typed.TypedIf` | 3 | D2 3 | AssertBranch |
| `compiler.spec.typed.TypedJsonAccess` | 0 (type only) | D2 (typed node type: instanceof / parameter only) | |
| `compiler.spec.typed.TypedJsonResult` | 0 (type only) | D2 (typed node type: instanceof / parameter only) | |
| `compiler.spec.typed.TypedLambda` | 2 | D2 2 | AssertErrorNative AssertErrorRoots AssertVerdicts BodyClass HostAsserts HostJudge Seeds TestKinds |
| `compiler.spec.typed.TypedLet` | 3 | D2 3 | AssertVerdicts BodyClass BodyKinds ConnectionLets DatabaseAsserts ElementConsumption GeneratedTestData Host... |
| `compiler.spec.typed.TypedLimit` | 1 | D2 1 | AssertVerdicts |
| `compiler.spec.typed.TypedMap` | 2 | D2 2 | AssertVerdicts Seeds TestKinds |
| `compiler.spec.typed.TypedNativeCall` | 3 | D2 3 | AssertErrorNative AssertErrorRoots AssertVerdicts BodyClass BodyDriver BodyKinds ConnectionLets DatabaseAss... |
| `compiler.spec.typed.TypedNavigate` | 0 (type only) | D2 (typed node type: instanceof / parameter only) | |
| `compiler.spec.typed.TypedNewInstance` | 2 | D2 2 | AssertVerdicts EffectPlanner |
| `compiler.spec.typed.TypedPackageableRef` | 2 | D2 2 | AssertVerdicts BodyClass EffectPlanner GeneratedTestData SeedSqlForms SeededStores Seeds |
| `compiler.spec.typed.TypedPlannedValue` | 0 (type only) | D2 (typed node type: instanceof / parameter only) | |
| `compiler.spec.typed.TypedPrinted` | 4 | D2 4 | JudgePlans |
| `compiler.spec.typed.TypedProject` | 0 (type only) | D2 (typed node type: instanceof / parameter only) | |
| `compiler.spec.typed.TypedPropertyAccess` | 2 | D2 2 | AssertVerdicts BodyClass BodyDriver GeneratedTestData HostJudge |
| `compiler.spec.typed.TypedRawSqlRelation` | 0 (type only) | D2 (typed node type: instanceof / parameter only) | |
| `compiler.spec.typed.TypedRename` | 0 (type only) | D2 (typed node type: instanceof / parameter only) | |
| `compiler.spec.typed.TypedSelect` | 0 (type only) | D2 (typed node type: instanceof / parameter only) | |
| `compiler.spec.typed.TypedSerialize` | 0 (type only) | D2 (typed node type: instanceof / parameter only) | |
| `compiler.spec.typed.TypedSerializeGraph` | 0 (type only) | D2 (typed node type: instanceof / parameter only) | |
| `compiler.spec.typed.TypedSlice` | 1 | D2 1 | AssertVerdicts |
| `compiler.spec.typed.TypedSort` | 0 (type only) | D2 (typed node type: instanceof / parameter only) | |
| `compiler.spec.typed.TypedSortBy` | 0 (type only) | D2 (typed node type: instanceof / parameter only) | |
| `compiler.spec.typed.TypedSpec` | 4 | D2 4 | AssertVerdicts BodyClass BodyDriver ConnectionLets DatabaseJudge EffectPlanner ElementConsumption FrameCteP... |
| `compiler.spec.typed.TypedTableReference` | 1 | D2 1 | BodyClass |
| `compiler.spec.typed.TypedTestDataGen` | 3 | A6 2, D2 1 | BodyClass GeneratedTestData |
| `compiler.spec.typed.TypedTypeRef` | 1 | D2 1 | AssertVerdicts |
| `compiler.spec.typed.TypedUserCall` | 2 | D2 2 | AssertVerdicts BodyClass BodyDriver ConnectionLets DatabaseAsserts ElementConsumption JudgePlans SeededStores |
| `compiler.spec.typed.TypedVariable` | 1 | D2 1 | AssertVerdicts BodyClass BodyKinds ConnectionLets ElementConsumption GeneratedTestData HostJudge SeededStor... |
| `compiler.spec.typed.VariantEquality` | 5 | A3 5 | HostSides JudgmentFacts |
| `database.Databases` | 1 | A4 1 | EffectPlanner RefereeCopy |
| `database.PlanStyle` | 5 | C1 1, C2 1, G5 3 | BodyDriver EngineTextGates ExecuteOptions SeedSqlForms Seeds TestDoor TestPlanner |
| `database.Target` | 3 | G5 3 | BodyDriver JudgePlans TestPlanner |
| `diagnostics.Census` | 1 | A10 1 | AssertVerdicts HostAsserts |
| `diagnostics.Diagnostics` | 3 | A10 3 | AssertVerdicts DatabaseAsserts HostAsserts RootLoops TestPlanner VerdictCensus |
| `error.AssertFailed` | 5 | A9 1, G6 4 | AssertErrorRuns AssertRecords AssertRuns DatabaseJudge DatabaseVerdicts Failures HostJudgments IsolatedRun ... |
| `error.AssertKind` | 29 | G6 29 | AssertRecords AssertVerdicts DatabaseJudge HostJson HostJudgments LiteWords RootLoops |
| `error.CompileKind` | 3 | G6 3 | Failures HostJson |
| `error.DataError` | 5 | A9 2, G6 3 | Failures TestKinds TestRun |
| `error.ErrorCode` | 2 | G6 2 | Failure HostJson HostJudgment |
| `error.ErrorKind` | 2 | G6 2 | HostJson |
| `error.ErrorRecord` | 10 | G6 10 | AssertRecords Failure Failures HostJson HostJudgment RootLoop |
| `error.FrameKind` | 2 | G6 2 | AssertRecords HostJson |
| `error.IslandSyntaxException` | 2 | A9 2 | Failures |
| `error.LegendCompileException` | 5 | A9 2, G6 3 | Failures HostJson RelationCountAsserts |
| `error.LegendError` | 1 | A9 1 | Failures |
| `error.MappingResolutionException` | 2 | A9 2 | Failures |
| `error.ModelException` | 3 | A9 2, G6 1 | Failures RelationCountAsserts |
| `error.NotImplementedException` | 1 | G6 1 | AssertErrorNative AssertErrorRuns AssertVerdicts BodyDriver DatabaseJudge EffectPlanner Failures GeneratedT... |
| `error.RawSqlRefusal` | 1 | A9 1 | Failures |
| `error.RecordedAsAFailedAssert` | 0 (type only) | G6 | |
| `error.ResolutionException` | 2 | A9 2 | Failures |
| `error.SchemaInvariantException` | 2 | A9 2 | Failures |
| `error.TypeInferenceException` | 2 | A9 2 | Failures |
| `error.WalledBodyException` | 1 | A9 1 | Failures |
| `exec.PlanParameters` | 2 | G5 2 | TestRun |
| `exec.PlanRunner` | 4 | G5 4 | RootLoops SideShapes TestRun TestRunner |
| `exec.PlanSessions` | 2 | G5 2 | TestRunner |
| `exec.ProgramRunner` | 8 | G5 8 | TestRun |
| `exec.RaisedErrors` | 2 | G5 2 | AssertErrorRuns TestRun |
| `exec.SessionSource` | 2 | G5 2 | IsolatedRun TestRunner |
| `exec.Sessions` | 1 | G5 1 | IsolatedRun PureTestRunner TestRunner |
| `exec.StatementOrigin` | 4 | G5 4 | TestExecution TestRun TestRunner |
| `exec.SystemDatabase` | 3 | G5 3 | TestRunner |
| `exec.WireTypes` | 1 | A2 1 | SideShapes |
| `executionplan.ColumnFacts` | 1 | A2 1 | JudgePlans |
| `executionplan.DataRef` | 8 | A4 8 | EffectPlanner TestKinds |
| `executionplan.DataStores` | 3 | A4 2, D3 1 | ExecuteOptions TestDoor TestKinds |
| `executionplan.DatabaseType` | 0 (type only) | D3 | |
| `executionplan.ExecutionPlan` | 55 | D3 55 | BodyDriver DatabaseAsserts DatabaseJudge EffectPlanner HostAsserts HostJson HostSideBatching HostSides Judg... |
| `executionplan.Operand` | 1 | D3 1 | SizeRefusal |
| `executionplan.PlanJson` | 11 | D3 11 | TestPlanJson |
| `executionplan.PlannedSql` | 1 | D3 1 | TestPlan |
| `json.Json` | 22 | D5 22 | HostJson JudgeJson SideShapes TestPlanJson |
| `lowering.CanonicalRenderSql` | 10 | A1 10 | CanonWrapSql |
| `lowering.CollectionRelations` | 1 | A1 1 | VerdictSql |
| `lowering.EqForm` | 4 | A3 4 | AssertVerdicts DatabaseJudge HostJudge |
| `lowering.EqSame` | 1 | A3 1 | AssertVerdicts DatabaseJudge |
| `lowering.EqTagged` | 1 | A3 1 | DatabaseJudge |
| `lowering.KeyedPivot` | 1 | A2 1 | JudgePlans |
| `lowering.LiteralSpelling` | 3 | A1 1, C1 2 | CanonWrapSql EngineTextPlanning |
| `lowering.PlatformRegistrations` | 1 | A8 1 | Shadow |
| `lowering.SideEqualities` | 38 | A1 31, A3 3, G4 4 | DatabaseJudge JudgmentFacts VerdictSql |
| `lowering.SideOrdinal` | 3 | A1 3 | CanonWrapSql HostSideBatch VerdictSql |
| `lowering.TaggedLists` | 1 | A1 1 | VerdictSql |
| `lowering.TypedRows` | 4 | A2 4 | HostSideBatching JudgePlans |
| `lowering.ValueCollections` | 1 | A1 1 | VerdictSql |
| `model.ConnectionDefinition` | 1 | C1 1 | RefereeCopy |
| `model.DatabaseDefinition` | 3 | A4 3 | EffectPlanner |
| `model.EnumerationMapping` | 5 | D1 5 | JudgmentFacts |
| `model.Function` | 0 (type only) | A8 (probe.Shadow) | |
| `model.FunctionDefinition` | 4 | G1 4 | PureTestRunner PureTests |
| `model.FunctionId` | 2 | A8 2 | Shadow |
| `model.ImportScope` | 2 | G1 2 | PureTestRunner PureTests |
| `model.MappingDefinition` | 2 | D1 2 | AssertVerdicts BodyClass |
| `model.NativeFunctionDefinition` | 1 | D1 1 | AssertVerdicts Shadow |
| `model.PackageableElement` | 1 | G1 1 | PureTests |
| `model.ParsedModel` | 3 | G1 3 | PureTests |
| `model.RelationalDataType` | 21 | A4 21 | EffectPlanner |
| `model.RuntimeDefinition` | 1 | A4 1 | Seeds |
| `model.StereotypeApplication` | 2 | G1 2 | PureTests |
| `plan.EnumMappings` | 1 | D1 1 | JudgmentFacts |
| `plan.PlanColumns` | 2 | A2 2 | JudgePlans |
| `plan.PlanRows` | 1 | A7 1 | BodyDriver |
| `plan.ResultShape` | 8 | D4 8 | AssertVerdicts DatabaseJudge JudgePlans SideWrap |
| `planner.BodyPlanner` | 9 | A2 4, A6 1, A7 4 | BodyClass BodyDriver BodyKinds ElementConsumption FrameCtePlanner GeneratedTestData TestKinds |
| `planner.ConnectionPlans` | 3 | A2 3 | BodyDriver JudgePlans |
| `planner.DataSources` | 1 | A2 1 | BodyDriver |
| `planner.FramePlanner` | 15 | A7 15 | BodyClass BodyDriver BodyKinds FrameCtePlanner TestKinds |
| `planner.LetPlanner` | 12 | A2 11, A7 1 | BodyClass BodyKinds DatabaseAsserts HostAsserts TestKinds TestPlanner |
| `planner.LoadPlanner` | 3 | A4 3 | TestKinds |
| `planner.PlanAllocations` | 3 | A7 3 | BodyDriver DatabaseAsserts HostAsserts TestKinds |
| `planner.PlanEnv` | 24 | A2 18, A6 1, A7 4, C1 1 | BodyDriver DatabaseAsserts EffectPlanner EngineTextGates EngineTextPlanning GeneratedTestData JudgePlans Se... |
| `planner.PlanMaker` | 11 | A2 8, G3 3 | DatabaseAsserts HostAsserts JudgePlans TestDoor TestKinds TestPlanner |
| `planner.PlanTextRoutines` | 1 | A2 1 | BodyDriver |
| `planner.PlannedStep` | 3 | A7 1, G3 2 | TestDoor |
| `planner.Prepared` | 9 | A2 9 | BodyDriver TestKinds |
| `planner.ProductStatements` | 10 | A2 8, A6 2 | BodyClass GeneratedTestData LiteralFold Seeds TestKinds |
| `planner.ProgramFrames` | 6 | A7 6 | TestKinds |
| `planner.ProgramKinds` | 0 (type only) | G3 (implemented by testplan.TestKinds) | |
| `planner.ProgramState` | 13 | A7 2, G3 11 | TestKinds |
| `planner.QueryDoor` | 15 | A2 1, G3 14 | AssertBranch AssertErrorRoots BodyClass BodyKinds DatabaseAsserts HostAsserts TestKinds |
| `planner.SidePlanner` | 10 | G4 10 | BodyDriver DatabaseAsserts DatabaseJudge |
| `planner.SystemCatalog` | 1 | A2 1 | BodyDriver |
| `planner.SystemRoutes` | 2 | A2 2 | BodyDriver |
| `planner.Targets` | 1 | A2 1 | JudgePlans |
| `planner.UpstreamPlans` | 4 | C2 4 | BodyDriver SeedSqlForms Seeds |
| `platform.CoreFn` | 1 | A8 1 | Shadow |
| `platform.DeclarationTable` | 3 | A8 3 | Shadow |
| `platform.Feature` | 0 (type only) | A2 (PlanEnv argument) | |
| `platform.Implementation` | 8 | A8 8 | Shadow |
| `platform.ImplementationTable` | 2 | A8 2 | Shadow |
| `platform.PlanOption` | 0 (type only) | A2 (PlanEnv argument) | |
| `platform.Registrations` | 1 | A8 1 | Shadow |
| `protocol.spec.AppliedFunction` | 1 | G1 1 | PureTestRunner |
| `protocol.spec.AppliedProperty` | 2 | D2 2 | GeneratedTestData |
| `protocol.spec.CBoolean` | 1 | G1 1 | PureTestRunner |
| `protocol.spec.EnumValue` | 2 | D2 2 | GeneratedTestData |
| `protocol.spec.LambdaFunction` | 2 | D2 2 | BodyDriver |
| `protocol.spec.PackageableElementPtr` | 1 | D2 1 | GeneratedTestData |
| `protocol.spec.PureCollection` | 1 | D2 1 | GeneratedTestData |
| `protocol.spec.ValueSpecification` | 1 | D2 1 | GeneratedTestData |
| `protocol.spec.Variable` | 1 | D2 1 | GeneratedTestData |
| `resolver.ChainNormalizer` | 1 | A3 1 | DatabaseJudge HostJudge |
| `resolver.StagedRows` | 3 | A2 3 | BodyDriver DatabaseAsserts HostAsserts |
| `resolver.StampedCode` | 1 | A7 1 | FrameCtePlanner |
| `resolver.StoreResolver` | 1 | A7 1 | FrameCtePlanner |
| `result.Batch` | 1 | G5 1 | SideShapes |
| `result.Batcher` | 4 | G5 4 | SideShapes |
| `result.CellText` | 1 | G5 1 | LiteWords |
| `result.Output` | 2 | G5 2 | SideShapes TestRunner |
| `result.RaiseWords` | 1 | G5 1 | SizeRefusal |
| `result.ResultSink` | 6 | G5 6 | SideShapes TestRunner |
| `setup.CsvSeed` | 12 | A4 9, C1 3 | EffectPlanner GeneratedTestData RefereeCopy SeedSqlForms Seeds TestKinds |
| `setup.Ddl` | 4 | A4 4 | EffectPlanner |
| `setup.LoadSteps` | 10 | A4 5, C1 5 | EffectPlanner RefereeCopy TestDoor TestKinds |
| `setup.RowLoad` | 2 | C1 2 | RefereeCopy |
| `sql.AliasPrefix` | 2 | A1 2 | HostSideBatch VerdictBatch |
| `sql.DialectCapability` | 2 | A4 1, G6 1 | EffectPlanner Failures |
| `sql.FrameCtes` | 2 | A7 2 | JudgePlans VerdictBatch VerdictSql |
| `sql.Json` | 2 | D4 2 | AssertRuns HostJudgments JudgeJson LiteWords Verdicts |
| `sql.NameQuoting` | 1 | A1 1 | EffectPlanner VerdictSql |
| `sql.OutputCol` | 6 | A1 6 | CanonWrapSql DatabaseJudge HostSideBatch HostSideBatching JudgePlans VerdictSql |
| `sql.RaiseKind` | 1 | G6 1 | SizeRefusal |
| `sql.RawSql` | 2 | A4 2 | EffectPlanner RefereeCopy TestKinds |
| `sql.SqlAgg` | 6 | A1 6 | HostSideBatch VerdictSql |
| `sql.SqlDdl` | 3 | A4 3 | EffectPlanner |
| `sql.SqlDml` | 1 | A4 1 | EffectPlanner |
| `sql.SqlExpr` | 39 | A1 38, A7 1 | CanonWrapSql FrameCtePlanner HostSideBatch JsonKeyOrder ScanOrder VerdictBatch VerdictSql |
| `sql.SqlFn` | 20 | A1 20 | CanonWrapSql JsonKeyOrder VerdictSql |
| `sql.SqlQuery` | 3 | A1 3 | AssertVerdicts CanonWrapSql DatabaseJudge FrameCtePlanner HostSideBatch HostSideBatching JudgePlans SideWra... |
| `sql.SqlRewriter` | 1 | A1 1 | HostSideBatch JsonKeyOrder VerdictBatch VerdictSql |
| `sql.SqlSelect` | 20 | A1 20 | BodyDriver CanonWrapSql FrameCtePlanner HostSideBatch ScanOrder VerdictSql |
| `sql.SqlSource` | 21 | A1 20, D3 1 | BodyDriver CanonWrapSql FrameCtePlanner HostSideBatch ScanOrder SideShapes VerdictSql |
| `sql.SqlType` | 15 | A1 15 | CanonWrapSql DatabaseJudge HostSideBatch VerdictSql |
| `sql.SqlTyping` | 1 | A1 1 | VerdictSql |
| `sql.SqlUnion` | 2 | A1 2 | HostSideBatch VerdictSql |
| `sql.SqlWith` | 9 | A1 9 | HostSideBatch VerdictSql |
| `sql.dialect.RenderedStatement` | 1 | A2 1 | JudgePlans |
| `sql.dialect.SharedRelationsInPlace` | 2 | A2 2 | BodyDriver |
| `sql.dialect.SqlDialect` | 13 | A1 2, A2 1, A4 5, A6 1, G5 4 | DatabaseJudge EffectPlanner GeneratedTestData HostAsserts JudgePlans TestKinds |
| `testdatagen.LitePrinting` | 1 | A6 1 | TestPlanner |
| `testdatagen.TestDataCensus` | 1 | A6 1 | GeneratedTestData |
| `testdatagen.TestDataGenerationNatives` | 1 | A6 1 | GeneratedTestData |
| `testdatagen.TestDataPlanner` | 13 | A6 13 | GeneratedTestData |
| `values.PureDateLiteral` | 8 | D4 8 | CanonicalForm Equality LiteHostForms LiteWords SideShapes TdsCompare |

