# Count 5, explained: the 769 TEST-REACHED units, classified (2026-11-30)

Read-only research. What it covers:
- The probe's output at `b014747715`, read from
  `/tmp/claude-0/-home-user-legend-lite/52c06053-551e-5340-b9f4-8383e2213504/scratchpad/probe/result/`.
- The code read at the same commit in the clean checkout `/home/user/legend-lite`, whose HEAD is the same as
  `/home/user/wt-s10`'s. wt-s10 has uncommitted work in progress; see section 7.

Nothing was built and nothing was edited. The probe was not re-run, because a Bazel run was using the container's
memory. Every classification below was checked by reading the callers in `core/`, `test-runner/`, `compatibility/`,
`wasm/`, `native/` and `warehouse/`. A unit marked "not verified" was only read, not run.

Working files (all in the scratchpad):
- `c5/unit-categories.tsv`: every one of the 769 units with its category.
- `c5/per-class.tsv`: the 105 classes, each with its counts by category.
- `c5/classify.py`: the rules that sort the units.
- `c5/callers.tsv`: a caller index built from names. It is noisy for common names.

## 1. The short answer

Count 5 measures reachability. It does not subtract rulings. The plan's own finish for it is "0, **or ruled contract
by the user, each by name** (D7)", and no contract list exists yet. So everything the user has ruled product but no
shipped door calls still counts:
- the asserts (the tenet of 2026-11-30);
- exec's one walker's callback (D6);
- running a legend-engine project's tests (D12);
- the test-data generator's in-body half (D10).

On top of those, count 5 holds four other kinds of unit:
- the planning of every statement kind the query door refuses as "a test's" (`planner/QueryDoor.TestOnly`: effects,
  inline and runtime seeds, the let-bound `execute`, asserts, `assertError`, raw SQL), plus the test body's
  multi-statement program road;
- the compatibility edge's printers from step 8's part A. Since S3/S5 moved their callers (`UpstreamPrints`,
  `PrintedSides`, `UpstreamTestBodies`) to `compatibility/`, nothing shipped calls them;
- the database checker's own comparison paths, which part B deletes;
- a few true leftovers and probe artefacts.

The two follow-ups the user expected come to only 29 units: the frames and the eager let (20), and the SQL-text
asserts' hook (9).

**About 37% of the 769 is record and enum boilerplate.** 286 units are a record's or enum's accessors, constructor,
`equals`, `hashCode` and `toString` (141 are `equals`, `hashCode` or `toString` alone). Another 17 are abstract
interface methods (line 0). In real methods, count 5 is about 480.

| Cat. | What | Units | State |
|---|---|---|---|
| A1 | Asserts: the condition, the message, the lift, the order rule, the side planner and its route, the side lowering entry | 136 | Ruled product (the tenet; D7 "I think this matches"); not yet listed by name |
| A2 | `exec/ProgramRunner`'s callback API, the one walker | 21 | Ruled general (D6) |
| A3 | Core members only legend-engine's service test runner calls | 7 | Ruled product (D12) |
| A4 | The judges' reach into the lowering (the database checker's bound-once comparison, the canon entries, judgment facts) | 67 | Product by D11 in principle. Part B (B2, B5) and C delete or fold most of it |
| B | The test-data generator's in-body half | 184 | Ruled product, stays in core (D10). The shipped routes do not reach this half |
| C1 | Frames and the eager let | 20 | Ruled follow-up |
| C2 | The SQL-text asserts' hook (`PlanStyle.answers` and friends) | 9 | Ruled follow-up ("B-full") |
| D | Edge units that only the harness, compatibility's test runner or the test runner reach | 169 | Step 8's or the user's call: product presenter or compatibility code |
| E | Test-only code still in core: move or delete | 68 | Work. 20 of it is already in flight in wt-s10 |
| F | Probe artefacts | 3 | Fix the probe |
| G | General members that only the test runner calls: contract candidates | 85 | Needs the user's word (5 of them already ruled by name) |
| | **Total** | **769** | |

Totals by kind:
- Covered by an existing ruling but not yet named: 382 (A1 to A3 164, B 184, C 29, plus 5 rows of G).
- Waiting on a decision: 316 (D 169, A4 67, the other 80 of G).
- Real work: 68 (E).
- Artefacts: 3 (F).

## 2. How count 5 is computed, and what that means for reading it

Read in `Probe.java`.
- **Shipped roots:** the server package (every unit); the hosts' boundary jars (every unit), but **not** classes under
  `com.legend.edge.` (section 3 F has the consequence); the public members of `EdgeServer`, `EngineMount`,
  `StoreWords`, `Compiler`, `TypedQuery`, `HeldModels` and `Execution`; and the service providers.
- **Machinery roots:** **every** code unit of every test-runner class (packages `testplan`, `testexec`,
  `testexecutionplan`, `test`, `probe`, `testdoor`, plus `TestExecution` and `ExecuteOptions`) and of every class in
  `compatibility/test-runner` and `compatibility/test-harness`. That includes their dead code and their synthetic
  classes.
- **The two walks** use rapid type analysis. A TEST-REACHED unit is one the machinery walk reaches and the product walk
  does not.
- **The last column of `unreached-u1.tsv` is the source line number, not a size.** Line 0 marks an abstract method
  or a synthetic member.

Since the rebaseline at `8a2c6641e` (990 units), the probe's own universe has changed under it:
- Files moved out of the core stopped counting: `VerdictSql`, `HostSideBatch`, `CanonRider` and others.
- The asserts were reclassified as product but still count.
- New TEST-REACHED units appeared. At the rebaseline the edge's printers and the test-data plan text were NEITHER
  (`PrintTail` 42, `PrintedRelations` 29, `PureRelationText` 21 and `TestDataFetches` 42 units, all NEITHER, in
  `rebaseline-8a2c6641e/product-unreached.tsv`). Their callers have since moved to `compatibility/`, which the probe
  counts as harness, or into the test runner (`testexec/EdgeHearing`, `testplan/BodyDriver`). So they flipped to
  TEST-REACHED.
- That is why the edge's share went from 81 to 207.

## 3. The categories, class by class

The unit counts are exact (`c5/unit-categories.tsv`). The member lists drop `equals`, `hashCode` and `toString`.

### A. Ruled product, no shipped caller: 164 units (A1 to A3), plus A4's 67

**A1: Asserts, 136 units.** The tenet "Asserts are a product feature, run by the test runner" (AGENTS.md,
2026-11-30). D7: "its members are part of the core's contract with the test runner", as `AssertConditions`' own
header says.

| Class | Units | Members (verified callers) |
|---|---|---|
| `compiler.spec.AssertConditions` | 58 | The whole meaning API, called only by `testplan/{DatabaseJudge,AssertVerdicts,VerdictSql,HostJudge,VerdictArm}` |
| `planner.SidePlanner` | 28 | `prepare`, `staged`, `over`, `overSides`, the records `Bare`, `Routed`, `Unplanned` and `Staged`. Its header says "The product's entry: an assert's sides and its condition are planned through it" |
| `compiler.spec.AssertMessages` | 11 | `split`, `format`, `holds`, `overload`, `baseArity`, `Split` |
| `planner.SystemRoutes` | 10 | `of`, `onCatalog`, `route`, `Route`. Reached through `SidePlanner.prepare` (A1) and through `testplan/BodyDriver`. No product query uses this route for the system store: the product routes through `PlanMaker`'s target |
| `lowering.Lowerer` | 7 | `over`, `overSides`, and the anonymous `Lowerer$1` that `overSides` makes |
| `compiler.spec.OrderedAsserts` | 4 | `refuse`, `rewrite`, `refused`, `AtAssert.apply`: the assert's order rule, from the equality rule |
| `error.AssertFailed` | 4 | Its constructors, `unjudged`, `unjudgedReason` (the last two are the checker's give-ups, which part B5 deletes) |
| `sql.Json` | 3 | `canonical`, `writeCanonical`, `writeString`. The JSON golden's canonical form, ruled Pure's meaning (`assertJsonStringsEqual`) |
| `compiler.spec.AssertLift` | 2 | `lift`, `isAssert` |
| `compiler.spec.ExecuteChainAssembly` | 2 | `narrowSideStamps` and its helper: an assert side's subclass re-stamp (`testplan/AssertVerdicts`; the SQL-text arm calls it too) |
| `compiler.spec.SpecCompiler` | 2 | `comparedAsInAQuery`, `asThisQueryCompares`, called only by `AssertConditions` |
| `compiler.spec.UserCallInliner` | 2 | `forVerdictSource`, `reduceVerdictSource`: a quantified assert's source unroll |
| `error.AssertKind` | 2 | `arity`, `condition` (D7 says `AssertKind` stays as catalogue data) |
| `planner.PlanEnv` | 1 | `writtenIn`, which `SidePlanner.staged` reads |

*Recommendation:* name these units in the contract list (S6's form). Then shrink the list to the "one public entry"
D7 promised. Today `AssertConditions` alone has about 41 public members, and the test runner calls many of them
directly.

**A2: exec's one walker, 21 units** (D6, "as long as it runs single statement"). `exec.ProgramRunner`: `run(...,
Callbacks, ProgramSink, UUID)`, `Callback`, `Work`, `Failed`, `OpenProgram` and `Open` (`read`, `guarded`,
`insideATransaction`), `Savepoint`, `Through.needsAPlan`. The product's sequences go through the walker's other entry,
so only the test runner's callback API is unreached. *Recommendation:* contract, by name.

**A3: D12, a legend-engine project's own tests, 7 units.** All called only by `compat/ServiceTestRunner`:
- `PureModelContext`'s overlay constructor, `withExecutionOverlay` and `findData`;
- `ModelContext.findData`, `ModelBuilder.findData`;
- `ConnectionSpecification.carryingTestData`;
- `EmbeddedDataKinds.name`.

*Recommendation:* contract by name. `findData` is a plain model accessor that the product could just as well use.

**A4: The judges' reach into the lowering and the compiler, 67 units.** Under D11 both judges are product (D3 puts
them in the test runner). But this is the "two codes still" of the equality rule: comparison paths only the checker
uses, which part B and C remove (`remaining-work-2026-11-30.md`).

| Class | Units | Members, and their fate |
|---|---|---|
| `lowering.SideEqualities` | 37 | Members and their callers:<ul><li>`boundOnce`, `boundWithKinds`, `Compared`, `Held`, `Bound`: `testplan/DatabaseJudge`</li><li>`single`, `jsonDocuments`, `kindsOf`, `kindedRows`, `valueCells`, `printed`, `unprintedGrid`, ...: `testplan/VerdictSql`</li><li>`refuseIdentityOnly`: `testplan/JudgmentFacts`</li></ul>B2 deletes `unprinted`, `valueCells` and the `heldAsItsKind` gate. C folds the value half into the clean classes. S10's note says "`boundOnce` stays: the product's comparison", but nothing in the product calls it: **decide** |
| `lowering.EqOverRows` | 9 | The whole class (its header: "a test's assert binds each side once"), reached only through `boundOnce` and `boundWithKinds` |
| `lowering.CanonicalRenderSql` | 7 | `gridEgress`, `declaredDouble`, `slotCanon`, `scalarCanon`, `mapCanon`, `sortedEntries`, `valueAtKey`. The canon pieces `testplan/CanonWrapSql` reads. B2 deletes the wrap; B5 deletes the canon members left dead |
| `compiler.element.EqualityKeys` | 3 | `declaresKeys` (two overloads), `resolve`: `testplan/JudgmentFacts` |
| `compiler.spec.typed.VariantEquality` | 2 | `asItsVariant` (`HostSides`), `sideType` (`JudgmentFacts`) |
| `lowering.EqForm` | 2 | `eitherHoldsAnObject` (DatabaseJudge, HostJudge), and `held(List)` |
| `lowering.SideOrdinal` | 2 | `inBranchOrder`, `unionUnderPassThrough`. The progress block says "step 9 moves now and B2 deletes later" |
| `lowering.TypedRows` | 2 | The dynamic-pivot members (`testplan/JudgePlans`) |
| `lowering.LiteralSpelling` | 1 | `dateTimeLiteralAt` (reached only through the canon) |
| `resolver.ChainNormalizer` | 1 | `identityCondition` (DatabaseJudge, HostJudge) |
| `sql.SqlExpr` | 1 | `raisesItself` (`testplan/VerdictBatch`) |

*Recommendation:* do not name A4 as contract now. Let part B2, B5 and C remove most of it, then rule what is left
(for example `boundOnce`) as the judges' contract or the product's comparison.

### B. The test-data generator: 184 units

**Is there a shipped route?** Yes, for the generator's route half only. `EdgeServer → PureV1Routes → TestDataRoutes`
serves four legend-engine routes:
- `/api/pure/v1/execution/testDataGeneration/{generateSeedData, generateTestData_WithSeed, generateTestData_WithDefaultSeed}`;
- `/api/pure/v1/testData/generation/DONOTUSE_generateTestData`.

It ships in the server (`//core:edge_server`), the WebAssembly engine planner and the native engine. `why.txt` shows
117 units of `TestDataPlanner` reached from `EdgeServer$1#answer`. The routes call one `plan` overload, `seedFacts`,
`seed`, `underMapping` and `upstreamKeyText`.

**What counts:** the half a Pure **test body** reaches. A body may call `generateTestData(...)` and read `$r.sqls` or
`$r.dataCsvString`, call `assertTestData`, call `planToString` over a test-data carrier, or call
`getRelationalCSVDataFromQuery`. The test road plans all of these (`testplan/GeneratedTestData`, `BodyDriver`).

| Class | Units | Members |
|---|---|---|
| `compiler.spec.GeneratorSplice` | 59 | The whole splice: `spliced`, `compared`, `slice`, `reload`, `loads`, `Generator`, `Same`, `Slice` |
| `testdatagen.TestDataPlanner` | 46 | `same`, `Comparison`, `Expected` (`assertTestData`); `slice`, `inline`, `antiJoin`, `counted`; the second `plan` overload (with `Views`); `Planned`'s and `Table`'s accessors |
| `edge.TestDataFetches` | 40 | The whole class: the plan text's fetches, reached only through `EnginePlans$1.generatedTestDataPlan`, which `BodyDriver` asks |
| `setup.CsvSeed` | 9 | `blocks`, `Block`: the parse of `assertTestData`'s expected text (`GeneratedTestData`) |
| `testdatagen.TestDataGenerationNatives` | 9 | The natives as a body calls them |
| `edge.TestDataPlanText` | 6 | legend-engine's `planTestDataGeneration` plan text |
| `testdatagen.TestDataGenerator` | 4 | `MilestoningDates` |
| `compiler.spec.SpecCompiler` | 2 | `viewBody`, `viewRelation` |
| `compiler.spec.typed.TypedCsvCensus` | 2 | `query`, `mappingFqn` |
| `compiler.spec.typed.TypedTestDataGen` | 2 | `flavor`, `params` |
| `compiler.spec.StatementEffects` | 1 | `containsTdgGenerator` |
| `edge.EnginePlans` | 1 | `generatedTestDataPlan` |
| `planner.BodyPlanner` | 1 | `viewFetch` |
| `planner.ProductStatements` | 1 | `lowerTestDataSeed(TypedQuery, String)`, a two-line overload. The route calls the three-argument one |
| `planner.UpstreamPlans` | 1 | `generatedTestDataPlan` |

**What the documents say:**
- Plan section 1.1: the generator is "A product feature (the user, 2026-11-28: 'a product feature to give users
  ability to generate data from real database')", legend-engine's test-data API served by `edge/TestDataRoutes`.
- "Its fifth file, the natives a test body calls, is the generator's too. It stays in `core/` (D10, ruled)."
- Part B's item 3(c) (`remaining-work-2026-11-30.md`) replaces `assertTestData`'s own comparison (`GeneratorSplice`
  and `TestDataPlanner.same`) with the product's `assertSameElements`. That removes about 40 or more of these units.

*Recommendation:* the user decides whether the in-body half (a test calling the generator) belongs to the product
feature. If it does, name it as contract after part B3(c). If it does not, move `GeneratorSplice`'s planning half,
the natives and the plan text to the test runner or compatibility. Two parts must stay in the compiler: the typed
node and the typing of `generateTestData`.

**Not verified:** what a product query that calls `generateTestData(...)` gets. The checker types it and the lowering
has an arm for it; no product door plans the splice.

### C. Frames and the eager let; the two test-only asserts: 29 units

**C1: Frames and the eager let, 20 units.** Ruled 2026-11-30: "okay leave the frame code for now with follow up".

| Class | Units | Members |
|---|---|---|
| `planner.ProgramFrames` | 8 | `let`, `planRows`, `adoptStamp`, `consumed`, `Frame` |
| `planner.FramePlanner` | 4 | `relationRooted`, `bareLowering`, `FrameChain` |
| `planner.LetPlanner` | 4 | `unreadAsStatements` (an unread let runs, the eager let), `doesNoWork`, `badAliasIndex`, `readInSource` |
| `planner.ProgramState` | 1 | `addFrameRun` |
| `resolver.ClassSources`, `resolver.StoreResolver` | 2 | `plainPipeline`, `plainClassPipeline`: `testplan/FrameCtePlanner` |
| `planner.PlanAllocations` | 1 | `registerHandlesIn`: plan handles a let binds, read by asserts. A let feature rather than a frame (borderline, read but not run) |

**C2: The SQL-text asserts' hook, 9 units.** Ruled: "leave them both in for now and do it properly next".
`ASSERT_SAME_SQL` and `ASSERT_EQUALS_DUAL_GOLDEN` are static fields, so they add no code units themselves. What
counts is the hook the SQL-text arm reaches:
- `PlanStyle.answers` and the product style's `answers` (2), and `PureText$1/$2/$3.answers` (3). They were added in
  S7, and their one caller is `testplan/EngineTextGates` asking about the `EngineTestText` facet.
- `PureText.isEdgeStyle` (1) and the three-argument `RuntimeContexts.boundContext` (1): only
  `compat/SqlTextVerdicts` calls them.
- `PlanEnv.withOwnQueryLets` and `withQueryLets` (2): only `testplan/EngineTextPlanning` calls them.

*Recommendation:* these go with the B-full follow-up. Not verified: whether B-full removes `PlanStyle.answers` or only
re-homes the question.

### D. The compatibility edge reached only by the harness or compatibility's test runner: 169 units

All in `core/`. Their only callers are:
- `compat/UpstreamPrints`, `PrintedSides`, `UpstreamTestBodies` (`compatibility/test-runner`);
- `compat/SqlTextVerdicts` (`compatibility/test-harness`);
- `testexec/EdgeHearing`, `testplan/SeedSqlForms` (the test runner);
- PCT's `PctPlanRoute` (`pct/src/test`).

| Group | Units | Look like they belong in |
|---|---|---|
| The print rule's printers: `PrintTail` 68, `PrintedRelations` 42, `PureRelationText` 25, `PureValueText` 9, `PureRelationTextWriter` 5 | 149 | **`compatibility/`, unless a shipped legend-pure door is wanted.** No shipped route prints. pure/v1, legend-engine's door, answers by the database's meaning (rule 6 of the print rule), and the probe confirms it never reaches them. `PrintedRelations.lift`, "a query's answer", is called only from PCT's test route. Plan section 1.4 left this to step 8: "Step 8's new statement makes them the doors' presenters; if it does not, they are harness code and join count 3" |
| `compiler.spec.typed.TypedPrinted` | 9 | A member of the sealed `TypedSpec` that **only `compat/UpstreamPrints` constructs**. That is count 10's definition, and count 10 still says 2 (`TypedNullCell`, `LoadCsv`). It should name `TypedPrinted` and give it D7's treatment |
| legend-pure's cross-type rewrite: `PureComparisons.asPures`, `refusal`; `CrossTypeComparisons.in`, `collect` | 4 | Door code for a door that is not shipped. Only `compat/UpstreamTestBodies` calls it (`PureComparisons.RULE` itself is reached). D12 product with no shipped door: compatibility, or contract |
| legend-engine's `setUpDataSQLs` text: `UpstreamPlans.engineSeedSql`/`FromRecords`, their `EnginePlans$1` implementations, `EngineSeedText.blankRecord` and `setUpDataSqlsTextFromRecords` | 6 | Compatibility. `SeedSqlForms`' header: "the ASSERT surface carries the engine's H2 statement TEXT verbatim". These are legend-engine's own tests asserting legend-engine's text, close kin of C2 |
| `TypedUserCall.pos` | 1 | Read only by compatibility's door classes (`EdgeOnlyMembersTest` lists it). Contract |

**A shipped caller missing from the roots?** None of these. The two edge doors the probe drops are
`wasm/.../edge/wasm/EdgeBoundary` and `EngineExports`, and the native `edge_entry`. They call `PureV1Routes.route`,
`HostAnswers.{arrowPlan, jsonPlan, jsonAnswer, arrowAnswer}`, `EngineEnvelope.refused` and `StoreWords.engineShape`.
None of those names a D class (section 3 F).

### E. Test-only code still in the core: move or delete, 68 units

| Class / members | Units | Destination |
|---|---|---|
| `result.Collector` (whole class), `exec.PlanRunner.rows`, `collected`, `Rows` | 20 | **In flight.** wt-s10's uncommitted work moves `Collector` to `test-runner/.../testexec/Collector.java` and `Rows` to `testexec/Rows.java`, and deletes `PlanRunner.collected`. "The user's call" in count 2 |
| `planner.BodyPlanner`'s side road: `sideBody`, `inlinedSide`, `stagedSide`, `resolvedToExecute`, `bare`, `Bare` | 11 | Test planner (S9's rest, as listed in the progress block). `SidePlanner` (A1) does not use them |
| Seeds in a body (the query door refuses them: "seeds are a test's"): `CsvSeed.setupSteps`, `sqls`, `Step.texts`; `LoadPlanner.statementSeeds`; `LoadSteps.reads`; `RowLoad.writtenIn`; `ExecutionContext.rawLanguage` (2) and `CsvSetup` (2) | 10 | Test planner, or contract if seeds in a user's test are part of the product feature |
| Effects in a body: `NativeFn.Effect.readsArgumentsAtPlanning` and `argumentReadAtPlanning` (`setUpDataSQLs`, `connectionByElement`); `UserCallInliner.bindStringParam` (an `executeInDb` map); `Prepared.Effect`'s `env` and `body` | 5 | Test planner |
| `compiler.spec.typed.Literals` (`joined`, `fold`, `tokens`, `bare`, `strings`, `isConstant`) | 6 | The ruled carve-outs (Q-D of 2026-11-21: an effect's SQL, a seed's CSV, the generator's text, a message). Move them with their callers, or name them contract; `LiteralJoinCensusTest` pins the callers |
| The test body's env: `PlanEnv.withProtocolBody`, `stamp`, `withDialect`; `ProductStatements.sideStamp`, `toOneReader`; `Prepared.Planned.declaredInfo` | 6 | Test planner (S9's rest) |
| Labels and census: `Diagnostics.judgeDecline`, `judgeSend`, `Census.unplannedAssert` | 3 | Test runner's census. D7's "open the labels". The S8 deferral says `unplannedAssert` waits on `AssertVerdicts` |
| `compiler.spec.StatementEffects.callsVerdict` | 1 | Test planner. It is the runner's SKIPPED rule and reads `isVerdictFunction`, so it is tied to C2 too |
| `platform.DeclarationTable.duplicates`, `Implementation.Form.form`, `alsoLowered` | 3 | Only `probe/Shadow` calls them (moved to the test runner, bound by a test resource). Move with it |
| `base.RunScope.judging` | 1 | Only `compat/Appeals` calls it. Its body is identical to `callingBack()`: delete it and call `callingBack` |
| `executionplan.PlanJson.loadStepJson`, `loadStepOf` | 2 | Only `compat/EdgeCodec`, the harness's codec, calls them. Harness, or contract |

### F. Probe artefacts: 3 units in count 5, and more outside it

1. **Enum switch maps (verified with javap).** javac compiles a classic `switch` over an enum into a synthetic
   `Outer$N` class whose `<clinit>` calls `Enum.values()`. The product's own switch-map classes are never reached:
   - `PlanMaker#typed` is reached and reads `PlanMaker$6.$SwitchMap$...ResultShape`, yet `PlanMaker$6#<clinit>` is
     NEITHER. The read is not followed.
   - 107 `$N#<clinit>` units are unreached in total.
   - The machinery walk, by contrast, roots every unit of the test runner's own switch-map classes.

   So `plan.ResultShape#values`, `ExecutionPlan$TdsResult$Shape#values` and `QueryDoor$TestOnly#values` show as
   TEST-REACHED. *Fix:* follow `$SwitchMap$` reads to their `<clinit>`, or root synthetic `<clinit>`s on both sides.
2. **Missing roots, which affect NEITHER only (verified by reading).**
   - The prefix test `!name.startsWith("com.legend.edge.")` meant to exclude `libedge.jar` also drops
     `com.legend.edge.wasm.EdgeBoundary` and `EngineExports` (`libedge_boundary.jar`, `libedge_tab.jar`, shipped in
     `//wasm:engine_planner`).
   - `//native:edge_entry` (`com.legend.edge.nativelib.*`, shipped in the native engine wheel) is not in the jar
     list.
   - Hence `HostAnswers` (21 units), `PlanJson.readColumns` and `writeColumns` read NEITHER.
   - These doors reach no count-5 class. Not re-run.
3. **Asymmetric rooting (a limit, not counted).** The machinery side roots ALL test-runner and compatibility code
   units, dead ones included. So a core unit that only dead test code calls counts. Not quantified without a
   re-run.
4. **Not artefacts after all, checked:**
   - `PureText$N#answers` and `PlanStyle#answers` are correct: only the test planner calls `answers`.
   - The service providers (`EngineMount`, `DuckDbCells`, ...) are roots.
   - `DecisionProbe`'s ServiceLoader binds only `probe/Shadow`, a test resource, so its `platform.*` units are truly
     test-only (E).
   - No `warehouse`, `depot-server`, `sdlc-server` or `site` code calls any count-5 member (grep).
   - A door method that only tests call (for example a public `Compiler` entry) is a root. That makes count 5
     smaller, not larger.
5. **Inflation by records.** About 286 of the 769 are record or enum boilerplate, and 17 are abstract methods. It is
   not an error, but read "769" as about 480 methods.

### G. General members that only the test runner calls: contract candidates, 85 units

| Group | Units | Members | State |
|---|---|---|---|
| Dialect facts, "named for what they are" (S9) | 24 | `SqlDialect.script`, `scriptAbort`, `failureSavepoint`, `Savepoint`, `statementCharacterBudget`, `unionMemberBudget`, `CsvLoad.sites`, `CsvLoad.after`, and the overrides in `DuckDb`, `Postgres`, `SQLite`, `BigQuery`, `ClickHouse` | Kept by the plan as facts the dialect must own (invariant 3); not yet ruled by name |
| The program road's entries | 19 | `PlanMaker.program`, `Program`, `Programmed.target`, `repeatableTarget`, `systemBeside`, `readsGridReport`; `ProgramState.statement`, `addExtension`; `PlannedStep.Extension`; `ProductStatements.prepare` | S9 renamed them to general names (`testProgram` became `program`); PLANNER_ENTRIES rows. Contract, or behind `ProgramKinds` |
| exec and result API for a caller above | 17 | `PlanSessions.marked`, `Marked`: the statement labels D7 opened. `SessionSource.given`, `Given`: a caller's own session. `Output.writerFor(Shape)`. `ResultSink.needsAPlan` | Contract |
| The test plan as data | 16 | Eight `PlanJson` wrappers (`nodeJson`, `nodeOf`, `targetJson`, `targetOf`, `columnsJson`, `columnsOf`, `parameterOf`, `textCells`: only `TestPlanJson` calls them); the error constructors from an `ErrorRecord` (`DataError`, `ResolutionException`, `MappingResolutionException`, `IslandSyntaxException`, `SchemaInvariantException`); `LegendCompileException.Phase.valueOf`; `CompileKind.atRun`; `ExecutionPlan.Multiplicity.text` | Contract. `CompileKind` is already ruled to stay by D7 (catalogue data) |
| `SqlDml.LoadCsv` | 4 | Its constructor and record members | **Ruled** to stay by name (D7) |
| Small utilities | 5 | `Lets.binding`, `binds`, `bare` ("THE ONE LET-BINDING LOOKUP"); `SystemMetamodel.isSystemElement`; `QueryDoor.TestOnly.what` | Contract, or trivially re-homed |

## 4. What it takes to bring count 5 to "zero or ruled contract"

1. **Make the contract a list, and have the ledger subtract it.** Count 5 is then "TEST-REACHED and not named". S6
   already has the form: `PLANNER_ENTRIES` and `SYSTEM_PLANNER_ENTRIES`. Put A1, A2, A3 and the ruled G rows (164 + 5)
   on it now.
2. **Land what is in flight** (E: `Collector`, `PlanRunner.rows`): -20.
3. **S9's rest and the seed and effect planning to the test planner** (E): about -40.
4. **Small deletions** (E): `RunScope.judging`, the `Shadow`-only `platform` members, `callsVerdict`, the label
   members, the harness-only `PlanJson` members: about -10.
5. **Fix the probe's three artefacts** (F): -3, and an honest NEITHER count.
6. **Part B (B2, B3c, B5) and C**: most of A4 (67) and about 40 of B go. Then rule the rest.
7. **The two ruled follow-ups** (C, 29): the eager let as a product feature deletes the frame code; B-full deletes or
   re-homes the SQL-text hook.
8. **D (169) and the rest of B (about 140) wait on the user's two decisions below.** They are the bulk.

## 5. The user's decisions, named

1. **D-contract:**
   - May count 5's finish read as "every TEST-REACHED unit is on a named contract list"?
   - Are A1 (asserts, 136), A2 (walker callbacks, 21) and A3 (D12 service tests, 7) on it now?
2. **D-printers:** are the edge's printers and legend-pure's door rewrites product presenters? If so, which shipped
   door calls them? If they are compatibility code, `PrintTail`, `PrintedRelations`, `PureRelationText`,
   `PureRelationTextWriter`, `PureValueText`, `PureComparisons.asPures` and the engine seed text move to
   `compatibility/test-runner` (169 units). Count 10 should also add `TypedPrinted`, a closed-type variant only
   compatibility constructs, and the user rules D7's way for it.
3. **D-generator-in-a-body:** is a test calling `generateTestData`, `assertTestData` or `planToString` of a carrier
   part of the product feature (rule it contract after B3c) or test machinery (move it)? 184 units.
4. **D-test-kinds:** seeds, effects and raw SQL in a test body, which the query door calls "a test's": do they move
   to the test planner (the default), or are they contract because a user's own tests need them? About 20 units (with `Literals`' carve-outs).
5. **D-G:** the 85 general-looking members (dialect facts, program-road entries, the test plan's JSON, exec's
   label and session API): contract by name, or moved?
6. **D-boundOnce:** S10's note says `SideEqualities.boundOnce` "stays: the product's comparison", but no product
   code calls it. Is it the product's, so the product should use it, or the checker's, so part B deletes it?

## 6. What was not verified

- No re-run of the probe. The effects of the artefact fixes and of the asymmetric rooting were checked by reading.
- What a product query that calls `generateTestData` gets.
- Whether B-full deletes `PlanStyle.answers`.
- `PlanAllocations.registerHandlesIn`'s placement in C1 (it handles a let-bound plan, not a frame).
- The caller index (`c5/callers.tsv`) is name-based. Every class's category was confirmed by a targeted grep of its
  members (qualified where the name is common). Record members follow their record's category.

## 7. A note on wt-s10's working tree

`/home/user/wt-s10` is at `b014747715` with uncommitted changes:
- `result/Collector.java` renamed to `test-runner/.../testexec/Collector.java`; `testexec/Rows.java` added; the
  `PlanRunner` and `ProgramRunner` edits;
- `PlanningObserver` documented as the product's query log (`server/QueryLog.java`, new);
- guard edits.

The probe measured the clean commit (`/home/user/legend-lite`). The Collector move alone takes count 5 down by 20.
