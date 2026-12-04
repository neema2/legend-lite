# C. The test-only constructs as product constructs: what "just porting" would really take

Read-only research, branch `claude/c07-wip-z7trsb` (code = main `987bd963`), 2026-12-04. Every fact carries file:line;
anything not read in code is marked **(inferred)**. Paths: `TP` = `test-runner/src/main/java/com/legend/testplan/`,
`PL` = `core/src/main/java/com/legend/planner/`, `EP` = `core/src/main/java/com/legend/executionplan/ExecutionPlan.java`.

## 0. The short answer to "how does the test do it off platform"

Almost none of the test side's machinery is a different engine. It is **core code driven by a test-side loop**:

- The plan step kinds the test needs, beyond verdicts, are ALREADY product records: `Effect` with a `Script`
  (EP:252-301), `Load` (EP:303), `Check` (EP:473), `TdsResult`, `Keyed`. Exec already runs every one of them inside a
  program, whoever planned it: `ProgramRunner` runs `Effect` scripts (core `exec/ProgramRunner.java:589-597`) and
  `Load`s (`:598-609`) and holds a `Callback` step kind for "a step exec does not know" (`:67-79`).
- The planning pieces are mostly core too: the raw-SQL read's lowering (`lowering/Lowerer.java:1535, 3015`), the
  boundary translator (`SqlDialect.raw`, `sql/dialect/SqlDialect.java:369`), seeds (`PL/LoadPlanner.java:443`
  `statementSeeds`, `setup/CsvSeed.java`), the generator (`testdatagen/TestDataPlanner.java`, 1,806 lines;
  `compiler/spec/GeneratorSplice.java`, 726), frames (`PL/FramePlanner.java`, `PL/ProgramFrames.java`,
  `compiler/spec/ResultEnvelopeSplice.java`, `ExecuteChainAssembly.java`), the assert's meaning
  (`compiler/spec/AssertConditions.java`, 905; `PL/SidePlanner.java:85-100`), staged rows (`PL/PlanMaker.java:587-662`).
- What is test-side is (a) the **decisions** of which construct is admitted where (`QueryDoor.TestOnly`,
  `BodyClass`), (b) the **per-statement glue** that calls the core pieces (`TP/TestKinds.java`, 581 lines, the
  planner's `ProgramKinds` hook), (c) the **assert judges** (a second walk of the body: `HostAsserts`,
  `DatabaseAsserts`, `JudgePlans`, `BodyDriver`'s side road, the fusion `VerdictSql`/`VerdictBatch`), and (d) the
  **compatibility referee's copies** written beside effects and seeds (`EffectPlanner.Statement.recorded`,
  `RefereeCopy`, `TestDoor.planned`'s `edge.effect`/`edge.seed`, `TP/TestDoor.java:152-169`).

So constructs 1, 2, 3 and 5 are "move the glue into `PlanMaker`, and decide one product rule where the test and the
product answer differently today". Construct 4 (asserts) is the only one whose bulk is test-side logic, and its core
question is not code but meaning: what a product program does with a false assert, given tenet 2 (Java decides nothing
about a value) and that a raise cannot carry a computed value (S389).

The product's refusals today, all before planning, in one place: `PlanMaker.plan` calls
`QueryDoor.refuseTestOnly(query, runtime)` (`PL/PlanMaker.java:99`), which refuses the first statement holding any
`QueryDoor.TestOnly` kind (`PL/QueryDoor.java:43-58, 112-144, 152-160`): `EFFECT`, `INLINE_SEEDS`, `RUNTIME_SEEDS`,
`LET_EXECUTE`, `ASSERT_ERROR`, `ASSERT`, and on product doors alone `RAW_SQL` (S307).

---

## 1. `executeInDb(sql, conn)` and raw SQL effects

### (a) Where the test side handles it today
- **Classification.** `QueryDoor.Scan.kinds` marks a statement `EFFECT` when it reaches a database effect
  (`PL/QueryDoor.java:115-117`, `StatementEffects.containsEffect`, `compiler/spec/StatementEffects.java:40-45`). The
  effects are the catalog's `NativeFn.Effect` rows: `executeInDb`, `dropAndCreateTableInDb`, `dropAndCreateSchemaInDb`,
  `loadCsvToDbTable`, `createTempTable`, `dropTempTable`, `setUpDataSQLs(V2)`, `print(ln)`, `connectionByElement`
  (`builtin/NativeFn.java:992-1018`). An `executeInDb` READ (a raw grid, `TypedRawSqlRelation`) is separately `RAW_SQL`
  (`PL/QueryDoor.java:52-58, 106-109`), asked only by product doors (`refusedByTheProduct`, `:98-104`).
- **Planning.** `TestKinds.plan` (`TP/TestKinds.java:176-253`) sends an `EFFECT` statement to `effect`
  (`:455-545`): the statement prepared on the product road (`ProductStatements.prepare`, `:465-466`) gives a
  `Prepared.Effect` or `Prepared.EffectfulMap` (`PL/Prepared.java:26-29, 44-48`); each String argument folded to a
  literal, a computed one refused ("lite has no text holes", `:520-529`); `EffectPlanner.statements` writes the texts
  (`TP/EffectPlanner.java` `statements`, ~L97-160): `executeInDb`'s text split and translated through the session
  dialect's boundary translator (`env.writtenIn().raw(stmt, writtenFor)`), the DDL natives written as `SqlDdl` records.
  Consecutive effects accumulate in ONE open script (`TestKinds.script`, `:93`) closed by any other statement
  (`:180-185`) into one `ExecutionPlan.Effect` with a `Script` (bracket and abort from the dialect, `close`,
  `:567-581`). `loadCsvToDbTable` is a `Load` of cadence `AT_STEP` (`load`, `:555-563`). A last-statement effect
  answers `true` (drop-and-create) or no value (`:536-543`). An effect let read other than as a connection is refused
  (`:458-463`, `ConnectionLets.onlyConnectionReads`, `TP/ConnectionLets.java`, 107 lines).
- **A raw grid read** (`let g = executeInDb('select ...', $c)`) is the PRODUCT planner's: `LetPlanner.kind` returns
  `STAGED_GRID` when it is read after a later effect (`PL/LetPlanner.java:74-78, 243-`), and `PlanMaker.stagedGridLet`
  makes `CREATE TEMPORARY TABLE ... AS` at the let's turn (`PL/PlanMaker.java:587-614`); otherwise it is spliced (a
  `VALUE` let) and lowered by the core `Lowerer` (`lowering/Lowerer.java:1535, 3015-`).
- **Beside the plan**, for the compatibility referee: each effect statement carries a `recorded` text (the authored text,
  or the DDL in the referee's H2 spelling, `EffectPlanner.refereeDdl`, `TP/EffectPlanner.java:63-67`, `ddl` ~L252-254),
  handed to the edge by `TestDoor.planned` (`TP/TestDoor.java:152-169`, `edge.effect(...)`).

### (b) What the product has, and where it refuses
- Has: the `Effect`/`Script` node (EP:252-301), its run (`exec/ProgramRunner.java:434-445` counting it,
  `:589-597` running it, `PlanRunner.script`), the `Prepared.Effect` classification (`PL/Prepared.java:26-29`), raw
  reads' lowering, `STAGED_GRID` (above), the translator (`sql/dialect/SqlDialect.java:369`,
  `AnsiSqlRenderer.java:292`).
- Refuses: `QueryDoor.refuseTestOnly` at `PL/PlanMaker.java:99` (`EFFECT`, `RAW_SQL`); again if one slips through,
  `ProductStatements.planned` (`PL/ProductStatements.java:364-369`, "effects run in a test's program, and the product's
  query door plans no effect"); on the program road with test kinds, `unplannedOnTheTestDoor`
  (`PL/PlanMaker.java:313-324`, called at `:715-717`). The generator's routes refuse raw SQL too
  (`QueryDoor.refuseRawSql`, `PL/QueryDoor.java:166-185`). Register S307 (`docs/SEMANTICS_REGISTER.md:242`): refused on
  every product door, kept on the test road.

### (c) What porting means
- **Code that moves into `//core:planner`:** `EffectPlanner` minus its referee half (inferred ~230 of 313 lines);
  `TestKinds.effect`, `close`, `load`, `resource` (`TP/TestKinds.java:301-331, 455-581`, ~160 lines) becoming two arms
  of `PlanMaker.planStatement` for `Prepared.Effect` / `Prepared.EffectfulMap` plus an open-script field on
  `ProgramState`; `ConnectionLets` (107); the seed-form readers of `Seeds` (`Seeds.seedForm`, `ddlTexts`,
  `oneEffectMapper`; part of `TP/Seeds.java`, 190) (inferred ~100).
- **New:** nothing at exec; no new plan step kind. A product rule for the last statement's answer of an effect
  (today `asATestAnswers`, one of the four `answersAsATest` cases, §6).
- **Deleted:** `unplannedOnTheTestDoor` (`PL/PlanMaker.java:313-324`), the `Effect`/`EffectfulMap` refusal arms of
  `ProductStatements.planned` (`:364-369`), `TestKinds`' effect branch (`TP/TestKinds.java:233-238`).
- **The refusal stays, but moves seam.** The owner's condition (refused at the user's own door) is S307 as it stands.
  Today the refusal is called from inside the planner (`PL/PlanMaker.java:99`). If the planner plans effects for every
  caller, the product door's refusal is a door-input refusal (the one-seam table's "door's input: admit or refuse",
  AGENTS.md), called by the product door before planning; `QueryDoor.TestOnly.EFFECT`/`RAW_SQL` would be its list.
  (inferred design)
- **Guards and rulings touched:**
  - B4 / R17 C7, "a test's effects ship in no planner of the plan side" (`TP/EffectPlanner.java:43-46` javadoc;
    `SystemArchitectureTest.theTestPlanningLibraryIsTheDriversAlone`,
    `compatibility/test-runner/src/test/java/com/legend/SystemArchitectureTest.java:549-566`): moving the effect
    planner into `//core:planner` puts it in `//core:plan_side` (`core/BUILD.bazel:374-385`), so in WASM and the
    server's planner. This needs the user's word that B4 is superseded for effects.
  - Exec's three permitted acts (AGENTS.md invariant 3, `docs/TENET_CHARTER.md` A3): unaffected. The effect text is
    a folded literal written at planning; exec sends the plan's text ("exec runs only the plan's statements" holds).
  - `JavaEvalLedgerTest` pins `PlanMaker.java` and friends shrink-only
    (`core/src/test/java/com/legend/JavaEvalLedgerTest.java:931` lists `QueryDoor`, `ProgramState`, `ProgramKinds`): code
    moving in grows a core pin, which moves only with a dated justification (AGENTS.md, guard files).
  - `CoreContractLedgerTest` (the core's members the test runner calls) shrinks: good.
- **The referee's copy (G5, one direction).** The `recorded` text (authored SQL, the referee's DDL spelling) is
  compatibility's and cannot move into core. The harness would derive it from the typed body or the plan's `Effect`
  steps (inferred ~50-100 lines in `compatibility/`), or `TestDoor.planned`'s `edge.effect` hook keeps reading a
  side map, which a product planner would have to fill: a hook into the core, against the one-seam goal.

### (d) Size and the hardest part
Moved ~500, new ~60, deleted ~40 in core, ~200 in the test runner (inferred). **Hardest:** the referee's texts
(compatibility's, written today in the same call as the executed text). After that, the open script's state across
statements: the seeds-inside-an-open-script refusal (`TP/TestKinds.java:440-447`), and the first-close-then-seed order
(`:180-187`).

### (e) Reasons it cannot simply be ported
None technical. The two blockers are rulings: S307 (stays refused on product doors, which the owner accepts) and B4
(effects in the plan side). Without B4's reversal the code cannot sit in `//core:planner`.

---

## 2. Test-data generation, and seeds

### 2a. The generator
- **(a) Test side:** `TestPlanner.plan` calls `GeneratedTestData.planned(typed, dialect, runtimeFqn, style)` BEFORE
  the body is classed (`TP/TestPlanner.java:58-60`). It is a program-to-program rewrite: census carriers folded,
  `generateSeedDataString` replaced by a planned statement, and each `generateTestData(...)` planned by the core's
  `TestDataPlanner` and spliced into its readers by the core's `GeneratorSplice.spliced`
  (`TP/GeneratedTestData.java:44-72`; 291 lines, all glue over core). S196 (`docs/SEMANTICS_REGISTER.md:230`): the
  generator's statement runs where it is read, and an effect between the let and a read is refused
  (`GeneratorSplice.refuseEffectsBeforeAReadOf`).
- **(b) Product:** the generator's planning is core (`core/src/main/java/com/legend/testdatagen/`, 2,609 lines:
  `TestDataPlanner` 1,806, `TestDataGenerator` 345, `TestDataGenerationNatives` 266, `TestDataCensus` 139); the edge's
  four routes call it (`edge/PureV1Routes.java:94-100`, `edge/TestDataRoutes.java`; `TestDataRoutes.java:540` builds a
  query with `GeneratorSplice.plannedValue`, the same splice). In a product QUERY, `generateTestData(...)` is NOT a
  `QueryDoor.TestOnly` kind; nothing in the planner or the lowering plans the carrier (the lowering only types it,
  `lowering/CollectionLanes.java:158`), so it fails somewhere in planning (inferred, not run). The "plan" flavor
  (`planTestDataGeneration`) is refused on every door (`PL/StepAfterInlining.java:71-87`).
- **(c) Porting:** call the same rewrite on every program, before preparation (inside `TypedQuery.executionPlan` /
  `PlanMaker.plan` and `program`). That is ~291 lines moved into `//core:planner`, ~20 new, ~20 deleted. It needs:
  `:planner` to depend on `:testdatagen` (not in its deps, `core/BUILD.bazel:281-289`), which `tools/deps/core-layers.txt:16-17`
  pins against ("`planner` ... NO exec and NO testdatagen"), and `:testdatagen` into `//core:plan_side`, whose list
  names it as execution-side (`core/BUILD.bazel:366-372`). Its deps are planning-only in fact (`core/BUILD.bazel:256-263`),
  so the move is a reclassification plus 2,609 lines in WASM. S196 carries over unchanged.
- **(d) Hardest:** the build wall and the pin (the user's word). The code is small.
- **(e)** Nothing blocks it. The generator reads the runtime's database read-only.

### 2b. Seeds (a from()'s inline test data, another runtime's test data)
- **(a) Test side:** `TestKinds.seed` (`TP/TestKinds.java:421-452`): before each statement, its sources
  (`Seeds.sources`) placed as a `Load` of cadence `BEFORE_STEP`, deduplicated since the program's last write
  (`established`, cleared after an effect, `:235-236`), steps from the core's `LoadPlanner.statementSeeds`
  (`PL/LoadPlanner.java:443`) and `CsvSeed.planned`; the referee's copy beside it (`RefereeCopy.of`, `:432-434`;
  `TestDoor.planned`'s `edge.seed`, `TP/TestDoor.java:161-164`).
- **(b) Product:** the plan's OWN runtime's test data is already product: the target's acquisition loads
  (`QueryDoor` javadoc, `PL/QueryDoor.java:30-33`; `LoadPlanner` "a target's declared test data (PER_ACQUISITION)",
  `PL/LoadPlanner.java:20-22`). The `Load` node (EP:303) and its run (`exec/ProgramRunner.java:447-458, 598-609`;
  `PlanRunner.seed`) are core. Refused: `INLINE_SEEDS`, `RUNTIME_SEEDS` (`PL/QueryDoor.java:45-47, 118-128`); EP:300
  says it outright, "A test door's step (refused on the product's query door, B6)".
- **(c) Porting:** `TestKinds.seed` (~32) plus `Seeds.sources` (part of 190) into `PlanMaker`'s loop, ahead of
  `planStatement`. No new step kind. The referee copy stays compatibility's (same issue as §1). (~150 moved, ~20 new.)
- **(d)(e) The real obstacle is the TARGET, not code.** A test body's program "owns its target": no declared setup,
  a repeatable session, any statement may read the catalog (`ProgramKinds.ownsItsTarget`, `PL/ProgramKinds.java:36-43`;
  `PL/PlanMaker.java:435-441, 450-451`). A product program's target is the runtime's database with its declared setup
  and, on the server, the project's data (`PlanMaker.target`, `:439-441`). A product inline seed would write test tables
  into the user's own database at `BEFORE_STEP`, outside the program's transaction (a load "brackets itself ... not the
  program's change", `exec/ProgramRunner.java:447-449`). This cannot simply be ported. It needs the target rule the
  DESIGN names (§2 "The target", `docs/records/edition-homework/piece2-2026-12-04/DESIGN.md:43-45`), or inline seeds
  stay refused on the product door (a door-input refusal, as §1). (inferred)

---

## 3. Data changes between statements

### (a) The test side
- The planner knows a body changes data by two scans: `StatementEffects.containsEffect` (raw effects,
  `compiler/spec/StatementEffects.java:40-`) and `StatementEffects.writesStore` (store writes, `:271-`). The let kinds
  ask `LetPlanner.readAfterEffect` (`PL/LetPlanner.java:243-`). A raw grid read after a later effect is `STAGED_GRID`
  (D75): a temporary table at the let's turn (`PL/PlanMaker.java:587-614`). The asserts' planners read the same table by
  name (`StagedRows.gridTable`; HostAsserts L158-165 per research A §1.2).
- Exec: an effect marks the session writing, so every seed is established again (`exec/ProgramRunner.java:589-592`, and
  `:577` for a store write); `TestKinds.established.clear()` mirrors it at planning (`TP/TestKinds.java:235-236`).
- The generator refuses an effect between its let and a read (S196, §2a).

### (b) The product already has it, in a stricter form
- Store writes are product: `Prepared.StoreWrite` → `ExecutionPlan.Update` (`PL/PlanMaker.java:702-710`), a writing
  program is one `Sequence` in ONE transaction (EP:210-226), `rows->stage()` is product (`LetPlanner.Kind.STAGED`,
  `PL/PlanMaker.java:627-662`).
- The product's rule for a let across a write is to REFUSE: `StagedRows.refuseLetsTheWritesChange`
  (`resolver/StagedRows.java:117-160`), called on every program (`PL/PlanMaker.java:445`): a let whose value reads a
  table a later write changes, read after that write, is refused ("staged rows are those"). The test road's rule for a
  raw grid is to STAGE it implicitly (D75). `STAGED_GRID`'s code is already in `PlanMaker`, so it is product code that
  only a test body can reach (its input, a raw read, is refused on product doors, S307).
- One gap (inferred): `refuseLetsTheWritesChange` counts store writes only (`writesStore`), and `readAfterEffect` stages
  only raw grids (`PL/LetPlanner.java:75-77`). So a plain query let read after an `executeInDb` that changes its table is
  neither staged nor refused. It reads the changed rows, where Pure reads them at the let. S129's wording,
  "where an effect stands between the let and a reader, its rows are staged" (`docs/SEMANTICS_REGISTER.md:164`), covers
  raw grids only. Not observed; read from code.

### (c) Porting
This is a product mechanism already. "Porting" is ONE rule for "a let read after a change", where a change is a
store write or an effect:
- either stage it at its turn (Pure's meaning; generalises D75 to every let, which changes the product's SQL shapes:
  temporary tables where the product refuses today, a user ruling);
- or refuse it unless written `stage()` (the product's rule; it would refuse corpus bodies that rely on D75 today, which
  would need measuring).
The DESIGN's rule (`DESIGN.md:34-38`: "a let read after a later effect is held at its turn") is the first option.

### (d)(e)
~50-150 lines, mostly in `StagedRows`/`LetPlanner`. Hardest: the ruling (stage vs refuse) and measuring what moves.
Nothing blocks it.

---

## 4. Asserts

### (a) The test side
- A statement-root assert is planned BEFORE the program, by a second walk of the body with its own let loop and shared
  environment (`TP/TestPlanner.java:166-184`; `HostAsserts.plan`, `TP/HostAsserts.java:110-237`;
  `DatabaseAsserts.plan`, `TP/DatabaseAsserts.java:91-337`; the environment `BodyDriver.ExecEnv`,
  `TP/BodyDriver.java:41-193`). The planned steps are pasted in when `PlanMaker` reaches the statement
  (`TestKinds.plan`, `TP/TestKinds.java:216-232`, `program.addExtension`). Research A has the full map, including the 24
  points where a side differs from a statement (`research-A-sides.md` §2).
- **Host judge:** each assert is classified into "asks" (sides) and a judgment record (`AssertVerdicts.planHost`/`planArm`,
  `HostJudge`). Each side is planned through `BodyDriver.planHostSide` → `JudgePlans.plannedOf` into a `TestPlan.Side`
  whose rows the run hands to Java (`TestRunner.sides`); the judgment is Java (`testexec/HostJudgments.java`, 856;
  `Equality` 488; `TdsCompare` 179; ...).
- **Database judge:** each assert becomes the product's typed condition (`AssertConditions.sameSides` etc.,
  `compiler/spec/AssertConditions.java:572-723`), lowered by `SidePlanner.over/overSides` (`PL/SidePlanner.java:85-100`),
  and a segment's asserts are fused into ONE `UNION ALL` statement, one row per assert with its member number and the
  values its message prints (`VerdictSql.batch`, `TP/VerdictSql.java:797-`; `VerdictBatch.plan`,
  `TP/VerdictBatch.java:460-`). The runner reads the row and decides (`testexec/DatabaseVerdicts.java`).
- Owned by the test plan alone: `TestPlan.TestStep permits Run, FrameRun, Verdicts, Branch, Isolated`
  (`test-runner/.../testexecutionplan/TestPlan.java:77`). `Branch` (`:696`) is A3(b)'s "planned branches", an `if` whose
  sides hold asserts. `assertError` runs its function under a savepoint (`ProgramRunner.OpenProgram.guarded`,
  `exec/ProgramRunner.java:114-131`; `testexec/AssertErrorRuns.java`).

### (b) What the product has, and its refusal
- **The product already plans an assert, as a RAISE, in one place:** an assert that opens a lambda body
  (`assert`, `assertTrue/False`, `assertEquals/NotEquals`, `assertEmpty/NotEmpty`) is typed as
  `if(cond, rest, raise)` (`LambdaBodies.assertThenValue`, `compiler/spec/LambdaBodies.java:86-167`, guards at
  `:27-34`). With no caller message it raises `assertRaise(kind)`, a planned raise site; with one, it raises `fail(msg)`.
  `fail` itself is planned by the product as a check step (`PL/QueryDoor.java:35-37`, excluded from `isAssert`, `:210-214`).
- The meaning is core: `AssertConditions` (905), `SidePlanner.over/overSides`, `RootComparison` (437),
  `lowering/SideEqualities` (1,426). AGENTS.md: "Asserts are a product feature, run by the test runner".
- **The limit of a raise:** a raise site carries literals only. "A computed operand as `<computed>`, register row S389"
  (`executionplan/Operand.java:9-17, 22-45`). `LambdaBodies` says so: "a raise carries facts fixed at planning, never a
  value the database computed, so assertEquals ... raise their condition's failure" (`LambdaBodies.java:115-119`). So a
  raised `assertEquals(1, $x)` cannot print "expected 1, actual 2". That is why the database judge reads a ROW.
- **Refusal:** `QueryDoor.TestOnly.ASSERT` and `ASSERT_ERROR` (`PL/QueryDoor.java:50-51, 134-142`), refused at
  `PL/PlanMaker.java:99`. EP:178-180: "A test body's verdict groups and branches are its test plan's (the plan-as-data
  design's step 3, 2026-11-08), never the product's" (a ruling, not only code).

### (c) What "an assert in a product program" can mean: two honest options
1. **Raise form (the product's own, today's guard rule lifted to a statement).** A statement-root assert becomes a
   `Check` of `if(cond, true, raise)`; the database raises; the test runner reads the failure from the raise
   (`RaisedAtSite`, EP:875-881). New code is small: the guard rewrite generalised from `LambdaBodies` (inferred ~100-200
   lines). This keeps tenet 2: the database decides. **But:**
   - (i) a failure message cannot print computed values (S389). Today's wording "expected X, actual Y" needs them, so
     messages move (register rows, the user's word);
   - (ii) there is no host judge, so tenet 5's second judge is gone for such a body unless the host judge's sides are
     ALSO planned as read steps;
   - (iii) per-assert verdict events to the listener (`AssertListener`) become one raise.
   It deletes none of the judges.
2. **Rows form (the DESIGN's).** The assert's sides (host) or its condition row (database) are READ statements of the
   product program, their rows handed to the caller. Exec already has the shape (`ProgramRunner.Callback` with declared
   reads, `exec/ProgramRunner.java:67-79, 114-124`), but the PRODUCT plan has no "read step whose rows go to the caller"
   besides its one answer: a non-last statement is a `Check`, its rows dropped (`PL/PlanMaker.java:726-729`;
   `ProgramRunner.sequence` refuses callbacks, `:170-180`). So the product needs a plan-level multi-answer or a
   read-step kind, which revisits EP:178-180's ruling. Deciding pass or fail stays the test runner's, because a product
   exec that turned a false row into a failure would be Java deciding a value (tenet 2). This is the DESIGN's split: the
   test planner WRITES the program, the product planner PLANS it, the test runner READS the rows.

What the test runner keeps in either form: deciding pass or fail, the wording (`testexec/LiteWords.java` 393,
`AssertRecords.java` 420), the host judge (testexec, ~3,000 lines), `assertError` (a catch over a raise, which the product
has no construct for; `exec`'s savepoint API exists), planned branches (`TestPlan.Branch`; a product `if` is the
database's CASE), BOTH-judges isolation (`testexec/IsolatedRun.java`), and the classification of each assert into
asks and judgments (`AssertVerdicts` 1,736, `HostJudge` 386, `DatabaseJudge` 1,218). The database judge's fusion
(`VerdictSql` 1,167, `VerdictBatch` 822, `CanonWrapSql` 644) stays a test-side composition, or becomes the test
planner WRITING one Pure statement per segment (DESIGN §1), which the product then plans.

### (d) Size and the hardest part
- Raise form: ~150 new, ~0 deleted.
- Rows form (DESIGN): research A §5 counts what dies: the judges' let loops and `ExecEnv` (~150 + HostAsserts
  L140-181 + DatabaseAsserts L126-167 and its static pass L456-567), the side road `BodyDriver.planHostSide/planValue/
  planBare/planStaged/...` (~260), `JudgePlans` side planning (~300), core's side road `BodyPlanner.sideBody/inlinedSide/
  stagedSide/...`, `SidePlanner.staged/prepare`, `RootComparison.asking` (~150), the duplicate frames (~210, §5). About
  1,200-1,500 lines deleted, ~200-400 new (inferred).
- **Hardest:** the 24 statement-versus-side differences (research A §2). Each is a verdict that may move: the result
  shape (a graph as one JSON cell versus streamed objects, F3), constant folding (`Fold.TOKENS`), the identity lane,
  scan-order stabilising, a side whose planning fails becoming a planned raise at its turn (`Failures.atItsTurn`, F2).
  2A's four rounds failed on these (DESIGN.md:7-17).

### (e) What cannot simply be ported
- The host judge's Java comparison (the owner keeps it test-side; tenet 5's carve-out).
- A product program that decides "false means fail" in Java (tenet 2). The product's own form must be a database raise.
- A message with computed values through a raise (S389).
- `assertError` and planned branches: no product construct catches a raise or branches over planned statements (A3(b)
  is a test body's exec exception by name, AGENTS.md invariant 3).

---

## 5. `let r = execute(|q, mapping, runtime)` (frames)

### (a) The test side
- `QueryDoor` marks a let whose value runs a frame `LET_EXECUTE` (`PL/QueryDoor.java:48-49, 129-133`).
  `TestKinds.frame` (`TP/TestKinds.java:261-299`) builds the chain with the core's `FramePlanner.chain`, registers its
  consumed lets (`frames.consumed`), registers its activity rows (`PlanAllocations.registerActivityRows`,
  `PL/PlanAllocations.java:182-208`), and:
  - under the HOST judge, runs the frame AT the let as a `Check` (`eagerRun`, `:390-396`; `TestPlan.FrameRun`; Pure
    evaluates a let at its turn);
  - under the DATABASE judge, does NOT run it, adopting the fused statement's stamp (`:265-274`;
    `DatabaseAsserts.runsFrames()` false);
  - plans its CTE for readers that read it more than once (`cte`, `:401-410` → `FrameCtePlanner.cte`,
    `TP/FrameCtePlanner.java`, 137 lines, delegating to core `FramePlanner.bareLowering`);
  - registers it with the core `ProgramFrames.let(...)` (`:296-298`).
- `size(execute(...))` read eagerly: `eagerReads` (`:333-363`). A bare frame statement: a `Check` (`:193-203`).
- The asserts' sides plan the SAME frame a second time, on the judges' own frame record (`BodyDriver.ExecFrame/
  buildFrame/plannedFrame/spliceHook`, `TP/BodyDriver.java` ~L307-516; research B §2).
- **What a test reads of the result besides rows:**
  - `$r.values` (spliced to the chain);
  - `$r.values->at(0)` / `toOne` (an `ALIAS` let);
  - `$r->size()` (folded to 1 for a relation root);
  - `$r.activities->...->sql` (the frame's SQL text, rendered at planning, `Frames.relationalActivitySql`,
    `compiler/spec/ResultEnvelopeSplice.java:124-136`);
  - its comment (the execution-trace stamp, a plan parameter bound at run, S304, `docs/SEMANTICS_REGISTER.md:239`);
  - `executeLegendQuery`'s JSON string envelope (`ResultEnvelopeSplice.java:174-`).
  (`ResultEnvelopeSplice` javadoc `:27-43`.)

### (b) What the product has, and its refusal
- An INLINE `execute(...)` is product on every door (D15): `ProgramFrames.Recorder.inlineExecute`
  (`PL/ProgramFrames.java:345-370`), with its activities (`:373-388`) and its stamp bound by the statement that runs it
  (`PL/ProgramFrames.java:28-44` javadoc). The frame record, aliases, consumed lets, CTE-by-reference when pasted twice
  (`Recorder.again`, `:302-315`) are core. A query ending in `execute(...)` answers the frame's rows only on the test
  road (`frameAnswered`, `PL/ProductStatements.java:249-263`, gated by `answersAsATest`, `PL/PlanMaker.java:675`).
- Refused: `LET_EXECUTE` at `PL/PlanMaker.java:99`; and if it reached the loop, `planLet`'s FRAME arm throws
  (`PL/PlanMaker.java:561-562`, "the query door refuses it, the test door's library plans it").

### (c) Porting: two routes (DESIGN F1)
- **(a) A product let kind.** Move `TestKinds.frame`/`eagerRun`/`cte` (~80) and `FrameCtePlanner` (137) into
  `PlanMaker.planLet`'s FRAME arm. (`FrameCtePlanner` left core in step 9's S9: the `JavaEvalLedgerTest` note on
  `FramePlanner.java`, "238 -> 171 ... the frame's CTE ... made only by the test planner", line 396 of that test.)
  One rule for the eager run is needed. Pure runs the frame at the let; the database judge's not-running is a test-side
  saving, so the product rule would be "run at the let" or "run where read" (a ruling; the second is S129's read-let
  rule applied to frames). ~220 moved, ~30 new, ~40 deleted (`planLet`'s throw, the `LET_EXECUTE` kind).
- **(b) A door-free rewrite** (DESIGN's preference): treat `let r = execute(...)` as a VALUE let whose readers splice
  the inline execute the product already plans. Almost no new code (inferred ~50). It loses the run at the let, which
  matters only where nothing reads the result in a way that runs it (an unread let is already its own statement,
  `LetPlanner.unreadAsStatements`, `PL/LetPlanner.java:94-130`). Two readers evaluate twice, which S129 already accepts
  for value lets; inside one statement, `Recorder.again` references it once. Each reader's activity comment is its own
  statement's stamp, but S304 makes one id per plan run, so the text is the same (inferred).
- **Either way** the judges' second frame planning (`ExecFrame`, `spliceHook`, `buildFrame`, ~210 lines) dies only
  when the sides are product statements (§4's rows form).

### (d)(e)
- Hardest: the eager-run ruling, and the database judge's "a frame read by several asserts is evaluated once in the fused
  statement". Research B §2's example: a per-side count pastes it twice (2A's ladder `r09`: 2 scans).
- Nothing blocks it. The activities' SQL text is lite's own render, already product for inline executes.

---

## 6. `ProgramKinds`' questions, and the overall estimate

`PlanMaker` reads the hook 13 times (`PL/PlanMaker.java:435, 438, 450, 455, 463, 468, 474, 483, 490, 567, 675, 690,
694, 715`). Which constructs remove which question:

| Question | Where read | Removed by | Remains because |
|---|---|---|---|
| `plan(state,i,stmt,last)` | `:483` | ALL of 1 (effects), 2b (seeds), 4 (asserts and `assertError`), 5 (frame lets, eager `size(execute)`, bare frame statements) together (`TP/TestKinds.java:176-253`) | any one construct left test-side keeps it |
| `plannedAhead()` | `:474` | 4 only: it exists because asserts are planned before the program (`TP/TestKinds.java:155-164`) | — |
| `answersAsATest()` | `:455, 675, 690, 694, 715` | 1 removes `:715` (unplanned effect); 5 removes `:675` (`execute(...)` answer, if the product answers a frame's rows) | `:690` (no value as no row) and `:694` (a last handle as no value) are product-answer rulings (DESIGN §2 "The last statement"); `:455` is also the frame code's placement flag ("outside any store query", `PL/ProgramFrames.java:86-92`), a meaning question |
| `ownsItsTarget()` | `:435, 450, 468` | not by 1-5; 2b depends on it | the target ruling (no setup, a repeatable session, catalog reads ANY), DESIGN §2 |
| `targetOf(...)` | `:490, 567` | not by 1-5 | per-statement routing of a metamodel-only statement beside the user's target; the product refuses a metamodel read beside another source (`:130-138`). Its own ruling |
| `catalogPreloaded()` | `:438, 463` | not by 1-5 | the corpus's preload; DESIGN §2 keeps it as a product planning option |

So porting 1-5 removes `plan` and `plannedAhead` and three of the five `answersAsATest` reads. It leaves
`ownsItsTarget`, `targetOf`, `catalogPreloaded` and two answer rules, each needing its own ruling before `ProgramKinds`
(a hook, under the one-seam goal) can be deleted.

### Overall (inferred where not a `wc -l`)
- **Moved into core:**
  - effects ~500 (§1);
  - the generator ~290 plus the `testdatagen` library into the plan side (2,609 lines, §2a);
  - seeds ~150 (§2b);
  - frames ~220 (§5a) or ~50 (§5b);
  - the change rule ~100 (§3).
  About 1,100-1,300 lines into `//core:planner`.
- **Deleted from the test planner** (`testplan`, 15,089 lines):
  - `TestKinds` (581, nearly all);
  - the moved files (`EffectPlanner`, `GeneratedTestData`, `ConnectionLets`, `FrameCtePlanner`, much of `Seeds`, ~1,000);
  - with §4's rows form, the side road, let loops, `ExecEnv` and duplicate frames (~1,200-1,500);
  - `BodyClass` (1,316) shrinking toward "does the product planner plan it" (a guess: half).
  That is roughly 3,000-4,000 lines moved or deleted. About 11,000 would remain.
- **What remains test-side whatever is ported:**
  - the host judge and its shaping (`testexec`, 5,882 lines in all, most of it);
  - deciding pass or fail and the wording (`LiteWords`, `AssertRecords`);
  - `assertError`'s catch and planned branches;
  - BOTH-judge isolation;
  - the classification of an assert into asks and judgments (`AssertVerdicts` 1,736, `HostJudge` 386,
    `DatabaseJudge` 1,218);
  - the database judge's fusion (`VerdictSql` 1,167, `VerdictBatch` 822, `CanonWrapSql` 644, `CanonRider` 191), unless
    rewritten as one Pure statement the product plans;
  - the test plan and its JSON (`testexecutionplan`, 4,450 lines);
  - the referee's copies (compatibility).
- **The honest summary:** 1, 2, 3 and 5 are mostly moving glue that already calls core. Their blockers are rulings:
  - B4 (effects and test code in the plan side);
  - `core-layers.txt` (planner→testdatagen);
  - the target (where a product seed or effect lands);
  - the eager frame run;
  - stage-or-refuse across a change.

  Asserts (4) are where the code and the difficulty are, and "port" there means the DESIGN's rows form (a product read
  step and the test runner deciding), not moving the judges into the product. The judges' classification and Java
  comparison stay test-side by tenets 2 and 5.
