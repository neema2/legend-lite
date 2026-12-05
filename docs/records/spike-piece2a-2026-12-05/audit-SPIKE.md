# Independent audit: piece 2A's spike (`origin/claude/spike-piece2a-f4703r`, head bb86bbb9, base main 837c14a5)

Read-only. I read the main-code diff and the files around each hunk first, then the tests, then SPIKE.md. No logs are
committed on the branch (SPIKE.md keeps them in a session scratchpad), so every run-based number in SPIKE.md is
**reported, not checked here**. I ran no Bazel. Every finding below comes from reading code on the spike branch, plus
the legend-engine test sources in the local Bazel cache for cause A. Line numbers are on the spike branch.

Grades: **MUST-KNOW** changes a decision. **SHOULD-KNOW** is needed before building. **NOTE** is for the record.

## Verdict in one paragraph

The structure stands for the host judge's plain sides. A written side is now asked first by the test door's hook
and is either planned as an answer or refused. A completeness check runs after every host-judged body. The audit's
1a hole is closed for written sides (proven by reading). Two claims do not hold as written:
- **1c is not flag-free.** The preload became hidden state on the model, written by a planning call and read in five
  places, one of them the product query path.
- **Cause A is two different problems.** About 7 of the 18 are a gap in the door's existing S131 rewrite. The other
  11 are positional reads that only the user-ruled `ScanOrder` feature made pass. The host judge's written road now
  drops `ScanOrder`, and the database judge still applies it.

## 1. Is 1a closed?

**1a-i. Closed for written sides, by reading. NOTE.**
- `TestDoor.planned` (TestDoor.java:193) writes the body whenever the asserts are `HostAsserts`, then calls
  `kinds.everyWrittenAssertJudged()` (:211) after `PlanMaker.program` returns.
  - `PlanMaker.program` calls the private `programmed` with `probe=false` (PlanMaker.java:380).
  - `programmed` calls `kinds.plan` for every statement before anything else (PlanMaker.java ~485-490).
  - So the check runs on every host-judged body, and it throws `NotImplementedException` by name (TestKinds.java ~170-180).
- In `TestKinds.plan`, the `sideOf >= 0` arm (TestKinds.java ~200-238) comes after only `close(program)` and
  `seed(program, statement)`. Neither of those returns, so no other arm can take a written side.
- The arm plans the side through `PlanMaker.answer` (PlanMaker.java:740). That function:
  - refuses a store write by name;
  - returns `null` only while probing, and the test door never probes;
  - otherwise returns `answerOf`, which always yields a node.
- A side that never got a read leaves its assert out of `judged`, so the end check fires.

**1a-ii. A handle side is not refused. It is answered as "no value" and then compared. SHOULD-KNOW.**
- `answerOf` with `asATest` (PlanMaker.java ~775-780) answers a test-door handle as
  `asATestAnswers(scalar(type, null))`, a constant with no row.
- `JudgePlans.read` accepts that constant, so the assert compares an empty side with its expected value.
- The record says a handle is "refused by name". That was true of commit e4d73091's non-test path only.
- Likely rare. Still, it is a written side planned as "nothing", which is the class of bug 1a was about.

**1a-iii. The old below-the-root hole is still open, and it is not about written sides. SHOULD-KNOW.**
- The first spike's arm is kept (TestKinds.java ~258-265). A non-let statement whose asserts sit below its root
  (for example a helper call) is now planned as a product statement. Main refused it by name ("M6-M8: an assert its
  judge planned no verdict step for").
- In `planStatement`, a non-last statement that is a handle is planned as nothing ("nothing to run",
  PlanMaker.java ~706).
- `BodyPlanner.handleType` is type-driven: any Runtime- or Connection-typed value is a handle (BodyPlanner.java:342-370).
- So `if(cond, |^Runtime(..), |fail())`, which is what `assertThenValue` makes of a guarded Runtime helper, is never
  evaluated, and its assert is silently dropped.
- The previous audit flagged this as path (iv). The spike neither addresses nor mentions it.

**1a-iv. Mixed asserts do not declare their judge's-road statements to the planner. SHOULD-KNOW.**
A mixed assert has some sides written and some kept on the judge's road.
- `TestKinds` declares only the written reads (`program.addExtension(.., reads non-constant)`).
- `plannedAhead()` skips the assert, because `at(i)` answers null for a written assert (HostAsserts.java:644).
- So the planner's catalog-registration placement, and its final "no seed step ahead" check, never see a kept
  side's SQL.
- Exec still declares them at run time (`TestRun` builds callbacks from `TestPlan.statements`), so nothing is refused.
- The risk: on a run with no preload, a kept side that reads the catalog could read it without the model's rows,
  and nothing raises. The corpus preloads, so it cannot show this. Not measured.

**1a-v. The kept sides are still judged. NOTE.**
- The kept kinds are identity of instances, instances, message join, own environment and effect. They go through
  `JudgePlans.plannedSide` exactly as on main (HostSides.java:262). Their verdict step is placed by the root-assert arm.
- `writable` (HostSides.java:191) refuses nothing. It routes. A kind the judge's road cannot plan is refused there,
  as on main.
- The one side the written road refuses that the judge's road would have kept is cause B (an `execute(...)` side).
  `writable` has no rule for it, so the body went from pass to refused.

## 2. The vacuous-pass measure

- **What it counts.** `SpikeVerdictCount` (measure-only) writes one row per body: reported verdicts, verdicts in the
  plan's steps (a branch counts its larger arm), the shape's root asserts, `direct` (`assert*` calls in the test
  function's own protocol body, lambdas and lets included), and `reached` (`direct` plus asserts through user
  functions).
- **What "vacuous" means here.** Reported is below planned, below root asserts, or below `direct`. `reached` is
  recorded and not used.
- **What escapes it:**
  - an assert inside a helper function;
  - an assert folded away inside a helper;
  - an assert lowered into the product's SQL as a database raise (judged, but never a verdict);
  - a verdict compared against an empty side (1a-ii). The measure counts verdicts, not what they compare.
  - Asserts in a `let` or an `if` are counted. An `if` makes false alarms, not escapes.
- **The stronger evidence is the differential.** "No pass's verdict count went down against main" also catches
  helper asserts that were verdicts on main. Only one corpus body went from fail to pass (C'), and it reports 2 of 2.
- **So "0 vacuous passes" is sound for the corpus at the verdict-count level.** It says nothing about PCT or the test
  runner's suites, which were not counted, or about the paths in 1a-ii and 1a-iii. The run logs are not in the
  repository.

## 3. 1b: no flag in the planner?

**1b-i. `PlanMaker.answer` has no product caller. In practice it is a test-only core entry. SHOULD-KNOW.**
- Its one caller is `TestKinds.plan` (TestKinds.java:213, grep over all main code).
- The product's last statement goes through the private `answerOf`, not `answer`. So the record's "one function with
  two callers" means the shared helper, not the public entry.
- `answer` copies parts of `planStatement`: prepare, the catalog registration, `dialectOn`.
- Hence `CoreContractLedgerTest` and `thePlannerEntriesAreTheMeasuredOnesExactly` grow.
- The audit's 1b point stands in a new form. A step kind became a public method that only the test runner calls.

**1b-ii. The planner still reads "am I a test", in one more place. SHOULD-KNOW.**
- `answer` reads `state.frames().ofATestBody()` (PlanMaker.java:742). `ProgramState` builds that value from
  `kinds.answersAsATest()` (:455). It is the same flag reached another way.
- From its one caller it is always true, so its false branch is dead.
- `kinds.` reads in PlanMaker:
  - main: 14 (answersAsATest 5, catalogPreloaded 2, ownsItsTarget 3, plan 1, plannedAhead 1, targetOf 2);
  - branch: 11, plus this read, so 12 in effect.
  - The catalog reads moved to `SystemCatalog.isPreloaded` (see 1c). They were not removed.
- There is no new "is this a side" branch inside core. That decision sits in `TestKinds`, behind
  `ProgramKinds.plan`, which keeps its one call site.
- `OneSeamLedgerTest` does not list `ProgramKinds` as a hook. The guard is blind to the very hook piece 2 works
  through, and the spike's counts for it are by hand (NOTE).

## 4. 1c: the preload as "a fact of the model"

**1c-i. Not a fact of the model. It is hidden state written by a planning call, so still a flag. MUST-KNOW.**
- `isPreloaded` (SystemCatalog.java:98-101) checks `SeedMemo.preloaded` on `ctx.derived(...)`. That memo is per
  `ModelContext` instance, not process-global.
- The entry is created by `SystemCatalog.preload` (:125-140), a **planning** call (`TestPlanner.catalogPreload`),
  before exec makes the catalog.
- So the value means "someone planned a preload of this model". It does not mean "this process preloaded it", as
  its javadoc says.
- `CatalogPreloadTest` step 5 shows the gap. The trade model's preload is refused by exec, yet its memo now says
  "preloaded". Every later plan of that model names a catalog that does not exist, and is refused with a misleading
  cause.
- The value is set by a caller's choice (the corpus's runner) and branched on in five places:
  - `programmed`'s target (PlanMaker.java:438);
  - the registration (:463);
  - `systemBeside` (:970);
  - `BodyDriver.systemTarget` (:603);
  - the product's `SystemCatalog.forQuery` (:318).
- By AGENTS.md's definition that is a flag. It moved from an explicit option into implicit, order-dependent state,
  which is the "if moved behind an interface" pattern.

**1c-ii. It reroutes the product query path. SHOULD-KNOW.**
- `forQuery` is the product's route for a query or write program that reads the system store. It now answers the
  preloaded catalog for any model a preload was planned for.
- In the corpus process, such a product query used to plan the platform catalog plus a per-acquisition load. Exec
  then refused it ("a second catalog"). Now it reads the committed preload.
- That is arguably better, but nobody asked for it, and no test covers it.
- Two models in one process: each has its own memo, and the second model's preload and bodies are refused by exec
  (one catalog per process, unchanged).
- A server: no caller preloads, so nothing changes today. A future server preload would silently change every later
  query of that `ModelContext`.

## 5. 1d (measured, not built)

- Forcing `answersAsATest` on every program and moving no test proves only that coverage is missing. SPIKE.md says
  so itself.
- From the code, these product paths have no test that would move:
  - a write program (`PlanMaker.plan`, `query.writes()`) whose last statement is a value with no value, a handle,
    or `execute(...)`;
  - the placement of code around a product query's inline `execute(...)` frames (`ProgramFrames.testBody` ->
    `stampedTestCode`; the in-store or out-of-store meaning, the L3 audit's SF1 at pure/v1);
  - the one-refusal wording.
- Only the repeatable-target rule is covered (3 core tests).
- **Not disclosed (SHOULD-KNOW):** commit 56e121b1 changed every product program. A `VALUE` let now builds a
  `PlanEnv` and runs `PlanAllocations.registerHandlesIn` for any program (PlanMaker.java ~564-575), including the
  product's write programs. SPIKE.md does not list this as a product-path change.

## 6. The moved verdicts

**Cause A splits into two populations, and the record frames neither correctly. MUST-KNOW.**
I read 10 of the 18 bodies in legend-engine's sources. All 18 are in `spec/.../rcorpus/duckdb-unordered-register.txt`
(their chains have no sort).

- **(a) Seven routing tests compare a whole list, which S131 covers.**
  - The tests: `testSimpleEval`, `testEvalFunctionAsVariable`, `testCompositionInProject`, `...InGetAll`,
    `...InGetAllAndColSpecs`, `...InFilterCondition`, `...InProjectAndNestedFilter`.
  - Each is `assertEquals([12 cells], $result.values->at(0).rows.values)` with
    `let result = executeInternal(|firmProjected())` (testRouting.pure:346-480): a firm-person left join, no sort.
  - S131's door rewrite (`UpstreamTestBodies.rowsOrderFree` -> `OrderedAsserts.rewrite`) applies only when
    `OrderView` says INCIDENTAL. Here `OrderView` follows the side through the let to the user call
    `executeInternal(...)`. It is no native and no named node, so `leastOrdered` answers DEFINED at once, because
    the call returns `Result[1]`, one value (OrderView.java:316-319). The door never rewrites it.
  - The run agrees: if the rewrite had applied, the same elements in another order would pass a multiset compare.
  - **The honest verdict is a pass under S131's multiset compare.** It needs `OrderView` to see through a
    one-valued user call that wraps `execute`. That is a door fix under an existing ruling, not a new ruling.
- **(b) Eleven positional tests are truly order-dependent.**
  - The tests: forced x2, `mapping::filter`, `selfJoin` x2, `tree` x2, `enumeration` x3, `map::testSequenceMap...`.
  - Each asserts row by position (`$tds.rows->at(i).values`, e.g. tree.pure:128-129, selfJoin.pure:52-56,
    testEnumerationMapping.pure:361-363), over an unsorted project-with-left-joins.
  - No S131 rewrite helps. The door's rewrite turns each row compare into a multiset of one row's cells, which still
    depends on which row is at position i.
  - They passed on main only because of `ScanOrder.stabilize` on the judge's road (JudgePlans.java:517).
    `ScanOrder`'s javadoc calls that "a FEATURE of the assert surface, always on (positional reads over an unordered
    relation are otherwise semantically undefined)", "user design, 2026-08-29".
  - `CanonWrapSql` (:395) still applies it for the **database judge** and says "both verdict channels read one
    ordered relation by construction".
  - So the spike silently drops a user-ruled feature, for the host judge's written sides only. That opens a judge
    parity (G2) gap on positional asserts. The record's two options (the product orders by scan, or record as
    order-dependent) leave this out.
- **The ruling the user needs:** keep `ScanOrder` as an assert-surface feature or retire it, for both judges alike.
  Fix (a) under S131 either way.

**Cause B (1 test, both lanes). NOTE.**
- The side is an `execute(...)`. `writable` writes it, the product refuses it, and since it is not `atItsTurn` the
  body is refused by name.
- It is loud, but it is a pass lost to spike debt. A `writable` rule (keep a frame-run side on the judge's road, as
  effect sides are kept) would have avoided it.

**Cause C' and C'' (H2 list reads). NOTE.**
- The product's lowering writes what the judge's side road could not. 2 of 2 verdicts are reported.
- A real gain, consistent with AGENTS.md's "lite's H2 dialect does not write it yet".

**Cause G loosens a refusal on the judge's road too. SHOULD-KNOW.**
- `PrintedSides.serializedText` (:136-141) and `SideShapes.objectsShape` now accept any row count other than one as
  "one object per row" (`objectPerRow`).
- Main refused that ("the side holds N rows"). Now a judge's-road defect that returns several rows is silently read
  as an array.
- It is a content sniff where the read's own `TdsResult` shape (OBJECTS) could decide. That is an invariant-4 concern.

**Cause I (batching). NOTE.**
- Written sides are no longer fused by `HostSideBatching`, so there are more statements per body.
- The timing evidence is one run each, which SPIKE.md admits is noise.

## 7. Guards

- **The count does not add up. NOTE.** "17 red = 7 measure + 4 shrinks + 7 grows" sums to 18. `OneSeamLedgerTest`
  is in both the shrinks and the grows.
- **Grows that the design needs:**
  - `PlanMaker.answer` as a planner entry, in both `CoreContractLedgerTest` and `thePlannerEntries...`, unless the
    written side ever becomes a product feature;
  - the broad catch in `TestKinds` (F2). It could be narrowed to `LegendError` and `DataError`, since
    `Failures.planned` rethrows everything else.
- **Grows that are spike debt:**
  - `TypedPrinted$Print` 5 -> 7 (`JudgePlans.read`, `HostAsserts.completed` repeat the judge's road's reads while
    two roads exist);
  - `SideShapes` +19 lines and the value site, and `thePrintDoorPlansAndRunsNothing` (the edge's print door now calls
    a `testexec` class): all from the graph-row sniff;
  - `SystemCatalog.catalog` / `isPreloaded` in the core contract (1c's design).
- **Moved behind an interface, by AGENTS.md's own test:**
  - the catalog preload (1c-i);
  - the test flag in `answer` (1b-ii);
  - the refusal of several serialized rows, now a sniff that answers (G).
- `ProgramKinds` is not a measured hook. "Hooks 25 = pin" therefore says nothing about piece 2's main hook.

## 8. F2 for written sides

- **The exact rule** (TestKinds.java ~214-225; HostAsserts.java:584; Failures.java:35-54):
  - when `PlanMaker.answer` throws any `RuntimeException` for a written side, `Failures.planned` keeps it only if
    `atItsTurn(e)` holds. That means an `AssertFailed` with no unjudged reason, **any** `DataError`, or a
    `LegendError` whose record code is a `CompileKind` with `atRun()`;
  - a kept error becomes a raising verdict step at the assert's place, and the assert's later sides are not planned;
  - any other error is rethrown, and the body is refused.
- **Does it break invariant 4?** Not as a new mechanism. It is main's judge's-road catch
  (`HostAsserts.planAssert`, main ~line 345) applied to a new caller. It decides by a ruled code list, never by a
  default.
- **Two real differences. SHOULD-KNOW for the ruling:**
  - it now converts errors raised by the **product planner** (any `DataError` included) into run-time raises;
  - the catch runs after `answer` may already have changed the program: staged-table effects, the catalog
    registration and `state.prepared(st)` can all be left behind with no read.

## 9. The deletion list (~1,050 lines, ~220 in core)

- The test runner's share is a credible upper bound. File sizes match: JudgePlans 621, BodyDriver 821,
  HostSideBatching 209.
- **The core share is overstated.** `SidePlanner.over` and `overSides` are the database checker's product lowering
  of an assert's condition (AGENTS.md's equality rule names them). They are called from `DatabaseJudge` (6 calls) and
  `DatabaseAsserts`, and they are not side road. At most `prepare` and `staged` (about 50 of 114 lines) and
  `BodyPlanner`'s side helpers would go.
- **What blocks the deletion:**
  - the database judge (`SidePlanner.staged` through `BodyDriver`);
  - the 10% of kept sides (causes D, E, F);
  - branches, `assertError` and carried sides;
  - the `ScanOrder` ruling above;
  - deleting `HostSideBatching` means accepting more statements per body (cause I).
- The net today is +646 / -131 lines.

## The user's rulings, as this audit sees them

1. **`ScanOrder`:** keep it as an assert-surface feature or retire it, for both judges alike. The 11 positional
   cause-A tests depend on it.
2. **Cause A's 7 routing tests:** no new ruling needed. Fix `OrderView` so S131's rewrite sees through a user call
   that wraps `execute`.
3. **1c:** accept the preload as state written by a planning call on the model and read by product routing, or
   require an explicit product caller and option.
4. **F2:** accept that errors from the product planner on a written side (any `DataError`, `CompileKind.atRun`)
   raise at their turn.
5. **The 1d forks and causes D, E, F:** as SPIKE.md lists them, each still needing tests where it bites.
