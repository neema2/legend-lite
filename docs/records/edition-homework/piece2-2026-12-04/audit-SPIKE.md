# Independent audit: piece 2's spike (`origin/claude/spike-piece2-f4703r`)

Read-only. I read the code diff (`piece2-spike.diff`, 19 main files, +589/-202, which I confirmed with
`git diff --shortstat ... -- '*/src/main/*'`) and the files around it on the spike branch first. I read SPIKE.md only
after that. All line numbers are on the spike branch. I ran nothing, so every finding below comes from reading code.
Where a question needs a run to settle it, I say so.

Grades: **MUST-KNOW** changes a decision. **SHOULD-KNOW** is needed before the build. **NOTE** is for the record.

---

## 1. Is it really one program for the host judge?

**1a. MUST-KNOW: the planner still asks the test hook about every side, and the hook can swallow a side, which drops
its assert with no error.**
- `PlanMaker.programmed` (PlanMaker.java:486) calls `kinds.plan(state, i, stmt, last)` for every statement of the
  written body, and that includes the written sides. SPIKE.md says "No `ProgramKinds` question is asked for a side",
  and its table says "13 (none for a side)". Both are wrong as written: `plan` is asked for every side.
- `TestKinds.plan` can return `true` for a side before `planStatement` runs. Then no `PlannedStep.Read` is made for it.
  Two arms do this:
  - the frame-run arm, for a non-last statement whose root is `execute(...)` (TestKinds.java ~147-157);
  - the effect arm, for a side whose kinds are `{EFFECT}` (TestKinds.java ~189-194, `effect()` at :407, which plans
    effect steps and no read).
- `planStatement` can also return without a read. A side prepared as a store write (PlanMaker.java ~742-751) adds an
  `Update` and returns.
- `TestDoor.planned` (TestDoor.java ~219-250) places an assert's verdict step only when
  `reads.size() == sidesOf.get(a)`. No check after the loop says that every written assert was completed.
- So when a side is swallowed or planned as a write, that assert's verdict step is never placed. Nothing raises; the
  assert is simply not judged.
- Whether any corpus or PCT body takes this path was not measured. If one does, it shows up as "still passing", which
  is exactly the count the spike does not report on.
- **The build needs:** a refusal by name for a written side that `plan` intercepts or that plans no read, and a
  completeness check at the end of `TestDoor.planned`.

**1b. SHOULD-KNOW: `PlannedStep.Read` is a test concept with a product name.**
- The only producer is `PlanMaker.program(..., reads)`. Its one main-code caller is `TestDoor.planned`
  (TestDoor.java:216); `PlantedTestProgram` is a test.
- The product's own road refuses the step. `PlanMaker.products` (PlanMaker.java:300-308) throws "a product program
  holds a test door's step" for any step that is not `Product`.
- The planner also branches on `reads.contains(i)`: `answers = last || read`, `addRead`, and skipping `planLet` for a
  read. That is a parameter set only by the test planner and branched on in the core.
- By AGENTS.md's definition ("a flag is a boolean or enum value that code branches on (a field, a parameter ...)") it
  is a flag, unless "a program whose caller reads several statements' answers" becomes a product feature with a
  product caller (for example a server route answering several results). The user should rule which it is.
- It is honest that `Read` sits beside `FrameRun` and `Extension`, the two test-door step kinds `PlannedStep` already
  had. It is not honest to call it a generic product step.

**1c. SHOULD-KNOW: `PlanOption.CATALOG_PRELOADED` is a flag moved into data.**
- `TestPlanner` (TestPlanner.java ~265-268) is the only main code that sets it, from `options.catalogPreloaded()`, the
  corpus runner's preload.
- The planner branches on it in four places: PlanMaker.java:445, :464 and :472, and `besideOn` :938 through
  `ProgramState.catalogPreloaded`.
- The PlanOption javadoc says "a server holding a model". No server or product door sets it.
- The design asked for "a product planning option ... with a product caller". The spike made the option and not the
  caller. `DETERMINISTIC_AS_OF` ("the tests turn it on") is a precedent, but this is still a value only the test side
  sets, which the planner reads.

**1d. SHOULD-KNOW: deleting `answersAsATest` and `ownsItsTarget` puts the test body's rules on product programs; it
does not make a neutral rule.**
`programmed` is the product's road for WRITE programs (`PlanMaker.plan` :106-121, `NO_TEST_KINDS`). Every "one rule
for every program" therefore changes product write programs:
- **Placement.** `ProgramState(..., true)` means `ProgramFrames(testBody=true)`, so `UserCallInliner.stampedTestCode`
  runs for every program (PlanMaker.java ~459, UserCallInliner.java:276). That undoes the L3 audit's SF1 of 2026-12-03
  ("a product program's and a product query's lets are placed by the query rule", one-edition-PLAN :392, :477), which
  was made because a product write program at pure/v1 was being placed as a test body. Placement decides
  legend-engine's in-store versus out-of-store meaning (for example S462).
- **`frameAnswered`.** It is now `last || read` for every program, so a product write program ending in `execute(...)`
  answers its frame's rows. The query door refused that before. The fourth 2A audit had already named
  `frameAnswered` as "a test-program versus product flag".
- **No-value constants.** A last no-value constant now answers no row (`asATestAnswers`) on every program.
- **`CatalogReads.RUNTIME` is gone.** The product pass is now `ANY` (PlanMaker.java ~455). RUNTIME was the
  probe/plan-disagreement defect check, which threw by name at ProgramState.java:166. It is deleted without a
  replacement. Under the new `besideOn` routing, a disagreement would be routed to the catalog in silence: invariant
  4's concern.
- **Single-threaded DuckDB.** `Targets.of` (Targets.java:26-33) adds the repeatable session (DuckDB `SET threads TO 1`)
  to every in-process target, product read queries included. SPIKE.md does flag this one as the user's.

"Moved nothing" was measured on the corpus, PCT A and core. It was not measured where these rules bite: product
write programs, and legend-engine's door at pure/v1. The design says "where it changes what a product query answers,
the user rules it". SPIKE.md does not put any of the four `answersAsATest` rules to the user.

**1e. NOTE: is the one remaining `plan` question honest?**
- As a method count, 13 -> 1 is right. `ProgramKinds` holds `plan` alone; PlanMaker.java:486 is the one `kinds.` read.
- By the one-seam definition it is still a hook with a product "do-nothing" implementation (`NO_TEST_KINDS`), called
  once per statement. It carries effects, seeds, frame lets and every judge not yet written, and finding 1a shows it
  also reaches into sides.
- The design's finish line ("the planner asks nothing about whether it plans a test") is not reached, and SPIKE.md
  does not claim it is.

---

## 2. The moved verdicts

**Cause A (18 DuckDB): the explanation is right.**
- The old side road ran `ScanOrder.stabilize` on every grid side (JudgePlans.java:510-517, `assertBoundary`).
  `ScanOrder`'s javadoc calls it "a FEATURE of the assert surface, always on" (user design, 2026-08-29), and "the
  platform default stays order-honest".
- So those 18 tests passed because of an order the product does not have. It was test-only and imitated H2's scan
  order on DuckDB.
- Step 5 had already made the product target single-threaded, and the 18 still failed. That fits DuckDB's hash join
  reordering rows inside a driving row (ScanOrder's javadoc, batch 63).
- **SHOULD-KNOW:** SPIKE.md does not mention a second order feature the written sides also lost.
  `VerdictSql.inBranchOrder` (JudgePlans.java:510) reads a UNION ALL side in branch order "the order the database
  judge numbers it by (the two judges read one order)". The database judge is not moved, so the two judges can now
  read a UNION ALL side in different orders. That is a G2 (judge parity) risk the corpus did not show.
- **NOTE:** the 18 are not listed one by one in the record; it gives 3 examples.

**Cause C (13 H2 refused -> pass): not verified by the spike, and not settleable by reading. My reading follows.**
- The new `TestKinds` arm (TestKinds.java ~156-163) sends a statement to the product as an ordinary statement when its
  asserts are only below its root, it is not itself a verdict call, it is not an `assertError` root, and
  `asserts.at(index) == null`.
- Under the host judge, the statements that reach this arm are mostly WRITTEN SIDES: their `originalOf` is -1, so
  `asWritten.at` answers null. Example: `convertElement($input, newState())` from `assertConversion(...)`, where
  `newState()`'s converter registry checks itself with asserts.
- I found four ways the product can treat an assert below a root:
  - (i) `LambdaBodies.assertThenValue` rewrites a leading assert as `if(cond, rest, fail/assertRaise)`. The database
    raises, so that assert is judged. `QueryDoor.isAssert` does not count `fail` or `assertRaise`.
  - (ii) `UserCallInliner.reduceStatements` (UserCallInliner.java ~1315-1330) drops a non-let intermediate only when
    it folds to a literal structure, "a self-check whose asserts folded away". That is the compiler's fold rule. Any
    other intermediate is refused loudly.
  - (iii) A verdict native that reaches the lowering hits `Scalars.lower` -> `NoRule.explain` (Scalars.java ~2463), a
    loud failure.
  - (iv) The silent paths: a non-last statement prepared as a handle (PlanMaker.java ~737-740, "nothing to run") or as
    a literal constant (~719-728). A constant needs a fold, so it is a real check. **A handle whose arguments hold
    asserts is planned as nothing**, where the base refused it by name.
- So the 13 most likely pass for good reasons: the main `assertEquals` judged by the host from the written sides, and
  `newState()`'s guards folded by the compiler. But only (iv) and finding 1a's dropped-verdict hole are excluded by
  reasoning, not by evidence.
- **To settle it,** count the verdicts each of the 13 reports. That is the listener's verdicts or the plan's verdict
  steps, compared with the `assert*` calls the source reaches. Do it on the spike's H2 and the base's DuckDB, where
  they pass on the database judge. A pass with zero or fewer verdicts is vacuous.

**SHOULD-KNOW: the written road drops five of a side's planning inputs and refuses none of them.**
- `HostSides.plan` (HostSides.java ~189-191) turns any ask into `JudgePlans.written(a.arg())` and ignores:
  - `identity` (cause D);
  - `fold` (cause F);
  - `hook` (the judges' splice hook);
  - `at` ("a text side of a runtime-dialect form, its frame and table replaces rebound");
  - `lets` (an ask's own lets).
- Causes D and F are where this showed up. Nothing refuses a side whose `at` or `lets` is not the default, so such a
  side is planned in the body's environment: invariant 4. Each needs a refusal by name or a product meaning.

**MUST-KNOW: causes D and E are wrong answers under ruled rules. They are not open forks.**
- The equality rule says the class and the keys of a keyed class, or the identity of a keyless one, are the value.
- `assertEquals(^p::P(id=1,d=1.5D), ^p::P(id=1,d=1.5D))` "now fails" (cause D).
- The list carrier compared in order no longer is (cause E).
- These sit in the test runner's own tests, which the headline ("PCT channel A and core moved nothing") leaves out.
- "The host judge reads what the product answers" holds only if the product can answer an instance's keys or
  identity, and a list carrier, as a statement's typed rows. No product feature does that today. This is a product
  build, or a register row the user rules, before the host road can land.

---

## 3. The let and frame rules (step 2)

**`LetPlanner.Kind.HELD` (LetPlanner.java ~83-86) is general as written, test-only in practice, and exercised by
nothing.**
- In product write programs, `StagedRows.refuseLetsTheWritesChange` (PlanMaker.java ~452) already refuses a let the
  writes change. HELD can only fire there where holding and splicing give the same answer. The effects it is for,
  `executeInDb` writes, are test-only.
- SPIKE.md says so itself: "the corpus holds no body this rule changes". So HELD and `templateReads` are made, not
  proven.
- **NOTE:** the design's premise is "Pure evaluates every let once at the let". For a relation over a store
  (`#>{...}#`, or a class's `all()` chain), the let's value in legend-pure is a lazy relation, not rows. Holding its
  rows at its turn is a meaning choice that needs the pinned legend-pure source read before it becomes a product rule.
  I did not read it.
- The `templateReads` regex (ProductStatements.java ~189-202) counts a `${name}` in any written string, not only in a
  source URL. That is wider than the design's one definition of "read".

**Frames, `Recorder.again` per side:** the fourth 2A audit's finding is not reintroduced, because the database judge
was not moved.
- That finding was the database judge pasting a frame's chain twice into one fused batch statement (audit-build-2a-
  round4.md:118-131). It said of the host: "Host judge: unchanged. No frame is planned".
- **SHOULD-KNOW:** on the host road, a frame read by N sides is still computed N+1 times: the eager `Check` at the
  let, whose rows are dropped, plus once per side statement. The old road did the same.
- So the design's claim "nothing is computed twice" holds only for a single-statement database judge, not the host.
  A frame with `random()`, `generateGuid()` or an unsorted `take` read by two host asserts gives two different values.
  Pure binds it once. Either the host's frame rows are held at the let (as HELD does for relations), or this stays a
  recorded difference.

---

## 4. Timings

- **The fix is not shown to fit the design. SHOULD-KNOW.**
  - Today's batching (`HostSideBatching`, per assert) fuses an assert's already-lowered sides into one SQL statement,
    `HostSideBatch`. That is SQL composed by the test planner after the product lowered it: the side road the design
    deletes.
  - "The test planner writes an assert's sides as one statement" needs a Pure expression the product plans as one
    statement with several sides of different shapes: a relation beside a scalar, a graph, a keyed pivot.
  - No such product construct exists. The database judge's case is easier: one Boolean per assert, all of one type.
  - So the fix is either a new product feature (a statement answering several typed results) or a return to SQL
    fusion in the test planner. The spike shows neither.
- **NOTE: the attribution is plausible, not shown.**
  - Written sides are not batched (HostSideBatching.java:49-53, `plain` answers false).
  - Each written side is now a whole product statement: its own `ProductStatements.prepare`, inlining, resolution and
    lowering. Planning time is in the "pass action" seconds too.
  - The H2 base is one run (57.5 s). The spike's own DuckDB runs spread 8 s (91.0 to 99.4), so a 2.5 to 6 s H2 delta
    is near noise. "Just over its bound" is weak evidence either way.

---

## 5. What is not proven

The spike did not make or measure these. The build needs each.

1. **Branches** (`if` with asserts). They are on the old road (`HostAsserts.planBranch` passes `written=false`).
   - Exec's exception A3(b), "planned branches", belongs to a test body; "a product `if` stays the database's `CASE`".
   - Writing branches as product statements needs a product planned-branch step or a kept test step. Neither is
     designed.
2. **`assertError` and F2.** They need "a statement that fails to plan is planned as its raise at its turn" as a
   product rule. That turns a planning error into a run-time raise, which sits close to invariant 4 and needs the
   user's ruling.
   - SPIKE.md says a host side's planning error now refuses the body at planning, and that no verdict moved. That is a
     changed meaning that happened to move no test.
3. **The database judge** (step 4). Not built.
   - Still open: the failure record (a second read on failure); keyed members; raising runs; the budget split; and
     whether one statement of whole-side comparisons lowers on H2 (no LATERAL) and ClickHouse (WITH read twice).
4. **F1.** Not built.
   - The record's reasons against (b) are sound: `ResultEnvelopeSplice` already owns the read half, and `$r.activities`
     is read 97 times upstream. I did not re-count the 97.
   - (a) is a change to the product door (the query door refuses a let-bound `execute`), so it is the user's.
5. **Deleting the side road.** Not attempted.
   - "About 1,000 lines" is backed by no list. The design names about 260 lines (the `ExecEnv` side road) and about
     300 (`JudgePlans`' side planning), and leaves the rest unsized. The spike ended at net +387.
6. **`ownsItsTarget`.** Left as a fork, honestly. Both branches cost something: a single-threaded DuckDB product
   (3 core tests pin the opposite), or test-runner held sessions that run the target's loads (4 test-runner targets
   and 2 compatibility tests red).
7. **Not run:**
   - the guards ("not run as a gate");
   - PCT channel B after step 2, and once red at step 5 with "not chased";
   - the database lanes;
   - the edge's PrintedSides/F3 change for a one-object graph. `serializedText` makes an array only when
     `rows.size() != 1`, while `SideShapes.objectsShape` also does so for one row starting with `{`. Two content
     sniffs that disagree, instead of reading the plan's `OBJECTS` shape. Null objects are skipped in silence.
   - `CoreContractLedgerTest` and the one-seam ledger would likely move: the new public `PlanMaker.program(..., reads)`
     overload and `PlannedStep.Read` are new reaches from the test runner.

**Is the build order credible?** (1) host road plus rulings, (2) branches and assertError, (3) database judge, (4) F1(a),
(5) delete.
- The order is reasonable, but steps 1, 2 and 4 each wait on a product feature or a user ruling the spike did not try:
  instance identity and list carriers as product answers; planned branches; plan-failure-as-raise; a let-bound
  `execute`; a multi-side statement for speed.
- Step 3 is unsized.
- Until 1a's hole is closed and cause C's verdicts are counted, step 1 is not "as here".

---

## 6. The referee

**Not shown.**
- Edge-judged asserts (`TypedJudgedAtEdge`) keep their carried sides through `Ask.planned` (HostSides.java:189,
  `a.planned() != null`), on the old road.
- Nothing in the spike shows whether those carried sides can be read statements of the program.
- Nothing shows whether the referee's copy of a test's setup can be built from the plan's own steps. Seeds and effects
  are still keyed by the planner's step through `kinds.seeds()` and `kinds.effects()`, unchanged.

---

## 7. What is wrong or overstated in SPIKE.md

- **"No `ProgramKinds` question is asked for a side"** (step 1) and **"13 (none for a side)"**: false. `plan` is asked
  for every side and can intercept it (1a).
- **"Four of the five removed questions became a rule that moved nothing"**: moved nothing *measured*. Each of them
  puts test-body behaviour on product write programs (1d). One undoes the L3 audit's SF1; one deletes a defect check.
  None was put to the user, and "where it changes what a product query answers, the user rules it" was the design's
  condition.
- **`catalogPreloaded` as "the query's planning option"**: there is still no product caller. The javadoc's "a server
  holding a model" names a caller that does not exist (1c).
- **The verdict's headline** ("PCT channel A and core moved nothing") leaves out the test runner's own red tests:
  - D, E and F, of which D and E are wrong answers under ruled equality rules;
  - H;
  - after step 5, 4 targets red, plus compatibility tests and a red PCT channel B census.
- **Cause C "PASS"**: correctly marked "not checked". It must not be counted as a gain until the verdicts are counted.
- **"About 1,000 lines"**: no list behind it.
- **Timings**: "H2 2.5 to 6 s slower, just over its bound", against a single base run with 8 s of spread on the other
  lane.
- **Not mentioned:**
  - the `inBranchOrder` loss (judge parity);
  - the five dropped `Ask` inputs;
  - the missing completeness check on written verdicts;
  - the deleted `CatalogReads.RUNTIME` check.
- **Honest and accurate:** the scan-order cause; `ownsItsTarget` as a real fork with both costs measured; F1(b) not
  made, with reasons; the database judge not made; "what it does not show yet: that the code goes down".

---

## How far the record can be trusted

- **Trustworthy:** the measured numbers, the cause analysis of A, and its account of what was not built.
- **Overstated:** the "no question for a side" claim and the "one rule, moved nothing" claims.
- **Omitted:** several silent-skip and parity risks.

**Is "the design holds for the host judge" earned?** Only partly. The core mechanism was shown to work on root asserts
with plain sides across about 2,000 corpus bodies on two databases: write the sides as statements, plan them with the
product planner, read their rows. That is real evidence the shape is buildable. It is not earned as stated, because:
- (1a) the planner still consults the test hook per side, and a swallowed side drops its verdict in silence;
- (2) the product cannot yet answer what the host judge needs for instances and list carriers (D, E), and the 13 H2
  "passes" are unverified;
- (1b, 1c) the test-only inputs moved into `reads`, `PlannedStep.Read` and `CATALOG_PRELOADED` rather than going away;
- branches and `assertError`, half of the host judge's road, were not attempted.

A fair wording is: "the host judge's plain root asserts can be planned as product statements; the rest of the host road
waits on product features and rulings that were not attempted".
