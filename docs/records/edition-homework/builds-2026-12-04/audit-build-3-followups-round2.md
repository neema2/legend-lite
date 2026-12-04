# Independent audit: build 3's follow-ups, round 2 (eb068a9a -> a5704809, origin/claude/build-noplantext-f4703r)

Read-only. No file in the repository edited, no Bazel, no state-changing git (one `git ls-remote` to confirm the two
side branches exist). Fix commits 1e0d01de (F-1) and 11404222 (F-2 to F-6, item 4); a5704809 is the record only;
b646a822 merges documents only. I formed the findings below before reading `build-3-follow-ups.md`, then checked its
claims (section 6).

## 1. F-1: the pin and the typed flavour

- `CoreContractLedgerTest.CONTRACT_MEMBERS` is 1368 at the head. `git diff bb6eb29c HEAD -- CoreContractLedgerTest.java`
  is empty: the file is byte-identical to the merge of build 3, note removed.
- `git diff bb6eb29c HEAD` is EMPTY for all five files asked about: `TypedTestDataGen`, `GenerateTestDataChecker`,
  `GeneratorSplice`, `testplan/BodyClass`, `testplan/GeneratedTestData`. `ProductStatementsTest` is identical too. The
  enum `TypedTestDataGen.Flavor` is gone; `git grep '\.flavor()\|Flavor\.'` finds only the five String readers
  ("generate" x2, "plan" x2 incl. the new `planHandle`, "seedString") and the three String writers.
  `StepAfterInlining` at 1e0d01de differs from bb6eb29c only by the kept item-2 code (`PLAN_VALUES_NOT_BOUND`).
- Other pins, ledgers, allowlists in the delta: none moved. The only guard file touched is `CoreContractLedgerTest`
  (1370 -> 1368, DOWN, a restoration). I re-counted JavaEvalLedgerTest's rule: FramePlanner 166 -> 166, BodyPlanner
  290 -> 290 (both pinned, both match). `StepAfterInlining` grows 58 -> 65 code lines; it has no line pin (only a
  closed class register), so nothing had to move. The parser floor stays 3411 (the new tests reuse the same model).
  `PLAN_NOT_A_VALUE` is referenced by core main only; outer modules name it in comments, so count 9 and count 5 do not
  move.
- **F-1: FIXED.** The typed flavour is truly out; the first audit's F3 (a String label compared in the core planner) is
  reopened as a consequence, and is offered to the owner on `claude/build3-flavour-f4703r` (exists, 1d599f3e). NOTE.

## 2. F-3: the new sentence

**What decides which sentence.** `StepAfterInlining.refusalOf(call)` (package-private, planner):
`planHandle(call)` (a `TypedNativeCall` of `meta::pure::executionPlan::executionPlan`, or a `TypedTestDataGen` whose
flavour is "plan") or a `TypedNativeCall` of `meta::pure::executionPlan::execute` -> `PLAN_NOT_A_VALUE`; else S427's
`refusal()`. Every input is the refused node's kind: a fact of the program. No door, edition, style, harness, options
field or "what am I" is read. Tenet 6 holds.

**One place or copied.** One chooser, called at the three planner throw sites (`refuseAny`, `BodyPlanner.prepare`,
`FramePlanner.chain`). The resolver's `executionPlan` case hard-codes `PLAN_NOT_A_VALUE`: a second spelling of the
same decision, but its case only ever sees `executionPlan`, and the resolver cannot reach the planner's package. NOTE.
`PlanHandles` (commit Y) throws S427's sentence for the same node at TYPE on lite's edition: the one reader the edition
rule allows, a different phase. Consistent with the rules.

**Is it TRUE wherever raised?** "an execution plan is not a value lite computes: the one use of a plan lite plans is
execute of a plan executionPlan builds, with no parameter values, run as that plan's query".
- True at both compatibility doors and at legend-engine's API door, where the ENGINE edition admits `executionPlan` and
  the planner plans `execute(executionPlan(...))` with no values.
- True on lite's doors in the register's ruled state (without Y).
- **Not quite true on lite's doors WITH Y** (N-1 below): `planTestDataGeneration` is not edition-gated (only
  `PlanHandles` gates `executionPlan`; `GenerateTestDataChecker` types the plan generator in every edition), so its
  plan reaches `refusalOf` on lite's doors. There, with Y, lite plans NO execute of an `executionPlan` build (it is
  refused at TYPE), so "the one use of a plan lite plans is ..." states a use lite's door refuses. `NativeFn`'s javadoc
  and the S427 cell say the plan sentence is raised "where legend-pure's and legend-engine's editions type it", which is
  wrong for `planTestDataGeneration`. Untested either way (nothing runs `planTestDataGeneration` at a door).
- Residual of the old F-3 (N-2): S427's sentence ("legend-engine refuses ... when it compiles it ... and so does this
  door") is still raised at the harness door for the TEXT functions (`toSQLString`, `planToString`, DDL generators),
  which legend-engine's own Pure tests call (the S427 cell says so). The fix applies F-3's reasoning to plans only. The
  record's section 4 proposes a new wording, pending the owner: known, not hidden.
- Trade-off (N-3): at legend-engine's API door, S427's sentence WAS true for `executionPlan` (legend-engine refuses it
  at compile, the register's evidence); it is replaced there by a sentence that says nothing of legend-engine. Choosing
  by door would break tenet 6, so this is the right side of the trade; the owner should know (S-1).

**Did any answer change?** No. Code changes: three `refusal()` -> `refusalOf(x)` under unchanged conditions; the
resolver's constant swapped; `noValueOfTheCores` refactored into `... || planHandle(call)`, logically equal to the old
expression; the flavour back to Strings with matching writer/readers. Same exception class
(`NotImplementedException`) everywhere. Nothing in main code reads the sentence (`git grep "user's to call"` outside
tests finds only `NativeFn`); `PlanAllocations.noLineageRows` classifies by class, not message. No shape moved from rows
to refusal or back; only the message of refusals that already existed.

## 3. The corpus claim "29 tests changed message only"

The code supports it: every path that now raises `PLAN_NOT_A_VALUE` raised `NOT_A_USERS_TO_CALL`, same class, under the
same condition, before. A verdict could move only where a body matches the refusal's text (an `assertError` with an
expected message); legend-engine's tests expect legend-engine's text, which neither lite sentence equals, so both fail
alike. No checked-in roster or golden carries either sentence. I could not run the corpus.

## 4. The tests

- `PlanHandleAtACompatibilityDoorTest` (5): exact class, exact message, and frame 0's class
  `com.legend.planner.StepAfterInlining`. Not vacuous: an empty stack fails with an index error; a wrapped or
  re-created exception fails the class or frame check. All three planner sentences are constructed inside
  `StepAfterInlining` (`refusalOf`, `refusal`, `planValuesNotBound`); the resolver constructs its own in
  `StoreResolver`, so frame 0 tells them apart. Item 4 is **FIXED**. Brittle only in the sense that it pins where the
  exception is built (moving the constructor into a helper class fails it, loudly). Sound. NOTE N-4.
- F-2 (`aPlanBoundByALetAndExecutedWithParameterValues...`): exact VALUES sentence and planner frame. If the let's
  `executionPlan` were refused first (the earlier audit's worry), the message would be the plan sentence and the test
  would fail. So it does settle F-2. The companion no-values test requires `passed()` with one verdict over two seeded
  rows, so it is not vacuous. **F-2 FIXED** (by test; no code change, as claimed). The record says the 5 tests pass on
  the no-Y commit; I did not run them.
- `BodyRouterParityTest` (3 sites), `DatabaseHalfDe5Test` (1): `contains` of the new sentence's opening plus outcome
  conditions. Weaker than exact, not vacuous. They also pin that in a body holding both a plan (in a let) and a text
  call, the plan is refused first: walk order, a program fact.
- `ProductStatementsTest.aTestDataGenerationsPlanIsRefusedByName` (N-5): its comment still says the planner's refusal
  names the generator's plan by S427's sentence; the generator's plan now gets the plan sentence, and no test asserts
  `refusalOf` on a `TypedTestDataGen` "plan" node, though the test sits in the planner's package and could.

## 5. Hidden switches

None added. New members: `NativeFn.PLAN_NOT_A_VALUE` (a String constant), `StepAfterInlining.refusalOf`
(package-private), `planHandle` (private). No boolean, enum (one removed), "what am I" method, do-nothing object,
compatibility-type identity test, catch that converts errors, or default arm. The `instanceof` tests are of the core's
own typed nodes. The "plan".equals(flavour) compare now also picks a sentence: program data, the pre-existing string
label (N-6, the reopened first-audit F3).

## 6. The documents, and the author's record checked

- S427 cell: F-5 fixed ("not a revert alone ... one prepared and tested commit on `claude/build3-no-y-f4703r`"; the
  branch exists at 19df9aef as stated). The S427-sentence thrower list now names only `checked`, dropping
  `BodyPlanner.prepare`, `Seeds.ddlTexts`, `NoUpstreamPlans`, `PlanHandles`: still incomplete (NOTE, carried from F-5).
  "One sentence naming the functions" followed by the plan's own sentence is explained in the same cell. The
  edition claim for the plan sentence is wrong for `planTestDataGeneration` (N-1).
- F-6: record section 8 gives 3411 -> 3405 and names the right conflict (`ElementConsumptionTest`). Fixed.
- **Record section 4 is now stale (S-2):** "All eight fail with S427's sentence on both lanes" and "the rosters'
  witness 'are not a user's to call' holds". Five of those eight (`testSQLCommentsInPlan`,
  `testDatabaseConnectionSQLPopulation` and its `Legacy` twin, `testPersonToFirmUsingFromProject`,
  `testPersonToFirmUsingProject`) are in section 9's own list of 29 that now fail by the plan's sentence. The record
  contradicts itself, and a future S467 roster keyed on the old witness would not hold for them.
- Section 9 says the plan sentence's wording is the owner's to rule, but `FOR-THE-USER.md` on this head does not name it
  (`git grep "not a value lite computes|PLAN_NOT_A_VALUE|F-3"` on it and `PROGRESS.md` finds nothing). (S-1)

## 7. Scope

Everything in the code delta serves F-1, F-2, F-3, F-5, F-6 or item 4. The one step beyond what was asked: F-3 was
graded "SHOULD-FIX (put to the owner)", and the author changed the product-visible refusal text (all doors, the
legend-engine API door included) and marked it pending, instead of only putting the question. It is a refusal
wording, not an answer, it is marked PENDING in the register and the record, and it is cheap to revert (one constant,
one chooser). Acceptable, provided it reaches the owner's list (S-1).

## Findings

| # | Grade | Finding |
|---|---|---|
| S-1 | SHOULD-FIX | `PLAN_NOT_A_VALUE` lands on every door before the owner's word. That includes legend-engine's API door, where S427's sentence was true. It is not on `FOR-THE-USER.md`. Add it there with the trade-off (N-3) before or with the merge. |
| S-2 | SHOULD-FIX | Record section 4 says all eight "not offered" tests fail by S427's sentence and that the "are not a user's to call" witness holds. Five of them are in section 9's 29 that moved to the plan sentence. |
| N-1 | NOTE | `planTestDataGeneration` types in every edition, so its plan reaches `PLAN_NOT_A_VALUE` on lite's doors. With Y, "the one use of a plan lite plans is execute of executionPlan's build" is untrue there. `NativeFn` javadoc and S427 say the plan sentence is raised "where legend-pure's and legend-engine's editions type it", which is inaccurate. Untested. |
| N-2 | NOTE | F-3's reasoning still applies to the text functions at the harness door (S427's "and so does this door"). The proposal is pending in record section 4. |
| N-3 | NOTE | The resolver repeats the plan-sentence choice for its one `executionPlan` case. Trivial, and it cannot call the planner. |
| N-4 | NOTE | The stack-frame check is sound, but it pins the class that constructs the exception. |
| N-5 | NOTE | `ProductStatementsTest`'s comment is stale. `refusalOf`'s generator-plan branch is untested. |
| N-6 | NOTE | The first audit's F3 (String flavour compared in the core planner) is reopened by F-1's revert. It now also selects a sentence. The enum is offered on a side branch for the owner. |
| N-7 | NOTE | The S427 cell's list of S427-sentence throwers is still incomplete. |

## Verdict

**Ready to merge.** No MUST-FIX:
- The pin is back at 1368 and the flavour is out, byte-identical to bb6eb29c.
- No other guard moved.
- The new sentence is chosen by the refused node's kind alone, in one chooser, with no switch on who is asking.
- No answer changed: same exception class under the same conditions, so the corpus move is message-only.

The F-2 and item-4 tests are real. S-1 and S-2 are documentation and owner-visibility fixes. Make them with the merge,
not after it.
