# Independent audit: build 3's follow-ups, d1057719 and eb068a9a (origin/claude/build-noplantext-f4703r)

Read-only: I edited no file in the repository, ran no Bazel and no test, and did not read
`builds-2026-12-04/build-3-follow-ups.md`. Where a claim lives only in that record, I judge it from the commit message
and say so. Line numbers are at eb068a9a unless noted. The base is the working branch's bb6eb29c.

Ledger counts: I re-ran JavaEvalLedgerTest's counting rule (strip `/* */` and `//`, count non-blank lines) on these files:
FramePlanner 167 -> 166 (the pin is right), SqlTextAtTheDoor 864 -> 864 (the pin is right).

## 0. The eight items

The earlier audit (`audit-build-3-fixes.md`) has no list numbered 1 to 8. The numbering below is the author's, from the
two commit messages. Each item is tied back to the earlier audit's finding.

| # | Earlier finding | Verdict | Evidence |
|---|---|---|---|
| 1 | F1b: PlanHandleOnLitesTestDoorTest's javadoc contradicts what was measured | FIXED | test-runner `PlanHandleOnLitesTestDoorTest.java:23-32,87-89` now says that without Y all four shapes are refused by the body-class rule, which matches the measurement. |
| 2 | F3b: S427's sentence is untrue for a plan executed with values | PARTLY FIXED | `StepAfterInlining.java:47-58` (the new sentence), `:85-89`; `FramePlanner.java:80-93` (`executedBuild`), `:140-143`. Fixed for a build written in place, which is tested. See F-2 (a let-bound build) and F-3 (the same untruth remains for a bare or navigated handle at the same door). |
| 3 | F2a: the S427 cell did not describe Y and stated an unruled narrowing as fact | FIXED, with caveats | `SEMANTICS_REGISTER.md` S427: the cell describes the branch without Y and has two PENDING paragraphs (Y; Z's let/helper narrowing). Caveats in F-5. |
| 4 | F1a/F6: no test reaches the planner's own refusal of a handle in a test body | PARTLY FIXED | New `PlanHandleAtACompatibilityDoorTest` reaches it at a compatibility door. For the two S427 cases it cannot tell the planner from the resolver (F-4). Lite's doors still have no such test, which follows from Y's design. |
| 5 | F-Y1: ElementConsumptionTest's three checks were pinned nowhere | FIXED | `ElementConsumptionEditionTest.java:193-201` restores the three checks of the pre-Y test (a5406b38^ lines 120-128) word for word, typed in PURE. `ElementConsumptionTest.java:120-125` javadoc corrected. |
| 6 | Y cannot be reverted cleanly | PARTLY FIXED, unverified | Written out in the record, which I did not read. The commit message's numbers are stale (F-6). |
| 7 | Text: NativeFn javadoc, the NOTE's count, the Intrinsic attribution, the merge note | MOSTLY FIXED | `NativeFn.java:37-46` (misses one thrower, F-8); NOTE `:97-105` (F-7); `SystemJavaEvalLedgerTest.java:671-672` (fixed); Intrinsic: record only, not checked. |
| 8 | First audit's F3: `"plan".equals(g.flavor())` in the core planner | FIXED | `TypedTestDataGen.java:21,29-37`; all five readers compare the enum (listed in section 2). No string flavour literal is left (git grep). It costs a contract pin rising (F-1). |

Still open from the earlier audit and not addressed: F3a (a let-bound build reaching `checked` is pinned by no test);
first audit's F10 (`AGENTS.md:214` names `planner.AfterInlining` and `:220` names `StepAfterInlining.REFUSING`, both
deleted; the owner's file, so the edit is theirs to make); first audit's F8 (Z's toDDL narrowing, now honestly PENDING in
the register, but it has already landed on the working branch without a ruling).

## 1. Findings

### F-1 MUST-FIX: a guard pin moved UP without the owner's word
`CoreContractLedgerTest.java:192-196`: `CONTRACT_MEMBERS` 1368 -> 1370 (test-runner reads `Flavor#PLAN` in BodyClass and
`Flavor#SEED_STRING` in GeneratedTestData). The comment says "PENDING THE USER'S WORD", but the number was simply raised
so the build goes green. By the stated rule, a dated note by a session is not the owner's word. Either:
- put it to the owner before the merge; or
- rework it so the contract does not grow. For example, BodyClass could ask the core's own `noValueOfTheCores`, or the
  core could expose one predicate that the test runner already reaches.

The commit title flags it, which is honest. It is still an upward move as committed.

### F-2 SHOULD-FIX: the new sentence's let-bound arm is untested, and may give S427's sentence
`executedBuild` (`FramePlanner.java:90-93`) accepts a build bound by a let. Wherever the let statement
`let p = executionPlan(...)` survives into the body `StepAfterInlining.checked` walks, `refuseAny` meets
`noValueOfTheCores(executionPlan)` in the let's value first (`StepAfterInlining.java:76-78`). It then throws S427's
sentence before the execute statement's new check is reached. That is the very sentence item 2 calls untrue for this
shape. Whether the let survives depends on the road (earlier audit F3a). Only the in-place shape is tested
(`PlanHandleAtACompatibilityDoorTest:137-141`). Add a let-bound-with-values case and pin its sentence.

### F-3 SHOULD-FIX (put to the owner): the compatibility-door test pins S427's sentence where it is as untrue as item 2's case
`PlanHandleAtACompatibilityDoorTest:127-135` pins `NOT_A_USERS_TO_CALL` exactly at the harness door, for a bare handle
and for a navigated one. That sentence says "legend-engine refuses a query or a model that calls one when it compiles it
... and so does this door". At this door:
- `executionPlan` types (`PlanHandles` admits it in PURE and ENGINE), so this door does not refuse it at compile;
- legend-engine's own Pure tests evaluate `executionPlan(...)` and navigate `.rootExecutionNode` with no error.

That is exactly the reasoning item 2 used to give execute-with-values a sentence of its own. The fix applied it to one
shape and wrote the same untrue sentence into a new exact pin for the other two. This is the earlier audit's deferred F5
item ("and so does this door"), still open. The new test now makes the untrue wording a pinned behaviour.

### F-4 NOTE: "what the PLANNER refuses" is not proven by the two S427 tests
`StoreResolver.java:657-660` throws the same exception class (`NotImplementedException`) with the same constant. If
`StepAfterInlining.checked` stopped refusing a handle, the resolver would likely make both tests pass anyway. So this
javadoc claim is not proven: "this is the one place a test body reaches the planner's own refusal of a handle"
(`PlanHandleAtACompatibilityDoorTest:21-22`). The third test does pin the new sentence. Without the new code in both
`refuseAny` and `chain`, the message would be S427's and the test would fail.

### F-5 SHOULD-FIX / NOTE: the S427 cell
- SHOULD-FIX: "PENDING THE USER'S WORD (build 3's commit Y, a5406b38, ..., one commit a revert undoes)" is misleading
  for the owner's decision. Y was already not cleanly revertable (earlier audit). d1057719 makes it worse:
  - it edits `ElementConsumptionTest`'s javadoc over Y's lines, so a revert conflicts there;
  - it raises the parser floor again.
- NOTE: the list of places that throw the sentence (the planner's step and the resolver) is incomplete. It leaves out
  `FramePlanner.chain`, `BodyPlanner.java:319-321`, `Seeds.ddlTexts`, `NoUpstreamPlans` and, with Y, `PlanHandles`.
  Not false, but the NativeFn javadoc lists them and the register does not.
- NOTE: a RULED row now holds two PENDING paragraphs. One of them, Z's let/helper toDDL narrowing, is already merged into
  the working branch (bb6eb29c). Recording it is correct. The underlying difference still has no ruling.

### F-6 SHOULD-FIX: the instructions for a "no" to Y are stale (from eb068a9a's commit message)
The message says a revert takes "the parser floor's ... 3405 -> 3399". But d1057719, the earlier commit, had already
raised the floor to 3411 (`ratchets.tsv:70`, `PeRatchets.java:264-268`). After a revert of Y the floor would read
3411 -> 3405, not 3405 -> 3399. The list ("the two lite-door tests") also does not name `ElementConsumptionTest`, whose
javadoc now conflicts. I did not read the record; if it already says 3411 -> 3405 and names the conflict, this falls away.

### F-7 NOTE: the NOTE's corpus claims are not reflected in any checked-in roster
`engine-plan-generator-NOTE-2026-12-04.md:97-105` says six tests "become not offered" and that `twoDBRenameColumns` and
`testPersonToFirmUsingProject` "now fail by the same sentence". At eb068a9a:
- both of those are still in `spec/src/test/resources/rcorpus/{duckdb,h2}-skipped-roster.txt:1-2`;
- `testToSqlGenerationFirstDayOfWeek` is still in the accepted rosters;
- `testSQLCommentsInPlan` and others are PASS in `spec/src/test/resources/edge/corpus_*_host_judge-host.tsv`.

The rcorpus rosters were last touched 2026-12-03 (1560db35). This is build 3's own regeneration debt, not this diff's,
but the sentence states as fact an outcome that no pinned file shows. I could not verify it without a corpus run.

### F-8 NOTE: smaller text points
- `NativeFn.java:37-46`: the list of throwers misses `BodyPlanner.prepare`'s refusal (`BodyPlanner.java:319-321`). The
  sentence's own "and so does this door" is still there (F-3).
- `StepAfterInlining`'s class javadoc (`:13-21`) still names only S427's sentence and the one exception; it does not
  mention the new sentence.
- `ElementConsumptionEditionTest` sits in the `com.legend.testplan` package inside compatibility's tests and reaches
  test-runner members that are package-private: the `ElementConsumption` constructor, `consumedElementLet`,
  `elementOnlyLet`, `BodyClass.systemClasses`. No guard covers the test runner's package-private code: the guard
  measures only the core's. There is precedent (BodyRouterParityTest sits in the same package). Recorded so it is a
  known reach.

### F-9 NOTE: the body-class rule now admits a body with an execute-with-values
`relationRooted` reads `executedBuild` (`FramePlanner.java:105`) whatever the values are. A body holding such an execute
is now admitted by the body-class rule and refused by the planner's new sentence. Before, the class rule refused it
first: "the program road does not plan this body". It is a refusal either way: no answer changed, and the exception type
is the same. Any corpus test of this shape changes its failure message. The author says none reaches it; no roster
regenerated here shows it either way.

## 2. The hidden-switch checklist (main code of the diff)

Main files changed: `NativeFn` (javadoc only), `GenerateTestDataChecker`, `GeneratorSplice`, `TypedTestDataGen`,
`FramePlanner`, `StepAfterInlining`, `BodyClass`, `GeneratedTestData`.

1. **New interface, abstract class or function-typed member: none.** `planValuesNotBound()` and `executedBuild` are
   static.
2. **New enum: `TypedTestDataGen.Flavor {GENERATE, PLAN, SEED_STRING}`. It is not a flag.**
   - Where its value comes from: it is written only in `GenerateTestDataChecker.java:57,89,106`. That checker is reached
     only from the Typer's switch on the native called (`Typer.java:1092-1098`: GENERATE_TEST_DATA,
     GENERATE_SEED_DATA_STRING, PLAN_TEST_DATA_GENERATION). So the value is which function the program called. No door,
     harness or edition sets it.
   - Who branches on it:
     - core: `StepAfterInlining.java:71-72`, `GeneratorSplice.java:153,659`;
     - test runner: `BodyClass.java:1070`, `GeneratedTestData.java:92`.
   - It is the same discriminant as the old String, with the same three values and the same readers, in a stronger type.
     It was data about the program before and it still is. The earlier audit offered "give the node a typed kind" as a
     fix, and that is what was done.
   - It has no behaviour (no methods).
   - It is literally a new enum, which the owner's standing rule names. It does not change who-is-asking behaviour, so I
     grade it NOTE. Its cost is F-1.
   - Other new branch values: `noValues` (`FramePlanner.java:83-84`) is derived from the typed tree, so it is not a flag.
3. **`instanceof` of a type only compatibility implements, outside compatibility: none.** `TypedTestDataGen` is the
   core's own node.
4. **"What am I" methods, comparisons with a door or style, do-nothing objects: none.**
5. **Reads of the edition outside the type-checker: none new.** `timestampText`'s edition read already existed, inside
   the type-checker.
6. **Name comparisons that select behaviour:** five string-literal comparisons removed. The `PlatformTypes.EXECUTION_PLAN`
   and `EXECUTION_PLAN_EXECUTE` FQN comparisons in `FramePlanner:91,104,139` and `StepAfterInlining:84` were moved, not
   added. They name a platform function, not a door.
7. **Catch-and-continue, default arms, if-absent-assume:** none new. `execute.args().size() < 2` counts a missing values
   argument as "no values" (`FramePlanner.java:83`). That is the same as before (`> 1 &&`), and the native has one
   3-argument signature.
8. **Guard rows:** `CONTRACT_MEMBERS` went up by 2 (F-1). The FramePlanner pin went down by 1. The parser floor went up,
   which tightens it and falls under the owner's standing "parser bumps are always okay". No rule was loosened.

## 3. Guard pins and lists

| File | Before | After | Direction | Status |
|---|---|---|---|---|
| `CoreContractLedgerTest.CONTRACT_MEMBERS` | 1368 | 1370 | UP | marked PENDING but made (F-1) |
| `CoreContractLedgerTest.TEST_ONLY_DOORS` | 253 | 253 | unchanged | the Flavor constants are also read by the core, so they are not test-only; consistent |
| `JavaEvalLedgerTest` FramePlanner.java | 167 | 166 | down | I measured 166 |
| `SystemJavaEvalLedgerTest` SqlTextAtTheDoor.java | 864 | 864 | comment only | I measured 864 |
| `PeRatchets` / `ratchets.tsv` own_corpus.matched | 3405 | 3411 | floor up (tightening) | dated, under the owner's standing word |
| `compatibility/test-runner/tests.bzl` | - | +2 sources | list | both new tests have a target, under both doors' runs |

## 4. The new refusal (question 4)

- **Same on every door?** Yes: no branch on who is asking. One constant, thrown in two planner places (`refuseAny` and
  `chain`). The only edition difference comes from Y: on lite's doors `executionPlan` is refused earlier, at TYPE, so the
  new sentence can be reached only where an edition admits the handle (the compatibility doors).
- **Did an answer change?** No. The old behaviour was a refusal too: S427's sentence since F3, and the "parametersValues
  binding pending" NotImplementedException before that. The only changes are the message and, through relationRooted,
  which rule refuses first (F-9).
- **Is it tested?** Yes, exactly, for a build written in place (`PlanHandleAtACompatibilityDoorTest:137-141`; the
  sentence is written out in the test, so drift in the constant is caught). Not tested for a let-bound build (F-2).
- **Is it a difference from legend-engine?** Legend-engine runs such a plan. This is a lite gap that existed before,
  re-worded; no new meaning difference.

## 5. The tests (question 5)

- **`PlanHandleAtACompatibilityDoorTest`:** exact class and exact message. Not vacuous. But for its two S427 cases it
  cannot tell the planner from the resolver (F-4), and it pins a sentence that is questionable there (F-3).
- **`ElementConsumptionEditionTest`:** a positive `assertTrue(consumedElementLet(0))` plus the two negatives, typed in
  PURE (`TypedQuery.inEdition` re-types lazily, so Y's LITE refusal is not hit). Not vacuous; it matches the pre-Y test.
- **`ProductStatementsTest`:** a mechanical update. **`PlanHandleOnLitesTestDoorTest`** and **`ElementConsumptionTest`:**
  javadoc only.
- I did not run any of them.

## 6. The documents (question 6)

- **`SEMANTICS_REGISTER.md` S427:** true of eb068a9a once read as "the cell is the branch without Y, plus the PENDING
  paragraphs". The exceptions are "one commit a revert undoes" and the incomplete list of throwers (F-5).
- **`engine-plan-generator-NOTE`:** the count and the split (five passed, one accepted divergence, two skipped) are
  consistent with the build. The "now fail" claim is not reflected in any roster at eb068a9a (F-7).

## 7. Verdict

There is no hidden switch. The typed flavour is data about the program, not a flag. One rule is broken as committed: the
contract pin rose without the owner's word (F-1). Item 2's principle is applied to one shape only (F-2, F-3), and the
record's revert recipe is stale (F-6). Everything else is fixed or is a note.
