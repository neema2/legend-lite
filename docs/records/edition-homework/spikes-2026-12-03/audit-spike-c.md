# Audit of spike C (claude/spike-c-one-print-f4703r, 6e8cd3b0..80796da3)

VERDICT: the PASS stands only with conditions. The printing half keeps its behaviour, but a real build goes red on four guards that the PASS set never ran. The change to the database judge's binding adds a second copy of the product's words, which is a value text the program reads, and it held only by convention.

## Findings, most severe first

1. GUARDS THAT GO RED (none of them is in the PASS set: they run in //compatibility/test-runner:guardrails and //test-runner:guardrails)
   a. test-runner/src/test/java/com/legend/ValueTextCensusTest.java: TestRun.java has no pin (0). At TestRun.java:284 the head adds
      `new PlanParameters.One(String.valueOf(error.getMessage()))`, so the count goes 0 -> 1 and the census reports GREW.
      This is also what the census exists to stop: Java makes a value text that the verdict statement READS (RAISED_MESSAGE).
      Until now NoEdgeRun.java held that site (pinned at 1, "moved, not added").
   b. SystemEditionReadsLedgerTest: new keys "testexec.AssertErrorRuns -> testexec.EdgeHearing.caught" and
      "testexec.TestRunner -> testexec.EdgeHearing.printed" (0 -> 1 each, so grown). The ledger's message says it "grows only on the user's
      word". Five keys shrink: BodyRun->caught and TestRunner->printedText/Lines/Integer/Boolean. The total falls, but the per-key rule fails.
   c. SystemJavaEvalLedgerTest:679: AssertErrorRuns.java is pinned at 56 stripped lines, and the head has 57. That is a growth, so the pin
      needs a written note.
   d. OneSeamLedgerTest:189: EdgeHearing is pinned at exactly 13 call sites. The head measures 10 (printed 4 -> 1), so the pin
      must be moved down in the change.

2. TestRun.java:279-284, the database judge's RAISED_MESSAGE, now `String.valueOf(error.getMessage())`
   - It is unchanged on every run a door builds. HarnessDoor.PURE and ENGINE allow only HOST (HarnessDoor.java:51-61), dressed() -> withJudges
     (HarnessDoor.java:273), and EngineProjectAudience.java:53 does withJudges(HOST). The record constructor enforces it
     (PlanningOptions.java:61-64). LITE pairs NoEdgeRun with any judge, and its caught() is the same expression.
   - It is a convention, not a type. The hearing and the options are independent arguments of TestExecution.runProgram, and
     ExecuteOptions.NONE.withStyle(UPSTREAM) allows every judge. Tests already pair AppealRun with such options:
     DatabaseHalfDe5Test.java:54-82, GeneratedTestDataProgramTest.java:563-564, BodyRouterParityTest.java:2329 and
     MixedRunRefusalTest.java:46. They are kept on HOST only by their own choice of judges.
   - The new risk: under BOTH with an edge hearing, the host half now uses PureMessages.compile and the database half uses getMessage,
     so the judges disagree (G2). Before, both halves asked one hearing. The product's words are now written twice (NoEdgeRun.caught
     and TestRun), and any future change of lite's words must touch both, or the judges diverge.
   - Smallest fix: revert the TestRun hunk. Caught then stands at 2 call sites, which is the honest count. Otherwise, make the edge's
     hearings refuse a plan whose judge() != HOST in open() (edge code, no flag in the runner) and have both sites call one function
     for the product's words.

3. EdgeHearing.java:64, `Rows printed(TestPlan.Side.Printed, Rows)`: this is a user-ruled hook, and its contract is weakened.
   - On 2026-11-29 the user's word on this hook was "at least make it all strongly typed both ways in and out". The four members
     returned String, List<String>, long and boolean. The new member returns untyped List<List<Object>>, and the edge now mints the
     column facts the host judge types the side by (PrintedSides.java value(): "value", the type-name string, the multiplicity).
     Nothing checks them against the planned shape.
   - HookRulingTest.java:58-60 labels the change "NARROWS". It is a re-typing of a ruled hook and needs the user's word, not a note.
     The test edit itself is a correct list update: one product call, still refused.
   - Fix if typed-out is to be kept: a sealed result in testexecutionplan (Text, Lines, Integer, Boolean), each variant giving its
     cells polymorphically, so the run still makes one call and has no switch. Or the run keeps making the column facts from the plan.

4. NoEdgeRun now refuses at a different moment: NoEdgeRun.java:56. Before, a printed side with oneValue and an empty or null operand
   returned an empty side WITHOUT asking the hearing (base TestRunner.java:400-402), so under the product's run it was judged (for
   example, assertEmpty passed). Now NoEdgeRun refuses every printed side. This is stricter and agrees with invariant 4, but it is a
   behaviour change. It is not stated and not tested, and the brief asked for identical behaviour.

5. Goal accounting
   - Under the old measure, EdgeHearing goes 13 -> 10, all of it from printed (4 -> 1). Caught stays 1 -> 1: the guard skips callers of
     a static wrapper in the same class, so AssertErrorRuns.judged's three callers are uncounted. Before, the instance method
     BodyRun.caughtMessage hid its four callers the same way. The database binding did not consolidate into the hook: it left the hook
     by hard-coding the product's words (finding 2).
   - Under the amendment of 2026-12-03, both remaining calls are inside the run (a verdict step, and assertError's catch). That is
     outside any of the five places, and EdgeHearing is not listed under one, so the number is 5 -> 2, not 0.
   - No new flag. The switch on Answers moved to the edge (PrintedSides.value), and Answers is plan data, not who is asking.
   - Minor: the edge is handed the whole Side, including `operand` (the plan's statement or FusedCell), which it does not need.
     PrintedSides now depends on the TestPlan record's shape (allowed: thePrintDoorPlansAndRunsNothing does not ban testexecutionplan).

6. The spike's two choices
   (a) Wording the error through the hearing is right. ErrorRecord.Words has the shape `(ErrorCode, values) -> String` and words only a
       record's own code. PureMessages.compile also words site raises (RaisedAtSite -> RaiseWords), the MARK carriage,
       MissingParameters and InvalidParameters, DataSize.TooLarge and the generator's errors, and it keeps getMessage for an error with
       no record. None of those can go through Words.
   (b) Two calls is the honest answer. The inputs differ (a side's typed rows at a verdict step, and an exception at assertError's
       catch). Folding them into one method would need a sum-type argument and a switch in the edge: a call merged by name only.

## Not checked by the PASS set (lanes and targets this diff can change)
- //compatibility/test-runner:guardrails and //test-runner:guardrails (finding 1).
- //test-runner:tests: the TestRunTest edit, and AssertBarTest's DATABASE and BOTH assertError cases. These are the only in-repo
  exercise of the TestRun binding. Corpus and compat tests run HOST only, so the PASS set never ran the changed binding.
- PCT channel B, reference lane at lite's door under BOTH (the binding), and PCT channel B at legend-pure's door, which lifts a value's
  print, so the INTEGER and BOOLEAN answers flow through PrintedSides.value.
- The corpus at legend-pure's door, and the service tests through ServiceTestRunner/ProjectRun beyond EngineProjectAudienceTest and
  EngineJavaPartTest.

## What I did not check
- I did not compile or run anything. Guard outcomes come from reading each guard's comparison and measuring the source by hand:
  stripped line counts with JavaEvalLedgerTest's own regex, and value-text sites by grep, not by its stripper.
- I did not confirm the exact composition of OneSeamLedgerTest's pin of 13 (11 call sites are visible by grep, and the delta is -3
  either way).
