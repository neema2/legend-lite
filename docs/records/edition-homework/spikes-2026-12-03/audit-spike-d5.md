# Audit of spike D5 (head fa571648), findings as verified

F-guard: OneSeamLedgerTest pins are exact (assertEquals on HOOK_CALL_SITES); EdgeHearing pinned 13; spike removes
TestRunner appeals.listener()/afterFailure/decide and BodyRun hearing.listener()/writing() call sites (outside the edge)
=> measured ~8 != 13, guard red; pin not moved in diff. IntFunction (java.*) invisible to hooks().

F-dead-core-hook: ProgramRunner.ProgramSink#writing(int) (core) now has no implementer anywhere; 3 call sites in
ProgramRunner.runStep (580/594/609) are dead. Not deleted.

F-shape: demand sides now in Callback.declared => ProgramRunner.shapeOf counts their targets (sameTarget ->
NotImplementedException 'a plan whose steps name different targets' for the whole body, before anything runs),
snapshot (stricter -> body bracketed in a snapshot), system target (system session opened eagerly), admitSources,
executionsBound -- even when the appeal is never heard. Before: read as plans of their own after the run.

F-index: SqlTextRuns.read: demand.get(at) unchecked; rows read inside try/catch(RuntimeException) -> an out-of-range
index becomes a 'rows-underivable' DECLINE (IndexOutOfBoundsException), not a refusal by name; wrong-but-valid index =
silent wrong rows. No plan-read validation that Appeal.Read.demand indices are within EdgeJudged.demand.

F-sent: TestPlan.sent() (judge-SQL pins, ChannelB) excludes edgeDemand; statementsOf includes it.

F-probe-left: ReplayReferee.spikeD3 stderr probe still at head (verify, verifyPlan).

F-guards-red (not touched by the diff; exact pins): SystemEditionReadsLedgerTest (rows BodyRun->EdgeHearing.listener,
.writing; TestRunner->EdgeHearing.afterFailure,.decide,.listener; shrunk != {} fails), OneSeamLedgerTest (EdgeHearing 13),
EdgeOnlyMembersTest (RunScope#judging() row; assertEquals(pinned,found)), ProductFormsUseTheirArgumentsTest (rows
NoEdgeRun$Hearing#decide arg2 / #afterFailure arg3 gone; NEW row NoEdgeRun$Hearing#judged(...IntFunction) arg 2 -- the
product's form is handed a function it never calls: growth, 'move it to the edge, or rule'). CodeShape/ErrorShape rows
stale but tolerant (<=).

F-system-routed: a system-routed body (HostAsserts:231 appealOn=bodyEnv) declares demand sides on the USER target;
shapeOf now gets target=user, system=system -> home flips from the system DB (homeIsSystem + UserBeside) to the user
session with the system read-only beside it, for every such body whose text is not known equal at planning.

F-unrolled: AssertRecords.atIndex frames only record-carrying AssertFailed; appeal failures are SqlTextReferee.fail(String)
-> record null -> unframed; messaged -> MESSAGE record -> unframed. So no corpus text moves by framing; the
listener detail moved from PureMessages.compile(e) (Appeals.failed) to e.getMessage() (AssertRuns.reported) -- equal
for plain AssertFailed, differs for a DataError with RaisedAtSite cause (population read raises uncaught).

F-messaged: messagedOf catches AssertFailed only; a DataError/IllegalStateException from rowsLegNow's population read
(no catch) or Unlisted propagates without the caller's message. Composite only when core(inner) is EdgeJudged directly.

F-wall-swallowed (most severe): TestPlan.edgeDemand walks core() (Messaged) and Unrolled only; an EdgeJudged nested
in AssertError.inner (HostAsserts:419-428, assertError(|<one assert>) planned via planAssert -> engine-text arm) or in
Negated has its demand NOT declared. At run: ProgramRunner.Open.read -> IllegalStateException('the run's reader: a
statement no step of the program declared') -> SqlTextRuns.rowsLegNow catch(RuntimeException) -> 'rows-underivable'
decline -> AssertFailed -> AssertErrorRuns catches it as the inner assert's failure and matches its message. G4's run-time
proof becomes a verdict. Same catch swallows an out-of-range demand index and 'a read in a program that sends nothing'.

F-P1: GOALS P1 bullet 'the appeal plans and runs its own statements at the edge after the body's run, never through
the body's reader' -- contradicted on all three clauses. SystemJavaEvalLedgerTest/SystemArchitectureTest
(PLAN_MAKERS_THE_RUN_SIDE_CALLS row 'Appeals.reader') comments stale.

F-A3: on-demand demand read = a statement sent conditionally on a Java (edge) verdict; not one of invariant 3's three
exec exceptions (keyed regions, planned branches, declared read-backs); precedent only the caller's-message read.

F-flag: HostJudgments.messagedOf 'core(m.inner()) instanceof EdgeJudged' -- a compatibility-only branch in the host judge
outside the five places.

F-bindings: demand read now binds the program's live values (Open.live); before Map.of() on a plan of its own.

F-dead: ReplayReferee.tdgSqlReplay still takes the run's Connection (no caller); spikeD3 probe left.
F-refusal-left: SqlTextRuns 'a golden read at the verdict step whose text chooses a statement route the plan did not
plan (population / in-list temp)' still refused by name.

(final report delivered via handback; worktree removed)
