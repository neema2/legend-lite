# Audit of spike D (claude/spike-d-replay-f4703r, code diff 6e8cd3b0..efefdb60; HEAD 601f593f has the same code)

VERDICT: the approach stands with conditions. Reading our rows as declared on-demand sides at the verdict is sound and
removes the hold for this shape. Three things are not acceptable as built: the referee replays the golden on the run's
own session in the middle of the run (on the H2 lane); declaring the sides changes the program's shape even when no
appeal is heard; and the edge hook now receives a general reader plus live sessions. The marker is also wider than the
shape the brief names.

Ledger, as the one-seam guard measures it: hooks N -> N, call sites M -> M. No call outside the edge was added: BodyRun.judged
already called hearing.judged, and the SideReader goes in as a method reference, which the guard does not count. The
hook's surface still grew: two parameters, one of them a live session. New in-edge flags: Appeal.atVerdict,
Collecting.atVerdict, and one more branch on the pinned what-am-I TextCollector#planning.

## Findings, most severe first

### 1. The golden is a non-plan statement on exec's connection, sent inside the run (H2 lane). No guard sees it.
- Path: SqlTextRuns.rowsLegNow:173-180 -> `referee.verify(sessions.apply(r.on()), ...)`. `sessions` is
  TestRunner.sessionsByTarget:142-147, which returns the body's own session. Then ReplayReferee.verify1:617 ->
  verifyArmed(connectionOf(session)):833, which is TestSessions.connectionOf: the raw java.sql.Connection under exec's
  JdbcStatements. Then verifyAuto:362, H2 backend -> verifyOnSession:381 `session.createStatement()` ->
  RefereeVerify.compareFrame:495-496 `StatementOrigin.count(REFEREE_GOLDEN); st.executeQuery(goldenSql)`.
- Where it lands:
  - In an effectful body it runs inside the harness's attempt transaction (MinimalCorpus.bodyStarting ->
    ReplayReferee.beginAttempt:105 `setAutoCommit(false)`).
  - It also runs inside the program's own inTransaction or inSnapshot bracket (ProgramRunner.bracketed:516).
  - It is not under the verdict group's savepoint, which wraps only hostSides (TestRun:174-196).
- What should catch it and does not:
  - RunScope: the referee never goes through session.statements(), so the run-time wall is not consulted.
  - SentStatementsAreThePlansTest: it witnesses product queries and the test door over core fixtures, through a
    RecordingConnection. It never runs the compat harness or the corpus.
  - The JDBC census and ArchitectureTest: they read core's main code; the referee is in spec/src/test.
  - The SQL census: `count` is not `StatementOrigin.sent`, so no round trip and no characters are counted, and nothing
    appears in the SQL dump.
- Which rules break. The statement now breaks, mid-run, what SentStatementsAreThePlansTest states ("every statement a
  session is sent while a plan runs is text the plan carries"). It also breaks G4/invariant 3 ("exec runs only the
  plan's statements") and the ratified P1 line, docs/GOALS_OF_RECORD_2026_11_07.md:221: "the appeal plans and runs its
  own statements at the edge after the body's run, never through the body's reader". Appeals' class javadoc (lines
  24-26) says the same. Before the spike this statement ran after the run ended.
- What a failure or delay does:
  - A failing golden becomes SQLException -> Unverifiable -> DECLINED. H2 rolls back only the failed statement, so the
    transaction survives.
  - A slow golden blocks the body's thread with its transaction held open. There is no timeout, before or after.
- Read-only is not guaranteed.
  - executeQuery refuses a single non-query in H2 (90002, before it runs).
  - But a golden text containing `;` is an H2 CommandList, whose query() runs the remaining commands. I read this from
    H2's source shape and did not run it.
  - A trailing DDL would commit the body's open transaction. A trailing DML would write, mid-run.
  - Side-effecting functions are also possible (NEXT VALUE FOR, CSVWRITE).
  - Goldens are trusted spec input, so this is a robustness risk, not an adversarial one.
- Fix: replay on the mirror on the H2 lane too (see the recommendation).

### 2. Declaring the on-demand sides changes the program's shape on every run, even when the texts are equal
- TestPlan.edgeDemand (TestPlan:340-358) puts the demanded nodes into Callback.declared. ProgramRunner.programRun:209-227
  feeds those nodes into the program's sources, its shape and its target. Effects:
  - (a) Session opening. A body whose sides are all constants was a program that sends nothing (`on == null`, no
    session opened). It now opens the rows' target and runs PlanRunner.opened:986-1002: st.check(target), plus the
    target's session statements where they are not memoised. These are extra statements per body, on texts that
    matched.
  - (b) Target refusal. ProgramRunner.sameTarget:506-511 refuses before anything runs ("a plan whose steps name
    different targets") when the rows' target differs from the body's own. The after-run reader tolerated that:
    PlanSessions.of maps every non-system target to the body's session.
  - (c) Snapshot. A KeyedRows rows side makes the whole body run `inSnapshot` (bracketed:517-519; shapeOf:415).
  - (d) Admission. Live sources in the rows are admitted at entry (admitSources).
- In short, "on demand" is not free. The brief's PASS criterion ("every corpus test keeping its verdict") does not
  cover statement counts or brackets.
- Fix: either keep demand sides out of the program's target and shape and refuse a mismatched target at planning, or
  measure statement counts and brackets on both lanes and accept the change explicitly.

### 3. The hook is wider than needed, and wider than the user ruled
- EdgeHearing.judged:31 now takes `SideReader reader, Function<Target, Session> sessions`.
- `reader` is BodyRun::read (BodyRun:94). That reads ANY statement any step of the program declared:
  ProgramRunner.Open.read:330 checks a program-wide set. Nothing confines the edge to `j.demand()`.
- `sessions` hands the edge live sessions in the middle of a run. That is a capability the edge previously got only
  after the run (decide/afterFailure).
- HookRulingTest:51 is a guard file. It was edited to the new signature with no dated justification. Its own
  precedent (line ~54: "WIDENS A HOOK THE USER RULED, on the user's word of 2026-11-29") shows that widening this hook
  needs the user's word.
- Narrowest honest signature, with the mirror adopted:
  `judged(EdgeJudged j, List<TypedSide> sides, IntFunction<Rows> demanded)`. The runner reads `j.demand().get(i)` on
  request. There is no general reader and no sessions. `messaged` also goes once the held path is deleted, because
  HostJudgments.messagedOf already words the failure.

### 4. The marker is wider than "assertEquals(..., toSQLString(..., DatabaseType.H2, ...)) at the body's root"
- SqlTextVerdicts:536-541 fires for any equality-arm toSQLString producer with an enum dialect, while planning.
- It has no root check. It covers:
  - asserts inside inlined helpers, under `if` branches (statementsOf recurses into Branch), and in unrolled maps
    (edgeDemand recurses into Unrolled);
  - messaged asserts;
  - let-bound lambdas;
  - multi-statement lambdas, paged population chains and in-list seeds (all set below the marker).
- So the claim "that shape, identical" is really about every toSQLString-H2 equality arm. Each of those sub-shapes has
  new behaviour (findings 5-7) that the corpus may not exercise.
- Fix: say the scope as built, or gate the marker as the brief states it.

### 5. The new paths that a moved assert can now take are untested
- (a) A messaged assert, finding 6.
- (b) An at-verdict appeal failing while an earlier, non-moved appeal is held.
  - Its failed verdict is kept (Keeping), then told by decide.
  - If the body wrote, afterFailure:195-201 replaces the real failure with "an appeal held in a body whose run failed
    after writing", naming the other assert.
- (c) An unrolled element's appeal failure.
  - It is now framed AT_INDEX by HostJudgments.unrolledOf -> AssertRecords.atIndex:324-341.
  - Before, failed() told PureMessages.compile(e) with no frame. Probably more right, but the text differs.
- (d) JSON round trip. TestPlanJsonRoundTripTest:140-212 builds Appeals and EdgeJudged with the old constructors, so
  `atVerdict=true` and a non-empty `demand` are never round-tripped.
- Also, HostJson.rEdgeJudged reads `demand` strictly. That is fine (there are no JSON fixtures), but plan JSON made
  before the spike no longer reads.

### 6. Messaged asserts: the refusal is bypassed, and the new text has no coverage
- The old code is Appeals.failed:274-279, which throws IllegalStateException "... the appeal failed on an assert with a
  caller's message, which is read inside the body's run and not after it".
- On the at-verdict path `failed()` is never reached. The `messaged` argument is threaded into Appeals.heard:138 and
  then ignored.
- What happens now: rowsLegNow throws AssertFailed. HostJudgments.messagedOf:473-492 catches it, reads the caller's
  message on demand and raises AssertKind.MESSAGE.
- That is right under the asserts tenet (the test runner words the failure from the program's own value, as upstream's
  assertEquals(e, a, msg) does). The DIVERGED detail survives only as the `refereed` report.
- But during the transition the same assert family behaves two ways:
  - refused by name on the held shapes (root arms, plan text);
  - the caller's message on this shape.
- The corpus holds no such body (Appeals:275-276), so the new path is unproven. Add one fixture test.

### 7. Timing changes that the spike does not account for
- (a) ReplayReferee.ATTEMPT_SQL_GOLDENS:595-616. A population temp reads "the attempt's most recent select distinct
  golden". With moved and held appeals mixed, goldens are appended in decision order, not body order, so a population
  temp can miss its golden or find a later one. This goes away only when every shape moves.
- (b) DuckDB lane, mirror cursor.
  - applyPendingSeeds now runs mid-body. It applies the body's writes so far, which is correct for the replay.
  - If the effectful body then fails, rollbackAttempt:145-151 detaches the family mirror (applied > mark). The rest of
    the family then replays fresh, which is slower.
  - Before, a written-then-failed body was refused, and its appeals were never decided.
- (c) Our rows are now read with the program's live values (Open.read:336-339). Before, they were read with `Map.of()`
  as a plan of their own. A rows read that binds a step-produced value can now succeed where it was underivable before.
  Possibly more right, but a verdict could move.
- (d) The step's origin is set to the literal "REFEREE_OURS" for the whole callback (SqlTextVerdicts:268-271), so a
  messaged assert's message side is now labelled REFEREE_OURS.
- (e) TestPlan.sent (TestPlan:~285) omits the demand sides that the step now sends. It is used by
  pct/.../ChannelB.java:430's judge-SQL measure.

### 8. One plan datum, two copies, nothing checks they agree
- The sides live both in the Appeal extension (Appeal.Rows.rows/population.side) and in EdgeJudged.demand.
- The runner declares from `demand`; the edge reads from the Appeal. Nothing checks that the two agree.
- A mismatch is still loud at run (Open.read:330 "a statement no step of the program declared"), so it is not silent.
  But the plan can disagree with itself.
- Fix: have the Appeal name its demand entries by index into EdgeJudged.demand.

### 9. Documentation now contradicts the code
- The Appeals class javadoc (lines 24-35).
- SqlTextRuns.judge's comment ("the edge decides after the run").
- RunScope's rules 4-5 text.
- GOALS_OF_RECORD P1 line 221.
- Adopting this needs the user's amendment of P1's line, not an edit in passing.

## Correctness of judging in the run (question 1), in short
- Same inputs as before: golden text, our text, the population and the referee's facts.
- Different:
  - The rows are the state at the assert, not at the end of the run.
  - The rows are read inside the run's transaction, with live bindings.
  - The DuckDB mirror's ledger is cut at the assert.
- Body that writes after the assert: more right. Previously refused by wroteAfterHold.
- Run that fails later: more right. The real failure stands; before, the "failed after writing" refusal could mask it.
- Rollback: more right. Rows are read before it.
- Branch: same. Only the taken side is judged.
- Map or unrolled: the failure is now AT_INDEX-framed (a visible text change).
- Listener order: preserved. `refereed` and `declined` still come before the assert's own verdict, and PureTestRunner
  keys them to the next verdict; the kept-report order is unchanged when mixed with held appeals.

## What is left (question 5)
- Shapes that would not be judgeable at the verdict this way, or would need more:
  - Population and in-list temp goldens that use ATTEMPT_SQL_GOLDENS. They are fine only once every appeal moves.
  - On the H2 session route the temps are ignored anyway: verifyOnSession takes no extraSeeds.
  - Plan-text goldens (verifyPlan). verifyPlan0 creates its allocation tables on the mirror, then runs the final SQL on
    the SESSION. On H2 that is broken before and after the spike; the mirror route fixes it.
  - Runtime-overload producers (toSQLStringPretty with a runtime, replaceTables), if their rows' target differs from
    the body's: refused by sameTarget (finding 2b).
  - A golden read at the step whose text picks another route stays a refusal, unchanged.
- Deletable once every shape moves:
  - In Appeals: hold, Held, held, Report, kept, Keeping, deciding, wroteAfterHold, wrote, decide, afterFailure, failed,
    told, tell, Decider, decider(), static reader(source, execution) (the harness's SideReader), the execution field.
  - Appeal.atVerdict, Collecting.atVerdict and the marker.
  - In EdgeHearing: decide, afterFailure and writing. This also deletes their call sites at TestRunner:122/128 and :514
    (BodyRun.writing).
  - NoEdgeRun's and ProjectRun's implementations of those members.
  - TestRunner's post-run sessionsByTarget uses and the leases passed to the hearing.
  - RunScope.judging(). Its only main-code user is Appeals:252.
  - Probably EdgeHearing.listener()'s wrapping: the runner could hold the caller's listener itself.
- Must stay: PlannedAppeals, SqlTextRuns.judge/decideAppeal/rowsLegNow, the referee, EdgeJudged with its demand, the
  declaration in TestPlan.statements, and EdgeHearing.judged/caught/printed*.

## H2 recommendation
- Take the mirror. Replay the golden on the referee's H2 copy on the H2 lane too, and drop verifyAuto's session branch.
- Why:
  1. It is the only option that keeps "no hold, no decide" on every lane and also keeps the run's session carrying the
     plan's statements alone (G4, invariant 3, SentStatementsAreThePlansTest's statement).
  2. It removes a lane-dependent branch in the referee.
  3. The DuckDB lane already replays every one of these goldens on the mirror, so its ledger is proven for the same
     tests.
  4. It fixes the H2 session route's silent drops: temps and plan-text allocation tables.
- Condition: measure the H2 lane's moved verdicts. Expect a few "table not found" cases for model-driven DDL that never
  reaches the ledger, and some declines turning into judgments. Bring each move to the user.
- Do not take "decide after the run on H2 alone". It keeps all of the hold machinery and adds a timing that depends on
  the harness or lane: the PASS criterion fails and the one-seam goal regresses.
- Do not take a second reader connection either. It cannot see an effectful body's uncommitted writes, and 48 corpus
  bodies appeal after a write.

## What was not checked
- No build and no tests were run; Bazel was off limits. The spike's claim that both corpus lanes are identical is not
  verified, and the spike-d/ results were not read, as instructed.
- H2 CommandList multi-statement execution and H2's per-statement rollback are from memory of H2's source, not run.
- Whether any corpus body of this shape has a rows target that differs from the body's target (2b), or a KeyedRows rows
  side (2c), was not measured.
- OneSeamLedgerTest's exact numbers were not measured; the reasoning above says unchanged.
