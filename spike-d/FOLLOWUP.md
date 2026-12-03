# Spike D follow-up: D3 and D4 (2026-12-03)

Asked by the orchestrator after the independent audit. Same rules: scratch branch only, nothing re-pinned. Commits:
`7a2cbd6` (measurement probes, stderr only: D4's per-body classification and "appeal heard"; D3's per-replay entry
and outcome by test), `8673544` (D3's switch). Evidence: `followup/`.

## D3: the golden never on the run's own session

**Answer: nothing moves, because the session route was never taken.** `ReplayReferee.verifyAuto` takes
`verifyOnSession` only when `TestBackends.of(session) == RefereeBackend.instance()`. `TestBackends.of(session)` answers
the lane's own backend (`H2Backend.INSTANCE`, by the connection's product name), and `RefereeBackend.instance()` is
`EngineH2Referee.INSTANCE` (legend-engine's own H2 2.1.214, since the referee became it). They are different classes,
so the comparison is false on every lane: every H2 replay already ran on the referee's mirror, as on DuckDB. This
corrects D1's report and the audit's trace: the golden did NOT run on the body's session mid-run.

What the referee did do on the run's session: `TestBackends.of(session)` reads the connection's metadata
(`getDatabaseProductName`) to evaluate that branch, and `connectionOf(session)` takes the driver's connection (no I/O;
a system database's session declines by name). The switch (`8673544`: `verifyAuto` always replays on the mirror)
removes the metadata read; the run's session is then touched by nothing of the referee's.

Measured (H2 lane, the spike with the switch, against the spike without it and against the baseline):
- Counts 2148 / 415 / 7, identical to the spike; fail, skipped and unordered rosters identical; every failure message
  identical. Against the baseline: only D1's one moved test (`testToSqlGenerationFirstDayOfWeek`).
- All 1,599 replays: the same outcome AND the same detail, test by test (`followup/h2-replays-*.tsv`).
- Census identical, every origin (109,180 statements).
- By cause: no table missing from the mirror (no new decline); nothing else.
- The plan-text goldens (`verifyPlan`, 4: `tdsJoinTwoDBExtend`, `tdsJoinTwoDBWithColumnMappedViaJoins`,
  `tdsTwoJoinThreeDB`, `testCrossDbPlanGenerationWithFromWithoutExternalMapping`) and the temp-table goldens (7:
  the `filter::in::tempTable` tests; two population, five in-list) MATCH both ways; the mismatch the audit names
  (temps ignored, allocation tables made on the mirror then queried on the session) could not happen, since no replay
  reached the session.

## D4: the on-demand sides when no appeal is heard

Measured with the probe on both lanes (identical): **45 bodies** declare on-demand sides.
- (a) the program would send nothing without them: **36** (it now opens the rows' target at its start: the check
  and the target's session statements).
- (b) a rows target other than the body's: **0**. (c) a keyed demand side: **0**.
- An appeal is heard in **all 45** (48 hearings). So in the corpus no body declares demand without hearing its appeal.
  That follows from the arm: the rows are planned only where the text may fail -- a constant text unequal at planning
  (then always heard at the step, unless an earlier step fails) or a text the step reads (then the step already sends,
  so it is not (a)).

Statements sent, base -> spike (every origin; session statements counted under `session`): DuckDB 110,191 -> 110,192;
H2 109,179 -> 109,180. Every origin identical, `session` included (5,311; 6,711), but `referee_ours` +1 (D1's moved
test, its caller's message now read). (a) costs nothing in the corpus: those bodies opened the same session after the
run to read our rows, and a session's statements are memoized per session (D66).

(a) is real as a shape change, and it would cost a session where an earlier step fails before the appeal is heard.
Keeping the demand out of the program's shape and target takes an exec change: `ProgramRunner.Callback` carries its
on-demand statements apart from its declared ones; `shapeOf` ignores them (no target, no snapshot, no `sameTarget`);
`Open.read` accepts them; a program with no target opens the on-demand node's target at its first read, as
`UserBeside` opens the user's database for a system-homed program, refusing a target that is not the program's by
name; a keyed on-demand read takes its snapshot at the read. `TestPlan.statements` then returns the two lists apart.
