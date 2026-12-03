# Spike D: one SQL-text assert shape judged at its verdict (2026-12-03)

Base: `claude/c07-wip-z7trsb` at `6e8cd3b`. Scratch branch: `claude/spike-d-replay-f4703r`. Throwaway code; its
product is the answer below. Baseline compared against: `claude/spike-baseline-f4703r` (`28f8e8e`).

## D1: the answer

(Measured at `efefdb6`; the corpus at `b11d6dd` gave the same rosters and messages.)

**PARTIAL.** For the one shape, `assertEquals(golden, toSQLString({|..}, mapping, DatabaseType.H2, ext))`, the appeal is
decided at its verdict step inside the run: our rows (and the page population, where planned) are sides of the verdict
declared on demand and read through the run's own reader, the referee is called once there, the verdict is immediate
and in order -- no hold, no decision after the run, no report kept back, no `SideReader` of the harness's. On both
lanes 46 appeals of the shape moved into the run, the referee's outcomes are identical (lane-wide MATCH, DIVERGED,
DECLINED counts the same), and every corpus test but ONE keeps its verdict and its message. The one that moved is a
messaged assert of the shape, whose failure the base refused by name ("read inside the body's run and not after it");
in the run its caller's message is readable, so it fails in the caller's words, and its accepted divergence's witness
is gone (below). That is a moved answer for the user's ruling, not a defect of the approach.

## What was built

- `testexecutionplan.HostJudgment.EdgeJudged` + `demand` (a list of sides): the sides an edge-judged comparison may
  read AT ITS STEP, on demand; `TestPlan.statements` declares them with the verdict step's statements (exec reads only
  declared statements, `ProgramRunner.Open.read`); `HostJson` writes and reads them.
- `testexec.EdgeHearing#judged` takes the run's own reader and its sessions by target; `BodyRun` passes `this::read`
  (the program's reader, as a verdict's caller's message is read) and `TestRunner`'s `sessionsByTarget`.
- `compat.Appeal` + `atVerdict` (spike scaffold: the one shape; codec `AppealJson`); `SqlTextVerdicts.tryArm` marks
  the shape on its planning collector; `plan()` sets `atVerdict` and fills `EdgeJudged.demand` from the appeal's rows.
- `compat.Appeals#heard`: an `atVerdict` appeal goes straight to `SqlTextRuns.decideAppeal` with the run's reader and
  sessions (the listener is the run's); any other is held as before.
- The census label kept: a verdict step whose appeal reads on demand runs under `REFEREE_OURS` (its
  `EdgeJudged.sideOrigin`, the plan's data, as the arm already sets for a deferred text), so the rows leg is counted
  where it was. Without it (round 1) only the label moved: 46 reads per lane under `other`, and 6 parity tests (x2
  backends) that assert the label failed, cascading into `BodyRouterParityTest`'s `@AfterAll` row check (142 cases).
- Reached by: `SqlTextVerdicts.tryArm`'s `toSQLString(.., DatabaseType.<enum>, ..)` route at H2 -- `assertEquals` at a
  body's root, inside a helper or a `map`, and `assertSameSQL(golden, toSQLString(..))`, which routes through it.

Commits: `b11d6dd` (the build), `2ac9d43` (a guard test's call at the new signature), `efefdb6` (the label).

## The measurement (corpus, `--jobs=3 --local_test_jobs=2`)

| Lane | base pass/fail/skip | spike pass/fail/skip | rosters | failure messages |
|---|---|---|---|---|
| DuckDB | 2277 / 279 / 7 (+50 accepted) | 2277 / 280 / 7 (+49 accepted) | fail roster +1; skipped, unordered identical | identical but the +1 |
| H2 | 2148 / 414 / 7 (+44 accepted) | 2148 / 415 / 7 (+43 accepted) | fail roster +1; skipped, unordered identical | identical but the +1 |

The one moved test, both lanes: `meta::relational::tests::functions::sqlstring::testToSqlGenerationFirstDayOfWeek`
(`assertEquals($expectedSql, $result, '\nSQL not as expected for %s...', [...])` inside a `map`):
- base: ACCEPTED divergence (`engine-golden-defect:firstDayOfWeek-h2-week-start`, witness `2014-11-30`); its failure
  `IllegalStateException: assertEquals (sql-text): the appeal failed on an assert with a caller's message, which is
  read inside the body's run and not after it: assertEquals (sql-text ROW verdict — golden rows vs ours diverged,
  whatever the text said): h2-advisory divergence: golden SQL on H2 gave 11 row(s), our pipeline gave 11 row(s);
  golden-only [2014-11-30, ...], ours-only [2014-12-01, ...]` (probed on the base).
- spike: FAIL `accepted-divergence WITNESS MISSING ('2014-11-30') — the divergence changed, re-decide :: AssertFailed:
  SQL not as expected for H2 | expected: select cast(cast(date_trunc('week', "root".tradeDate) as timestamp) as date)
  ... | actual:   SELECT CAST(date_trunc('iso_week', "t0".tradeDate) AS DATE) ...` -- the same referee divergence
  (DIVERGED counts identical), worded by the caller's message as upstream's assert words it.

Census (measurement only), at `efefdb6`: every origin's count identical to the base but `referee_ours` +1 (1740 ->
1741, 1700 -> 1701: the moved test's caller's message, now read in the run); `referee_golden` and every
`referee-outcome` count (DuckDB MATCH 1594, DIVERGED 13, DECLINED 28; H2 1556, 11, 28) identical. 46 our-rows reads
per lane are now made in the run (measured at `b11d6dd`, where their label still moved).

Files: `corpus_<lane>/` (measured rosters, `failures.tsv`, `summary.txt`), `compare-vs-baseline.txt`.

## The known risk: the referee on the body's own H2 session, mid-run

**CORRECTED by the follow-up (`FOLLOWUP.md`, D3):** the session route is never taken -- `TestBackends.of(session)`
(`H2Backend`) is never `RefereeBackend.instance()` (`EngineH2Referee`) -- so the H2 lane's goldens replayed on the
referee's mirror, not on the body's session. What follows was written from the code path without checking that branch;
the referee's only contact with the run's session mid-run is a metadata read (`getDatabaseProductName`).

Observed: on the H2 lane the 46 replays ran on the body's own session in the middle of the run (`verifyOnSession`:
one read-only `executeQuery(golden)` through the harness's raw JDBC on `TestSessions.connectionOf(session)`), with no
verdict moved but the messaged one, the referee's outcomes identical, `referee-faults` none, and no wall refusal.
- Guards: none trips. The statement bypasses exec's seam (`JdbcStatements`), so `RunScope.statement` never sees it, and
  `SentStatementsAreThePlansTest` records only the connections its own tests open; it was outside the plan after the
  run too. Exec still sends only the plan's statements (invariant 3 holds for exec); the harness now interleaves one
  read of its own on the session between two of the plan's statements.
- Transaction: the corpus's attempt bracket (`MinimalCorpus.bodyStarting/bodyPassed`, `ReplayReferee.beginAttempt`) is
  outside the body's run in both designs, so the golden runs in the same open transaction as before and sees the same
  rows as our rows at the assert (better than after the run, where a later write would have been seen: the base refused
  that case by name). A failing golden on H2 leaves the transaction open (H2 rolls back the statement only).
- Savepoints: untouched (the replay is between statements; a verdict group's savepoint brackets an assertError's base).
- If interleaving a harness read must be forbidden: the smallest honest alternative is the H2 lane replaying on the
  referee's mirror as DuckDB does (`ReplayReferee.verifyAuto` routed to `verify(seeds, ...)`). Not built; its own risk
  is the reason the session route exists ("the database already holds every table the test built -- model-driven DDL
  included, which the seed-replay referee can miss"), so it may move declines. I would keep the session route.

## Guards and tests (at `efefdb6`)

`OneSeamLedgerTest`: GREEN, all three cases: hooks 33, call sites 297, "what am I" 21 -- the pins of the base,
unchanged (the hearing's one call site, `BodyRun.judged`, carries two more arguments; nothing new is called).
`//compatibility/test-runner:tests` and `:tests_as_legend_engine`: green. `//test-runner:guardrails`,
`//core:guardrails`, `//test-runner:runner_tests_{testexec,executionplan,testplan}`: green (round 1, at `2ac9d43`).
`//compatibility/test-runner:guardrails`: 309 of 312 green; red, each expected by the change, no pin moved:
- `ProductFormsUseTheirArgumentsTest`: `NoEdgeRun$Hearing#judged`'s new `Function` (the run's sessions) is a function the
  product's form never calls (it refuses an edge-judged comparison).
- `SystemEditionReadsLedgerTest`: `compat.SqlTextRuns -> compat.Appeals.hold` 2 became `-> compat.Appeals.heard` 2.
- `SystemJavaEvalLedgerTest`: `SqlTextVerdicts` 1084 -> 1095 and `SqlTextRuns` 204 -> 206 stripped lines (the
  scaffold's marking, the demand, the label; the two new arguments).
The corpus lanes' roster tests (`update_rcorpus_h2_0`, and DuckDB's `_0` and `_2`, red on the base already) and both
`corpus_*_verdict` targets are red by the one moved test.

## Deletable if every shape followed

- `compat.Appeals`: `Held`, `Report` (+ its `Kind`), `held`, `kept`, `deciding`, `wrote`, `wroteAfterHold`,
  `Keeping`, `hold`, `decide`, `afterFailure`, `told`, `failed`, `tell`, `Decider`/`decider`, the harness's `reader`
  (its `SideReader`) and the `execution` field it reads; `listener()` returns the caller's.
- `compat.SqlTextRuns`: `judge`'s two hold branches become the decision; the two by-name refusals (a run that failed
  after writing; a messaged appeal) and the later-write refusal go.
- `testexec.EdgeHearing`: `listener()`, `writing()`, `decide(...)`, `afterFailure(...)` (4 members; by hand about 5
  of the guard's 13 call sites: `listener` twice, `writing`, `decide`, `afterFailure`), so
  `TestRunner.run`'s after-run decision and its catch, `BodyRun.writing/listener`, `Moved.writing`, and the same members
  of `NoEdgeRun` and `ProjectRun`.
- `base.RunScope.judging()` and its rule 5 (`Appeals.decide` is its one caller).
- The spike's own scaffold: `Appeal.atVerdict` and the arm's marking (every ROWS appeal would declare its demand).

## What I would do differently in the real build, and what I could not check

- Every ROWS appeal declares its demand and is decided at its verdict: no `atVerdict` field, no marking in the arm.
- Hand the run's reader and sessions to the hearing once, when it is opened for the run (the run record), not as two
  more arguments of `judged`: the product's refusal then takes no function it never calls.
- The moved answer goes to the user first: the accepted divergence's witness is re-decided (its row of the accepted
  roster), since the failure is now the caller's message as upstream words it.
- Not checked: PCT, the other database lanes, the focused round's remaining targets; whether any test outside the
  corpus has a messaged assert of the shape.

## D2

`D2-design.md`: a design, not built.
