# Spike: the referee out of the test runner (goal 1), 2026-12-07

**A spike, built to measure. Not for landing.** Base: PlanStyle's build, `claude/build-planstyle-delete-f4703r` at
888435c868. Branch: `claude/spike-g1-referee-out-f4703r`.

## What changed

The replay referee's ledger no longer rides through the test runner. Before, the test planner rendered every seed and
effect a second time in H2's dialect (`testplan.RefereeCopy`, `EffectPlanner`'s recorded text, the CSV referee copy that
could refuse a test). It planned those copies into the test plan (`TestPlan.extensionsByStep`, through the hook
`testexecutionplan.Edge`), and the runner told the edge each step that ran (`Edge.seeded`, `Edge.effectRan`, and the
core's `ProgramSink.seeded`). Now:

- the referee reads its ledger from the **plan its hearing is opened with** (`EdgeRun.open(plan)`, the one ruled seam
  `EdgeHearing`): each plan's own load and effect steps, in order. A step is recorded when an SQL-text assert after it is
  judged (`EdgeHearing.judged`), or when the harness knows the run went through (`compat.PlanLedger`, compatibility's).
- on H2 the plan's own texts are the referee's. On another database the harness plans a **twin**: the same admitted
  program, planned by the product's own planner for an H2 runtime, at the door (`Audience.admitted`), because the runtime
  wall refuses planning inside a run.
- the referee's reports (a decline, a row verdict) go to **its own harness** (`SqlReplayReferee.declined` and
  `SqlReplayReferee.refereed`, compatibility's SPI), never through the run's listener.

Deleted from the test runner: `testexecutionplan.Edge`, `NoEdge`, `testplan.RefereeCopy`, `TestPlan.extensionsByStep`
(and its JSON), `TestDoor.Recorded` and `TestDoor.Effect`, the four "do you record?" branches (TestDoor 1, TestRunner 3),
the second DDL rendering and the CSV referee copy (`EffectPlanner`), `PlanningOptions.edge`, `ExecuteOptions.edge` and
`ExecuteOptions.recording`, `AssertListener.declined` and `AssertListener.refereed`, `IsolatedRun`'s DECLINED and
REFEREED, `PureTestRunner.Verdict`'s declinedReason and refereeOutcome, and `Result.refereeMatched`. Deleted from the
core: `ProgramSink.seeded` and the seed callback in `PlanRunner.seed`. Deleted from compatibility: `CompatEdge`,
`RefereeLoad`, `EffectTexts`, and their codec arms.

## Numbers

Main code (`*/src/main`), against 888435c8:

| module | added | deleted |
|---|---|---|
| test-runner | 105 | 549 |
| core | 18 | 30 |
| compatibility/test-harness | 457 | 319 (the new `PlanLedger`, 363 lines, half of them comments) |
| **total** | **580** | **898** |

`OneSeamScoreboardTest` (`//compatibility/test-runner:guardrails`), base -> spike:

| measure | base | spike |
|---|---|---|
| (iv) the ruled seams alone, method level | 164 | 150 |
| (i) raw | 318 | 304 |
| (ii) method level | 315 | 301 |
| (iii) under the proposal | 23 | 19 |
| flags | 4 | 3 (`Edge#records` gone) |
| hook types | 22 | 21 (`testexecutionplan.Edge` gone) |

The fall is exactly `testexecutionplan.Edge`'s row (14 ruled sites). No other hook type's row moved.

Corpus, both lanes (`//spec:corpus_duckdb`, `//spec:corpus_h2`, with their roster diff tests): **all green, nothing
moved**. All four rosters are byte-identical, and so is the per-assert `judge-host.tsv`. Every per-test key of the
referee's verdict roster, leniency census and decline census is identical (checked with a temporary print of each,
never committed). Referee outcomes: H2 MATCH 1557 + 14, DECLINED 28 + 3, DIVERGED 10; DuckDB MATCH 1596 + 14, DECLINED
28 + 5, DIVERGED 13, as on the base. Pass time: H2 149 s -> 171 s; DuckDB 191 s -> 241 s (the twin's planning).

On DuckDB the ledger counted 2917 twins planned. 284 programs the product refused to plan for H2, and 139 plans had no
twin or one whose SQL-text asserts did not line up; nothing was recorded for those, and no verdict depended on them.
