# Spike D2: the least the referee's ledger needs from the run (design, not built)

## What the ledger is today

`testexecutionplan.Edge` (`compat.CompatEdge` the one implementation that records; `NoEdge.NONE` the product's):
- at PLANNING, `TestDoor.plan` asks `edge.records()`, then `edge.effect(texts, queries)` per effect step (the texts as
  AUTHORED, `EffectPlanner.Statement.recorded`) and `edge.seed(steps, content)` per seed step (the referee's H2 copy of
  the load, made in the test runner by `testplan.RefereeCopy` from the typed seed steps, `CsvSeed.Step`); the answers
  are filed in the plan by step (`TestPlan.extensionsByStep`);
- at the RUN, `TestRunner.Moved` hears exec's two step events (`ProgramSink.seeded(step, answeredRows)`,
  `effectRan(step)`), asks `records()` (three branches) and forwards the step's planned records to
  `edge.seeded(records, answeredRows)` / `edge.effectRan(records)`, which append to the harness's
  `RawLedger.Recorder`, which the referee replays.

## What the run must give, and no more

Exactly the two step events exec already reports: WHICH plan step ran and, for a seed, how many of its load's steps
ran and whether each answered rows. Everything else is the plan's data: the ledger is a function of (plan, events).

## The design

1. **Run side: the events go to the run's one hook, the hearing.** `EdgeHearing` (opened per run with the plan, already
   told `writing()`) gets `stepRan(int step, List<Boolean> answeredRows)` (a seed's rows; an effect's an empty list),
   called once, from `Moved`, for both events. The harness's hearing reads its own records at that step
   (`plan.extensionsByStep().get(step)`) and appends to the recorder it was opened with (the harness's door table
   builds `AppealRun` with the recorder; the referee already holds the same recorder). With D1, the referee is called
   at the verdict inside the run, so the ledger is exactly the steps before the assert: no ordering question.
   `NoEdgeRun`'s hearing ignores the event (the product records nothing); `records()` goes: the run never asks it.
2. **Planning side: the copies made by the harness, from plan data.** The plan carries, neutrally, what each copy is
   made from: per effect step the statements AS AUTHORED with their query marks (lite's runs: authored = executed), and
   per seed step the typed seed source (`CsvSeed.Step`'s data: the schema, the rows' load, an author's statements). The
   harness renders the H2 copy itself at the first `stepRan` of that step (`RefereeCopy` moves to `compat`, keeping its
   demand-driven `Once`). `TestDoor` then plans no edge record and asks no `records()`; `Edge.effect`/`Edge.seed` go.

## Calls left (the guard's `Edge`: 9 today)

| | today | after |
|---|---|---|
| `Edge` hook type | 1 type, 9 calls by the guard (by hand: `records()`, `effect`, `seed` at `TestDoor`; three `records()`, `seeded`, `effectRan` at `TestRunner`) | deleted |
| `records()` flag | 4 branches | 0 |
| `EdgeHearing` | +0 | +1 member, 1 call (`Moved`, for both events) |
| `RefereeCopy` | test runner | `compat` (the harness) |
| test plan | `extensionsByStep` (the edge's records) | neutral per-step data (authored texts; seed source) |

Net: one hook type and its flag gone; the ledger rides the run's one hook with one call. The cost: the test plan
carries a seed's typed source on every route (data lite's own runs do not read), or the core keeps making the copy
(today's `RefereeCopy` in the test runner) and only the run side moves.

## Smallest first step (could be built alone)

Run side only (item 1): `Moved.seeded/effectRan` -> `hearing.stepRan(step, rows)`; `CompatEdge.seeded/effectRan`'s
bodies move into `Appeals`; `Edge.seeded/effectRan` and the run's three `records()` branches deleted. Planning keeps
`edge.effect/seed` and `TestDoor`'s `records()` (3 calls). Not built in this spike (it touches `ExecuteOptions`, the
door table's install of the recorder, `HookRulingTest`'s pins and `EdgeRefereeLoadTest`).
