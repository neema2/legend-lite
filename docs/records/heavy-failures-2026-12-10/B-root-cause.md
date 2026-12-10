# B1 and B2, DataCube's timeseries measures: the root cause (worker B, 2026-12-10)

Items B1 `//datacube:timeseries_sql_measure` and B2 `//datacube:ts_examples_measure` of the heavy-failures program of
2026-12-10 (its brief was kept on a scratch branch; what it asked of these two is restated here: every case of both
failed with `Error: DuckDB's connection was sent a statement outside a run: a statement is sent by a run (inRun, G4)`,
in CI jobs 148831336496 and 148831336529). One cause for both.

## 1. Root cause

Commit `2abbcf59d` (2026-11-15, "C5-T step 6: every send on Node framed -- the two choke points refuse a statement
sent outside a run") made DuckDB's send primitives on Node (`engine-client/src/duckdb.ts`: `#whole`, `#batches`,
`#bound`, the held connection) call `run-frame.ts` `sending()`, which refuses a statement sent outside a run (G4's
run-time witness). The same commit framed every test's own sends with `asTest(engine)`
(`engine-client/test/unplanned.ts`) in 25 datacube test files and the engine-client tests, and was checked against "the
full Node suite (255 tests)". The two measures are `manual` (in `//gates:heavy`, never in a per-push lane), so that
suite did not include them and they were not converted. Each still sends the test's own statements on the bare engine:

- `datacube/test/timeseries-sql.measure.ts:163` (and `:167`; lines as before the fix): `engine.execute(plan, 0)`,
  the untimed warm-up and then the timed runs of each query's plan. All 12 cases fail there.
- `datacube/test/ts-examples.measure.ts:112`: `engine.run(sql, 0)` for the project database's `open` and `use`
  statements, in `before`, so its one case fails; `:143`'s `engine.execute` would be next (lines as before the fix).

Neither file has changed since `2b15ec3af` (2026-11-13), before the guard. Nothing about the product is wrong: the
product's own path (`runner.ts`, `doors.ts`, `upload.ts`, `runLoad`) is framed, and the measures' `ingestFile` and
`runLoad` calls already pass. The stray statements are the test's own sends (a timing run of a plan it holds, a
project database's open/use), exactly the kind C5-T gave `asTest` for (as `stress-markets.test.ts:107` and
`saved-queries.test.ts:44` do for the same `open`/`use` statements).

## 2. Evidence

- `bazel test //datacube:timeseries_sql_measure //datacube:ts_examples_measure --test_output=errors` on `main`
  (`caa99b35`): exit 3; 13 failures, every one `Error: DuckDB's connection was sent a statement outside a run: a
  statement is sent by a run (inRun, G4)`; stack frames `timeseries-sql.measure.ts:163:5` (12) and
  `ts-examples.measure.ts:112:56` (1). Matches CI jobs 148831336496 and 148831336529.
- `git log -G'sending\("DuckDB' -- engine-client/src/duckdb.ts`: first `2abbcf59d` (2026-11-15), then `081ff283e`
  (the same day, the audit's item 7: the send primitives refuse).
- `git log -- datacube/test/timeseries-sql.measure.ts datacube/test/ts-examples.measure.ts`: last change `2b15ec3af`
  (2026-11-13); none after the guard.
- The probe (uncommitted, then reverted): only the test's own sends wrapped in `asTest(engine)` (the four calls
  above), plus `//engine-client:unplanned` in each target's `data` (the sandbox needs the file). Same command: exit 0,
  `timeseries_sql_measure PASSED in 8.9s`, `ts_examples_measure PASSED in 11.5s`. So the guard is the only thing
  failing them, and framing the test's own sends is enough.
- No bisect needed: the guard's commit names the mechanism, and the red/green probe shows the guard is the only cause.

## 3. The proposed fix

The C5-T pattern, nothing more: in both measures, the test's own sends go through `asTest(engine)`
(`timeseries-sql.measure.ts`: the warm-up and timed `execute`; `ts-examples.measure.ts`: the `open`/`use` `run` and
each series' `execute`), and `//engine-client:unplanned` joins each target's `data` in `datacube/BUILD.bazel`. The
guard (`run-frame.ts`, `duckdb.ts`) is untouched. The planner's calls stay outside the run, as `asTest` requires
(its arguments are evaluated before the run opens). The timed region of `timeseries_sql_measure` gains only an
`AsyncLocalStorage.run` and a proxy call, far below a millisecond against DuckDB's run times.

## 4. What moves

- The two measures go from red to green. They are measurements: their printed numbers are not baselines and no
  golden, roster, ledger or pin moves. No register row: no answer changes.
- Known-red entries that can come off once the fix lands (the CI session or the user takes them off; this worker
  never does): `//datacube:timeseries_sql_measure` and `//datacube:ts_examples_measure`.

## 5. What needs the user's ruling

Nothing beyond the merge. One CI observation for the user (not fixed here): a `manual` test is in no per-push lane, so
a change that tightens a shared rule ("the full Node suite green") can leave a manual one red until a heavy run; these
two went red on 2026-11-15 and were first listed on 2026-12-08.

## 6. After the landing (2026-12-10, #180 merged as `54289803`)

- The fix landed with one more commit, `c13a8e7d0`: the audit's nit, taken on the orchestrator's review. One
  `own = asTest(engine)` is made before the warm-up, so no Proxy is made inside a timed run; each `own.execute` still
  opens its run (`inRun`) inside the timed interval, as the grid's own query does (`runner.ts:260`, `inRun('a grid
  query', ...)`).
- The labelled heavy run 48493820562 on `c13a8e7d0`: job 148971851793, `//datacube:timeseries_sql_measure PASSED in
  10.8s`; job 148971851878, `//datacube:ts_examples_measure PASSED in 13.5s`.
- "No other manual test has the same defect" (the first audit's sentence, in #180's description) holds for tests
  only. Recorded as follow-ups, not fixed (each sits in a
  product folder, so its fix needs a decision): `datacube/demo/torture.mjs:105-117` and
  `datacube/demo/verify-engine-differential.mjs:116-123,295,297` send on the bare engine outside a run, as the
  measures did. Also recorded: `ts-examples.measure.ts:115` (main's numbering) skips the load when a project has none.
