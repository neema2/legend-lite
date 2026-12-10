# D1, `//core:ts_replay_postgres_test`: the root cause (worker D, 2026-12-10)

## 1. Root cause

The replay loads its sample tables into a fresh Postgres database with plain `INSERT`s and queries them at once, so
the first statements run before Postgres has any statistics on those tables. With no statistics, Postgres estimates
the filtered sample (`gallery_prices` where `symbol = 'SPX'`) at 5 rows (the real count is about 1,300) and every
window function's output from that at 1 or 2 rows. So it plans the Sharpe statement's last join (the excess return
against the cash series, `qualify_src.date = t28.date`) as a **Nested Loop** whose join filter is the heavy `CASE`
with `power(...)`, run about 1,300 × 1,300 times: 38 to 120 s. Autovacuum's auto-analyze gathers statistics later on
its own schedule (its one-minute nap plus the work), and from then on the same SQL plans as a **Hash Join** and runs
in about 0.1 s. Which statement is the slow one, and how slow, depends on when auto-analyze runs relative to the
replay: a race. On the failing night `sharpe A` ran out the 120 s `statement_timeout`; on the passing nights it fitted
under it (the passing runs took 199.9 s and 153.7 s in all, against about 11 s for the replay's Postgres work once
statistics exist). The race has existed since the Sharpe-over-cash statements joined the gallery: `23a007a3f`
(2026-11-08, "the risk-free data model ... Sharpe over dollar cash (13b step 2)"), the first statements that join
two samples' window results. No commit broke it later; lite's SQL is not pathological once the tables have
statistics.

## 2. Evidence

- **The failing night** (run 48448374297, job 148818044622), per-statement times the test prints:
  `postgres sharpe A: 120119 ms` (refused: `canceling statement due to statement timeout`), `sharpe B: 389 ms`,
  `sharpe C: 361 ms`; every other Postgres statement under 4 s (the next slowest `ramp C` 3,891 ms).
- **Locally, main at `caa99b35`** (`bazel test //core:ts_replay_postgres_test --strategy=TestRunner=standalone
  --run_under=<copy of tools/postgres/as_unprivileged.sh> ubuntu`), PASSED in 117.1 s: `sharpe A: 38702 ms`,
  `sharpe B: 43124 ms`, `sharpe C: 111 ms`. Same SQL shape for all three (only the symbol differs), so the symbol is
  not the cause; the time is.
- **The probe** (a temporary debug line, not committed: before each Sharpe statement on Postgres, print
  `pg_stat_user_tables` and `EXPLAIN` of the plan's own SQL):
  - before `sharpe A` and before `sharpe B`: every sample table `last_autoanalyze = null`, `n_mod_since_analyze` =
    every row; `EXPLAIN` shows `Seq Scan on gallery_prices t0 (rows=5)` and the final join as
    `Nested Loop (cost=0.20..1.54 rows=1)` with the whole `CASE ... power(...)` as its `Join Filter`. Times 40,847 ms
    and 37,765 ms.
  - before `sharpe C`: every table `last_autoanalyze = 2026-12-10 07:02:39`, `n_mod_since_analyze = 0`; the same SQL
    plans `Hash Join (cost=131.79..551.16 rows=174)`, `Hash Cond: (t28.date = t19.date)`. 77 ms.
- **The experiment**: the same probe with an `ANALYZE` sent once before `sharpe A`: `sharpe A: 236 ms` (Hash Join),
  `sharpe B: 94 ms`, `sharpe C: 114 ms`; the whole Postgres replay 11,238 ms against 88,070 ms without it; the test
  PASSED in 37.0 s against 117.1 s.
- **Precedent in the tree**: `TsScaleMeasureTest` already runs `ANALYZE` on its tables after loading them on
  Postgres (lines 175-176, 401).

## 3. The fix

After loading each sample table, the test's seed runs the statements its backend gives for a table just loaded:
`TestBackend.afterLoad(storedTable)`, none by default; `PostgresBackend` gives `ANALYZE <table>` (the name spelled by
the dialect's `storedName`, as the seed's `INSERT` spells it), so a loaded database answers with statistics, as any
real one would. The decision is the backend's, never the test's, as with `TestBackend.sessionSetUp`: a first version
that named Postgres in `TsReplayTest` was refused by `//core:census` ("a database named outside its owners", PR #184's
run 48499311944). The call stays in the test's seed (the user's ruling, section 6); only who writes the statement
moved. The 120 s `statement_timeout` stays as it is (it is set after the seed, so the `ANALYZE` runs without it); the
slowest statement becomes about 4 s. No lowering change: with statistics the Sharpe SQL plans and runs in 0.1 to
0.2 s.

## 4. What moves

No answer moves (the same statements, the same rows; only their plans). No baseline, golden, ledger or register
row. The test's run time on Postgres drops from 117 to 200 s to about 40 s. When the fix lands, the known-red entry
for `//core:ts_replay_postgres_test` can come off (people take entries off the known-red list; this PR does not touch it).

## 5. For the user's ruling

- **The fix's level**: in the test's seed (proposed), or in lite's own load step, so that every load on Postgres
  is followed by an `ANALYZE` of what it loaded. The second is a product question (a load is how data enters a
  database, `docs/DATA_IN_THE_PLAN_2026_11_09.md`), and any other test or user that loads and queries at once on
  Postgres meets the same race; it is not needed for this test.
- **Lean SQL (G3)**: not the cause here, but the Sharpe statement's shape (a join of two window-derived results with
  an error-raising `CASE` as its join filter) is what turns a bad row estimate into a quadratic run. Worth a note in
  the lowering's backlog; no change proposed now.

## 6. The ruling and the follow-ups (2026-12-10)

The user, 2026-12-10, through the orchestrator: "D1 okay", the fix in the test's seed. Recorded as follow-ups for
the user, **not done here**:

- **(b) Statistics after lite's own load on Postgres.** Whether lite's load step (a load is how data enters a
  database, `docs/DATA_IN_THE_PLAN_2026_11_09.md`) should run `ANALYZE` on what it loaded on Postgres, so that
  anything that loads and queries at once does not meet the same race with auto-analyze.
- **(c) The Sharpe SQL's shape (goal G3).** The statement joins two window-derived results with an error-raising
  `CASE` as the join filter; that shape is what turns a bad row estimate into a quadratic run. A candidate for the
  lowering's backlog.

Also found by the landing audit, for the user, not done here:

- `TsScaleMeasureTest` still sends its own `ANALYZE` on Postgres (under `ts.scale.handForms`); with
  `TestBackend.afterLoad` in place, that decision could move to the backend too.
- `TsIslandTest` and `TsDocumentsTest` also load and query at once on Postgres, and could meet the same race;
  `afterLoad` is there for them if they do.
