# 2026-10-31 — The seam program's S3a, remainder: the staticizer deleted; a dynamic pivot's key compared as the database's text; no read at planning remains

The decisions log D91; the plan `docs/PLANNER_DRIVER_SEAM_PROGRAM_2026_10_30.md` §4 (S3a).

1. **Measured first (a temporary switch, reverted):** `DynamicPivot.staticize` made a no-op on the three heavy channel B
   lanes this container runs: it was reached by 28 dynamic pivots on each of H2, SQLite and Postgres (the relation
   suites; 0 elsewhere), and every per-test outcome, message and diff count stayed identical to the baseline -- the
   keyed form downstream (`JudgePlans`, `PlanMaker.keyed`: the keys read by the plan's first step when it runs)
   already planned them.
2. **Found on the way, a bug in the shipped keyed pivot:** its body compared a key as `on = CAST(? AS <slot>)`, the slot
   the store's Pure type (Float, so DOUBLE), not the column's physical REAL; a REAL `3.14` widened to
   `3.140000104904175` matched no key, and its pivot column came back null -- on DuckDB (the platform's own database)
   and H2; SQLite, whose REAL is a double, matched. This is audit finding D of 2026-08-18, which the staticizer had
   fixed for itself (its `DynamicPivotKeyLiteralH2Test`). Fixed in `KeyedPivot`: a non-text key is compared as
   `CAST(on AS VARCHAR) = ?`, the database's own text against the text the keys step read from the same column
   (`_pct_t`), so a key matches exactly the rows it was read from whatever the column's type; a text key keeps
   `on = ?`. `KeyedPivotKeyRoundTripTest` (DuckDB, H2, SQLite: a REAL key; timestamps at whole seconds and below) fails
   on DuckDB and H2 without the fix and passes with it. The SQL of every dynamic pivot whose key is not text changes
   (its CASE's comparison); its answers change only where a key matched no row before.
3. **Deleted:** `driver/DynamicPivot.java` (the staticizer, its key reader, its key-literal spelling) and its call in
   `BodyDriver.lowerAndPrepare`; `DynamicPivotKeyLiteralH2Test` (its cases carried by the new test, on three
   databases). No statement is read at planning by any path now: the column probe (S3a's first part), the wire
   probe's describe (S3b), the grid probe (S3c) and the staticizer's key read are gone.
4. **Guards, dated:** `JavaEvalLedgerTest` `DynamicPivot.java`'s row retired and `BodyDriver` 2,318 -> 2,310 (the
   static pivot's call and key reader gone); the driver register loses `DynamicPivot.java`; `ArchitectureTest`'s two
   comments, `SqlDialect.needsStaticPivot`'s doc (the flag stays: no native PIVOT, a named pivot written as the CASE
   emulation), `SqlExpr.DeferredTdsString`'s doc and the driver's `package-info` updated.
5. **Measured locally:** `bazel test --lockfile_mode=error //gates:local` (`--local_test_jobs=2`): 447 pass, 1 skipped,
   and the 9 that start a Postgres refuse root here and pass 9 of 9 unprivileged; `corpus_duckdb`, `corpus_h2`,
   `pct_channel_b` 17 of 17, uncached; the heavy lanes by hand: channel B on H2 1 of 1, SQLite 4 of 5 (essential at
   332, the pre-existing main red) and Postgres 5 of 5 (unprivileged), every per-test line identical to the baseline taken before
   the change (none of their suites pivots on a REAL column). The server and cloud lanes: the five lane sessions
   measure this head next, the pivots' body statements changing by design.
