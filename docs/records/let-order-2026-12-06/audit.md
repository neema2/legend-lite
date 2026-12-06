# Audit: claude/fix-let-order-f4703r @ 3914221b (base 837c14a5)

## Verdict: LAND AFTER FIXES. The fixes are text only. The code is correct for its claimed shape.

## BLOCKING (text only)

B1. The one-seam shrink is not real (read). Location: `OneSeamLedgerTest.java:211`, and the record's "Pins".
The three asserts' calls (`DatabaseAsserts.java:146,479`, `HostAsserts.java:158`) still reach `SqlDialect.render`: `heldLet` calls `gridRead`, which calls `render`. They are now two wrappers deep, and the guard follows one level. AGENTS.md says a call through a wrapper counts, so the honest count stays at 110. The guard forces 107, so keep the pin. Fix: the comment and the record say "107 measured; honest 110 unchanged; the calls moved behind a second wrapper", as in the file's PlanStyle "HONEST NUMBER" precedent. The CoreContract drop (1368 -> 1367) is real.

B2. The frame exemption's reason is false (read). Location: `StagedRows.java:253-262`, and the record's "(frames excepted: the test road's eager run)".
- A frame's rows are not held. `LetPlanner.java:33`: "a FRAME is an execute call whose chain its readers splice".
- `TestKinds.java:264-275`: under the database judge the frame "is never run at its let". The host judge's run is a Check whose rows are dropped, and readers paste the chain.
- So `let r = execute(...); executeInDb(insert); assert($r...)` reads the rows after the effect. This was already true on main, but the branch now exempts it from the new refusal on a false ground.
- Fix: correct the comment and the record now. Refusing frames needs a corpus measurement first, because alias lets reach frames transitively.

B3. The S129 draft does not say what the code does (read). It says any other database-reading let read across an effect is refused. The code also:
- (a) exempts lambda lets (Pure-consistent, unstated);
- (b) exempts frames, which stay spliced (B2: a divergence with no row);
- (c) leaves `$q->eval()` reads (the known limit) as a silent wrong answer;
- (d) misses a raw read nested in a value (`let n = executeInDb('select..')...->size()`). `StagedRows.touched` (around line 296) never counts `TypedRawSqlRelation`, and STAGED_GRID covers only a value that IS the raw read;
- (e) splices catalog values;
- (f) refuses by name where the dialect has no temp-table spelling (MariaDB, MySQL, Trino, Snowflake, Databricks, BigQuery).
All must be in the draft before it goes to the user.

## FOLLOW-UPS
1. Latent regression versus main (inferred). For a catalog-only value, `PlanMaker.planLet` STAGED_VALUE (`PlanMaker.java:564`) splices and makes no table, but `heldLet` binds the asserts' sides to `legend_stage_<let>_value<i>`. The run fails with "table not found" where main answered. Reach 0 measured. Decide the catalog case in one place both sides read.
2. A catalog-only non-scalar let read after an effect is refused, although the catalog cannot change.
3. On H2 the held table is `ON COMMIT DROP`. A DDL `executeInDb` before the read commits and drops it, so the read fails loudly. The same holds for STAGED_GRID.
4. A Number value lowered as a Tagged root has several columns, so `SELECT *` as a scalar subquery fails loudly.
5. Name collisions: a let named `n_value0` that is staged; Postgres's 63-character truncation.
6. `BodyClass.java:738` and the record cite `stagedValueLet`, which does not exist. The refusal text says "to one", but zero-or-one is held too.
7. `GeneratorSplice.touchesTheDatabase` is already the broader "reads the database" predicate and could be reused.

## VERIFIED
- Plan order (read): the CREATE TEMPORARY TABLE ... AS Update is placed at the let's turn. The table is dropped after the answer, on commit (H2) or by rollback, the STAGED_GRID lifecycle.
- Dialects (read): spellings exist for DuckDB, H2 (LOCAL, TRANSACTIONAL), SQLite, Postgres and ClickHouse. The others refuse loudly. Create and read both use the BARE name.
- Zero-or-one (read, partly inferred): the scalar root is a FROM-less one-column SELECT. The reader's `ScalarSubquery` keeps the let's multiplicity, so empty reads as NULL, exactly as the splice did. Egress text conversion needs a bare column, which a FROM-less root never has.
- Consistency (read): `readAfterEffect` and the refusal use the same effect set and both follow lets transitively. The lambda check matches only a `TypedLambda` literal. The only other exemptions are one-cell values and frames.
- Product unchanged (read): `PlanMaker.plan` calls `QueryDoor.refuseTestOnly` first and refuses every database effect, so STAGED_VALUE and the refusal never fire on a product query.
- Rules (read): no new hook, flag or SqlDialect call site. `heldLet` is an exhaustive switch. No pin moved up, and `JavaEvalLedgerTest` is untouched.
- Not run: no Bazel. The stress corpus and PCT on other databases are untested by the record; CI holds them.
