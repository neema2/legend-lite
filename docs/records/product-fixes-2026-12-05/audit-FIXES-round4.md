# Audit: claude/product-fixes-f4703r, 9584be78..454e7c7e (round 4)

**Verdict: land after fixes.** It needs two code fixes and four rulings from the user. It cannot land green today.

## BLOCKING

**B1. Merged filters still write a plain AND (inferred, high confidence).**
- Where: `Lowerer.java:2634` `mergeWhere`, and the HAVING and QUALIFY merges at `:2555-2557`, all through `Fold.mergeAnd`.
- What goes wrong: `filter(a)->filter(b)` is Pure's `a && b`, but it lowers to `WHERE a AND b`.
- Evidence: ShortCircuitTest's own header measured exactly this SQL raising on H2, DuckDB and SQLite (`EXISTS(...) AND <check> > 0`). M1 fixed it for `&&` inside one lambda only.
- Example: `O.all()->filter(o|$o.product->isNotEmpty())->filter(o|$o.qty->toOne() > 0)`. This round's row-lane check now raises for order 2. Pure answers `[[1]]`, and so does main. The same happens with round 3's `$o.product.id->toOne()`.
- Fix: when the appended predicate `raisesWithin`, merge with `Scalars.andAsPure(List.of(existing, predicate))`. Add the two-filter case to ShortCircuitTest.

**B2. Postgres can raise the check while planning (inferred; the mechanism is read).**
- Where: `Postgres.java:1055`. The check's raise goes through `branch()` (`:2008`), so it has no row term and no volatile term. It is a constant `CAST(text AS TIMESTAMPTZ)`, which is STABLE.
- Why it raises: PostgreSQL's `estimate_expression_value` simplifies every COALESCE argument after a non-constant one. It evaluates STABLE functions while estimating.
- When: the checked value is a pseudoconstant when Postgres estimates. That means an outer column in a correlated subquery (a PARAM_EXEC), or the other side's column in a join clause on a parameterized index path.
- Result: an error at planning, with no NULL in the data. Pure answers and main answers.
- The dialect already records this mechanism: `raiseAs`' comment notes the 124 cypher_parity_postgres regressions.
- Probe: `SELECT (SELECT count(*) FROM b WHERE b.x = coalesce(a.y, <raise>)) FROM a`.
- Fix: give the check's raise a row term that is never NULL, e.g. `coalesce(CAST(x AS VARCHAR), '')` passed to `raise(..., rowTerm)`. The value itself will not do: it is NULL exactly when the raise is due.

**B3. Not landable green until the user rules (read):**
- **Pins:**
  - The lean-SQL baseline was restored to its old values in a80e74c2, with 156 rows measured up.
  - The channel B judge ratchet is +520.
  - `OneEqualityLedgerTest.LINES` is still 13,857 in the tree. The +5 is not from this range.
- **Rows the user has not ruled (AGENTS.md: "a row the user did not rule is a defect"):**
  - S483 is a regression against main: a raise where Pure answers, on MariaDB. Its scope is probably every guarded lead/lag read in a window query, not one test (inferred).
  - S482 changes legend-engine's door: a model-code `toOne()` now raises there.
- **DataCube, not in FIXES.md (read):**
  - DataCube runs on lite's door (`/api/lite/v1`) and generates about 25 `toOne()` calls over nullable columns, meant as SQL's NULL flow:
    - `calc-presets.ts:36` (grain columns)
    - `query.ts:101` (case-insensitive filters)
    - `join.ts:51,109`
    - `checks.ts:65-70`
    - `timeseries-query.ts:95`, whose comment says "an empty one is SQL's null there"
    - `calc-fix.ts:65`, the "blank" fix, which promises a blank
  - Each now raises on an empty cell, so the whole grid errors.
  - The Java translators were switched to `trustOne` for the same reason; DataCube cannot simply follow, because it also targets legend-engine.
  - Not run here. The UI and DataCube CI lanes may go red.

## FOLLOW-UPS
1. `andAsPure` checks only the operands after the first. A raising left operand beside a non-raising right one stays a plain AND, which a database may skip. That gives a value where Pure raises; it is not a regression.
2. `raisesWithin` does not enter subqueries. DuckDB plans IN, EXISTS and scalar subqueries outside the CASE, as it did `= ANY(?)`. A check inside or feeding a subquery on `&&`'s right may still be reached (inferred).
3. Decorrelation and pushdown evaluate checks on rows Pure never reads: children of parents already filtered out, and orphan rows. This is the division and parse guards' class, now with a much larger population.
4. A window aggregate's argument is evaluated for rows outside every frame (e.g. `rows(1,1)`) (inferred).
5. `toOne(v, 'msg')` raises the size error, not the user's message. Pre-existing on the value lane, now on the row lane too.
6. `[]->cast(@Byte)->toOne()` now throws IllegalStateException (`PureSql.type(BYTE)`).
7. FIXES.md and S384 still say a relation column's `toOne()` is unchecked. LowerRelationDuckDbTest shows it is checked now.
   - Two moved answers (Dan's firm, Ann's lag) are not listed in FIXES.md.
   - Their pins are `assertThrows(Exception.class)`; tighten them to the message.
8. `DuckDb.java:1413`: `holdsACheck`'s javadoc now dangles above the new method.
9. MariaDB leaves a Map or Array slot's raise untyped (`castTarget` null), so the COALESCE may turn the value into text (inferred).
10. `list_contains` and `= ANY` may differ for a NULL needle whose raise is elsewhere (narrow).
11. TemporalFrame: re-entry through helpers no longer sees `spared`, which the old field held for its whole dynamic extent. Direct recursion is equivalent (read); the rest was not traced.
12. A scalar-carried `if`'s `toOne()` and many-stamped row-lane reads still flow; already recorded.

## Verified
- **Edition (read):** legend-engine's rows map a `[0..1]` `toOne` to `toOneAsTheDatabase`, and `Scalars.checked` is false for it, so the value flows. No file under `compiler/` changed.
- **Rules (read):** no new hook, flag or seam call, no `default ->`, and no SQL text or SQL function name in the lowering, which emits `COALESCE`, `ERROR` and `Case` records only.
- **Each dialect's choice (read):**
  - H2, DuckDB and SQLite keep their plain `coalesce` arms. Their laziness is the record's probe, which I did not run.
  - Postgres and MariaDB type the raise as its slot; MySQL inherits MariaDB's arm.
  - ClickHouse, BigQuery, Databricks, Snowflake, Trino and MongoDB use `checkAsCase`.
- **The `trustOne` switch (read):** the remaining `toOne`s are the 11 written-empty raises plus `SqlToPure:5506`, whose many-valued operand takes the `aggStrip` path to the database's own scalar subquery. Cypher's deliberate raises use the separate `raisingWhere`.
- **CoreContract count 5:** 253 to 252 is a real shrink (read).
- **Moved answers that are pinned with their message (read):** `!($o.qty->toOne()>0)`, the first lag, the missing firm, DuckDB's `[]->...->toOne()+1`, PlanMakerTest's list case, the islands' NULL flow, and MariaDB's expected failure.
