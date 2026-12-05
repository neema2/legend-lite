# Lite against legend-engine: toOne() of an empty value, shape by shape (measured 2026-12-05)

This follows `engine-toOne-answers.md`: the same model, data and shapes. ORDERS row 2 is all NULL, and its product
join misses.
- **Who measured:** a measure-only session, session_0195rQEkV238KsiKTuWDtPH2. Its sources, jars and raw outputs are in
  its scratchpad, `/tmp/claude-0/s/929413990743/scratchpad/` (`LITE_REPORT.md`, `TABLES.md`).
- **Lite at legend-engine's door:** `edge.PureV1Routes.execute(body, edge.EdgeServer.runner(null))`, the shipped
  pure/v1 runner, as `PureV1EdgeGoldenTest` records it.
- **Lite's own door:** `LiteV1Api.route("/api/lite/v1/query/run", ...)`, as `LiteV1PlanningTest` runs it.
- **The two builds:** main `837c14a5`, and the tip `origin/claude/product-fixes-f4703r` at `2c559943`. Each was built
  as `//core:server_deploy.jar`.

## Findings

1. **The tip moves no cell of lite at legend-engine's door**, on either database. Its toOne() check reaches lite's own
   door only.
2. **Lite's own door, main -> tip: two cells move.**
   - `!(qty->toOne() > 0)` in a filter: `[[2]]` -> `[]`. This contradicts the round-3 audit's reading that the new
     `NOT COALESCE(x>y, FALSE)` answers as the deleted guard did. To be explained by the product-fixes worker.
   - `$x.product.id->toOne()`: rows -> 422 "Cannot cast a collection of size 0 to multiplicity [1]".
   - Still unchecked at the tip: `$x.product->toOne().id` (and `+ 1`), and every plain `[0..1]` property's toOne()
     (S3 of the round-3 audit).
3. **Where lite at legend-engine's door differs from legend-engine.** Every one of these is the same on main: none is
   the tip's.

   | Shape | legend-engine | lite at legend-engine's door |
   |---|---|---|
   | filter `!(qty->toOne() > 0)` | `[]` (`where not QTY > 0`: NOT NULL drops the row) | `[[2]]` |
   | `Order.all()->filter(x\|false)->toOne().id + 1`, and `->toString()` | zero rows | one row `[null]`, from a scalar subquery |
   | `#>{DB.ORDERS}#->filter(r\|false)->toOne()` | `[]` | raises "Cannot cast a collection of size <computed> to multiplicity [1]" |
   | `->filter(x\|false)->map(x\|$x.id)->toOne()` | `[]` | raises on DuckDB; on H2 "LIST_GET reached a dialect without a list encoding" |
   | `->graphFetch(...)->serialize(...)->toOne()` | refused at planning | one String cell `"[]"` |
   | a graph fetch, checked or not, or a class result, whose `[1]` property is NULL in the row | raises at execution: "Property of multiplicity [1] can not be null" | `"name":null`; the checked form reports `defects: []` |
   | storeless `[]->cast(@Integer)->toOne()` (and `+ 1`, `toString()`, a let, `[1,2]`) | raises in its Java node | refused: "no runtime: the request names none and the query has no ->from(runtime)" |
   | an empty class answer | `objects: []` | `values: []` (a format difference) |

4. **H2 and DuckDB differ in lite**, where legend-engine's two databases agree everywhere.
   - At lite's own door, `[]->cast(@Integer)->toOne() + 1` answers `[[null]]` on DuckDB and raises on H2. On DuckDB the
     `+ 1` swallows the raise, on main and on the tip: a NULL where Pure raises.
   - `->map(x|$x.id)->toOne()` and `[1,2]->toOne()`: H2 refuses ("LIST_GET" or "LIST_FILTER reached a dialect without a
     list encoding"), DuckDB raises.

## What follows (the orchestrator, 2026-12-05)

- **Two lite defects, on every door.** Each is a product bug:
  - a `[1]` property NULL in the row is served as null, where Pure and legend-engine raise;
  - DuckDB swallowing the raise under `+ 1`.
- **The rest are differences at legend-engine's door,** all already on main. legend-engine's own answers are now
  measured. By the user's direction for the compatibility editions ("should do what each engine does"), each is
  matched in legend-engine's edition, or brought to the user as a register row. They go on one follow-up list.
- **The move at lite's own door** (`!(toOne() > 0)`) goes back to the product-fixes worker before anything lands.

## Round 3: lite at 3701f617 (measured 2026-12-05, the same session)

`origin/claude/product-fixes-f4703r` at `3701f617` holds four commits: the && / || short-circuit (`7f68d6b5`), the
row-lane toOne() check (`4efa1a94`), the record (`bf057018`), and DuckDB's typed raise (`3701f617`). The whole probe was
rerun on H2 and DuckDB, plus four && / || shapes that legend-engine's runner was asked too. Raw outputs and tables are in
the measuring session's scratchpad, `LITE_REPORT.md` section "Round 3" and `TABLES3.md`.

1. **legend-engine's door: nothing moved against main,** on either database, in any shape. Every cell that matched
   legend-engine still matches. The differences in section 3 above are unchanged.
2. **Lite's own door: 18 cells moved on H2, 20 on DuckDB,** all from rows to Pure's raise:
   `422 {"kind":"data","message":"Cannot cast a collection of size 0 to multiplicity [1]","raise":"sizeNotMultiplicity"}`.
   - Project or extend of the empty property: `1.project.int`, `1.project.str`, `1.project.relationApi`,
     `1.relation.extend`.
   - Something after `toOne()`: `2.plus1`, `2.toString`, `2.abs`, `2.toUpper`, `2.length`, `2.floatTimes`, `2.concat`,
     `2.isEmptyAfter`, `2.relation.plus1`.
   - Filters: `3.filter.eq`, `3.filter.ne`, `3.filter.gt`, `3.filter.notGt`. The whole query raises when any row's
     `toOne()` is empty, as Pure evaluates the filter on every row. legend-engine answers rows, because `toOne()` is a
     no-op there.
   - The association: `4.assoc.propToOne`.
   - DuckDB only: `7.const.plus1` and `7.const.plus1.fromRT` (`[]->cast(@Integer)->toOne() + 1`), which were `[[null]]`.
     H2 already raised.
   - `!(qty->toOne() > 0)`, which answered `[[2]]` on main and `[]` on `2c559943`, now raises.
3. **&& / ||, guarded by isNotEmpty / isEmpty.** legend-engine answers the same on H2 and DuckDB. At `3701f617` lite
   agrees with it at both doors:

   | Shape | legend-engine | Lite, own door, `2c559943` | Lite, `3701f617` (both doors) |
   |---|---|---|---|
   | `filter(o\|$o.product->isNotEmpty() && ($o.product.id->toOne() > 0))` | `[[1]]` | H2 `[[1]]`; DuckDB raised | `[[1]]` |
   | the same Boolean projected | `[[1,true],[2,false]]` | raised on both | `[[1,true],[2,false]]` |
   | `filter(o\|$o.product->isEmpty() \|\| ($o.product.id->toOne() > 0))` | `[[1],[2]]` | H2 raised; DuckDB `[[1],[2]]` | `[[1],[2]]` |
   | the same Boolean projected | `[[1,true],[2,true]]` | raised on both | `[[1,true],[2,true]]` |

4. **Still not Pure's answer at lite's own door.** Each is the same as main, and goes on the follow-up list:
   - `$x.product->toOne().id`, `->toOne().id + 1` and the filter `!= 10` read through a missing join as NULL. Pure
     raises.
   - `...->filter(x|false)->toOne().id + 1`, and `->toString()`, answer `[[null]]`. Pure raises.
   - A `[1]` property NULL in the row is served as `null` in a graph fetch, checked or not, and in a class result. Pure
     and legend-engine raise.
   - `[1,2]->toOne()` on H2: lite's H2 dialect does not write the list operation yet (`LIST_FILTER`). DuckDB raises
     size 2.
