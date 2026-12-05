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
