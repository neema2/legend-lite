# The determinism build (goal 1, invariant 1.6), 2026-12-07

Branch `claude/build-g1-determinism-f4703r`, from the order-rule spike's head (`claude/spike-g1-order-rule-f4703r`,
which holds the determinism spike `claude/spike-g1-determinism-f4703r` 61b48bd9 and main 808d54e6). Session
`session_0195rQEkNqDta8MPMS5YcFPF`. No pull request.

## The user's rulings it builds (docs/records/ROADMAP-goals-2-and-3-2026-12-06.md, 2026-12-07)

- **18** ("18 okay"): the three ladder pins of the database judge's DuckDB SQL (r06, r11, r12) rise +89 each.
- **19** ("it should let users write those but assert should not be allowed on those ... Tests for 19 and 20 can use
  hasSameElements"; 19b "yes in lite mode"): the equality rule of 2026-11-27 applied to (a) a written table under limit
  (defined), a limit with no sort over a database table (which rows are the database's: a sort is the only fix), (b) a
  join (undefined), (c) a group's list or joined text (undefined unless the aggregate orders it). Lite's edition only.
- **20** ("Yes on 20"): F1, F2 and F4 carry the query's order into the list or text they gather; the lean-SQL size pins
  rise by what that costs.
- **21**: a guard counting `ROW_NUMBER() OVER ()` in channel B DuckDB's judge statements, shrink-only, pinned at the
  measured value.
- **22** (no ruling needed): the zip fix -- a written list's rows carry their written positions (`SideOrdinal`), and
  `zipRows` stays ordered with a test that reaches it, or is deleted.

## The determinism spike's F-list (its report, verbatim in substance; it wrote no record until this one)

The sites that gather rows or number them with no ORDER BY, found by reading (a subagent surveyed every dialect but
SQLite; F1, F2 and F4 were verified in the code by the spike's author):

- **F1**, `ValueCollections.columnList`: a sorted single-column relation read as a list. `LIST(col)` had no ORDER BY and
  relied on the derived table's sort. FIXED here (decision 20).
- **F2**, `ValueCollections.collectAsList`: `relation->map(...)` as a list, the same pattern. FIXED here (decision 20).
- **F3**, `ValueCollections.rowMajorCellList`: `LIST_FLATTEN(LIST([cells]))` with no order (class columns). The same
  pattern; see the build's commits for whether it is included.
- **F4**, `ProductRelationText`: a relation's toString/toCSV text, a STRING_AGG ordered only by the relation's own lifted
  sort keys; a written TDS, a concatenate or a collection relation was gathered unordered. FIXED here (decision 20).
- **F5**: the remaining arrival numbering in `SideEqualities.rowNumber` and `SideOrdinal`'s fallback, reached by a
  COMPUTED list's explode, a DISTINCT over a sorted subselect, and a LIMIT over a sorted subselect. FOLLOW-UP.
- **F6**, `Lowerer` around 1180-1190 (`Fold.cellPresentFiltered`, `Fold.unnestColumn`): rows at the root from a map
  over a sorted relation, where the outer select has no ORDER BY. FOLLOW-UP.
- **F7**, `gridReport`: `ROW_NUMBER() OVER ()` (H2 and DuckDB only). FOLLOW-UP.
- **F8**, Snowflake: a running window `ARRAY_AGG` with no WITHIN GROUP. FOLLOW-UP.

The one order reader for F1, F2 and F4 (`ValueCollections.gatheredOrder`): the relation's own ORDER BY lifted
(`Render.liftOrder`); else the one a star wrapper's subselect states (`carriedOrder`, as `rowMajorTaggedList` reads it);
else the ordinal its plan defines (`SideOrdinal.defined`: a written `#TDS`, a concatenate's operands in turn, a written
list's positions). A relation whose query defines no order (a store read with no sort) still gathers in the database's
order: a product `toString` or list of it is the database's order (S446's kind), and decision 19 refuses an equality
over it.

## Follow-ups (decision 19 (e), written up only)

- Window columns (`TypedExtendWindow`): a `joinStrings` or a list over a window partition with no order in it is not
  classified by `OrderView.chosenByTheDatabase`.
- A `joinStrings` or `makeString` over plain unordered rows outside any group (the text rule the code notes as deferred,
  measured 2026-11-24 at about 30 corpus tests).
- A single value taken from a pick (`limit(1)` then a property): left to the position-read rule where it is an `at`,
  `first`, `head` or `last`; a pick to one value by `limit(1)` is exempt as "one value" today.
- F5 to F8 above.

## Measurements and pins

(Filled in as each item lands.)
