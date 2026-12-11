# A positional cut on a class query counts the class's objects (2026-12-11)

**Signed off:** the user, 2026-12-11: "Yes to the three questions" (a class with no primary key refused by name; each
object's rows together, ordered by the sort's key then the object's key; the lean-SQL growth accepted).

## The problem

`take`, `drop` and `slice` on a class query, followed by anything that reads a to-many property, count JOINED ROWS,
not objects. `Person.all()->sortBy(p|$p.name)->take(1)->project(~[name:x|$x.name, city:x|$x.addresses.city])` gives one
row on `main` (one of Alice's two addresses); Pure gives two. `->drop(2)` drops Alice's two address rows and gives Bob,
Charlie and Diana; Pure gives Charlie and Diana. Measured on `main` with 14 probe shapes on DuckDB, H2 and SQLite: every
one wrong on all three, and a `distinct` among the ops raises an internal `IsolationWall`.

The cause is structural: `StoreResolver.resolveObject` joins every navigation the chain reads, then folds the ops over
the joined rows, so a cut sees one row per element of every to-many join. PR #214's `CutBeforeFanOut` moves some joins
above the cut: a special case that leaves six shapes wrong (a to-many mapped in the class mapping, a to-one hop an op
reads, a `groupBy` terminal, a filter on the projected path, a milestoned navigation, a `distinct`).

## The rulings it rests on

- **Pure's meaning:** `take` is "the first `count` elements of a collection" (legend-pure,
  `essential/collection/slice/take.pure`): of `Person.all()`, people. The upstream-fidelity tenet: lite follows Pure.
- **legend-engine** raises on the shape, an internal error (a `->toOne()` on an empty collection in its SQL builder,
  `pureToSQLQuery.pure:3658`): register row `class-cut-before-project` (the user, 2026-12-11: "yes add the row").
- **The user, 2026-12-11:** "Yes do the spike, follow pure to do things correctly".
- **No fallbacks (invariant 4):** what the mechanism cannot key is refused by name.
- **SQL size pins:** a pin that grows needs the user's word; the 2026-11-28 ruling allows "up to 1000 chars if it's the
  right fix" (`docs/records/edition-homework/step-6b/PLAN-OF-RECORD-2026-11-27.md:682-683`).

## The approach

**One rule:** a query with a positional cut answers what the same query without the cut answers, restricted to the
objects the cut selects, in the same order. In SQL, an `IN` on "the first N objects" with one top-level `ORDER BY`
(the user, 2026-12-11: "Is this not just an exist with a top level order by?": it is).

One class, `resolver/ObjectCut`, used by `resolveObject` when the chain has a positional op and a path it reads crosses
a to-many property:

1. **The objects.** The ops from the cut down, over the joined rows, made one row per object before the first sort or
   cut (a `distinct` on the object's key and the columns the ordering reads), ordered by the key, then the sorts and
   the cut: the cut takes the first objects of the sort's order, a tie broken by the key.
2. **The rows.** The joined rows, inner-joined to that distinct key list (the `IN`: lite's typed tree has no semi-join,
   and a new one would be a mechanism for no change of meaning), every non-positional op applied again (a row the query
   keeps without the cut is the row it keeps with it), ordered by ONE `ORDER BY`: the outermost sort's key, then the
   object's key, so each object's rows stay together, as in Pure.

- **The one `ORDER BY`** comes from `Sorts.sortBy`: a `sortBy` over a relation sorted by named columns keeps that order
  behind its own key, as Pure's stable sort does (`sort` over a sorted relation already did). It changes only such a
  stacked sort; none of the pinned lean-SQL queries has one.

- **The key** is the primary key of the mapping's source (its main table's, seen through the class mapping's join slots,
  navigations and filter; a `~groupBy` or `~distinct`, its columns), read on the joined row. A source with none is
  refused by name (question 1).
- **The joined rows are computed once:** the dialect shares them (one `WITH`), as it shares any repeated subtree.
- **`CutBeforeFanOut` is deleted:** no special case remains. #214's other fix, `sortBy(..)->reverse()` on a class query
  (`ClassSorts`), is kept.
- **Graph fetch and `first()` already count objects** (measured: both answer Pure's way with the new path off), so they
  are untouched.

## What it will not do

- It does not change what a filter over a to-many property means. `filter(p|$p.addresses.city == 'NYC')` keeps lite's
  current meaning, which is legend-engine's (the matching address rows). Pure's `==` is collection equality
  (`equal.pure`'s tests: `['a', 'b'] == ['a', 'b', 'c']` is false), so in Pure that filter keeps nobody whose cities are
  not exactly `['NYC']`. That is a second difference from Pure, brought to the user on its own.
- It does not change a query with no positional cut, or one whose paths cross no to-many property: there the rows are
  the objects, and the cut and the order of its ties are `main`'s.
- It does not fix `distinct()` followed by a to-many projection with NO cut, which raises an internal `IsolationWall` on
  `main` (found by this work, a separate bug); with a cut the objects are distinct by their key and the query answers.

## The proof

- **The spike** (scratch branch `claude/spike-cut-on-keys-1796968195`, not for merging):
  - 20 probes pass on DuckDB, H2 and SQLite: the six shapes above, the four #214 covers, `drop`, a graph fetch,
    `first()`, the order of each object's rows, and three controls that must not move.
  - The whole core integration suite passes on all three databases, 2,001 tests each. One of them,
    `testFilterSkillSortSalLimit`, caught a flaw in the spike's first draft (the filters were not applied again), now
    fixed.
  - One pinned lean-SQL query grows: DuckDB `TypedProject` +587 characters and 3 subselects. It is
    `Emp.all()->filter(skills.name == 'Java')->sortByReversed(sal)->limit(1)->project(...)`: right on `main` for its data,
    wrong for a person with two matching skills.
- **The rule over a generated grid** (`CutCountsObjectsTest`, on DuckDB, H2 and SQLite), not a list of shapes: every
  cut (`take`, `drop`, `slice`, `limit`) x five filters before it (none, an own property, a to-one hop, a to-one hop
  then a to-many in the projection, a filter over a to-many) x three sorts (ascending, descending, one with ties) x a
  filter after it or none x four projections (a to-many association, a to-one hop then a to-many, a to-one alone, a
  to-many beside a to-one): 480 queries, each checked against the same query WITHOUT the cut, the test cutting the
  object list itself from the database's own order. Also: no sort, a `groupBy` terminal, a to-many mapped in the class
  mapping, a milestoned navigation. Its first run found two flaws the hand-written probes had not: ties cut in the
  database's order, and a class-mapping source refused for want of a key it has. Both fixed.
- **The PR:** the grid, the probes, a refusal test; the stress suites and the corpora through CI and `run-heavy`.

## The user's answers (2026-12-11, "Yes to the three questions")

1. A class whose mapping's source declares no primary key: a cut before a read of many values on it is refused by name.
   legend-engine's own rule where it needs an object's identity in SQL is the same (`pureToSQLQuery.pure:4042`,
   `addPkForAggregation`: "There is no primary key defined on the table ... A primary key must be defined in the table
   definition in PURE to use this feature"). One of lite's own tests met it: `RelationalMappingIntegrationTest`'s large
   domain model declared no keys, so its tables (and the lean-SQL set's captured copy, model 544) now declare their
   `ID`s, as AGENTS.md's common mistake 10 asks of a test's model; its expected answer is unchanged.
2. The order: each object's rows together, by the sort's key then the object's key.
3. The lean-SQL pin: the one pinned query's growth accepted.

## Tier and landing

Tier 2 (`core/`). One PR, #214 reworked: `CutBeforeFanOut` out, `ObjectCut` in, `Sorts.sortBy`'s stable order, the
register row's text updated (no shapes left open), the grid and the probes as tests. `run-heavy` once on the final
commit; an xhigh audit against this design.
