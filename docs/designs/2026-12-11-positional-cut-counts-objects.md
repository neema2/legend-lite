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

One class, `resolver/ObjectCut`, used by `resolveObject` when the chain has a positional op and a path the joined rows
JOIN crosses a to-many property (a path read through an `EXISTS` or an aggregate's own subselect adds no row):

1. **The objects.** Every filter up to the first (innermost) cut, over the joined rows (a filter and a sort commute);
   then one row per object (a `distinct` on the object's key and the columns the sorts and the later filters read),
   ordered by the key; then the sorts, and the cuts and what lies between them: each cut takes the first objects of
   the order so far, a tie broken by the earlier sorts, then the key. After a filter the order so far is applied
   again, whole, before the next sort or cut (a filter over an ordered relation keeps no order a database promises).
2. **The rows.** The joined rows, inner-joined to that distinct key list (the `IN`: lite's typed tree has no semi-join,
   and a new one would be a mechanism for no change of meaning), every non-positional op applied again (a row the query
   keeps without the cut is the row it keeps with it), ordered by ONE `ORDER BY`: the outermost sort's key, then the
   object's key, so each object's rows stay together, as in Pure.

- **The one `ORDER BY`** comes from `Sorts.sortBy`: a `sortBy` over a relation sorted by named or plain columns keeps
  that order behind its own key, as Pure's stable sort does (`sort` over a sorted relation already did). It changes
  only such a stacked sort. One pinned corpus query has one: legend-engine's `testSortByLambdaMultiple`,
  `Person.all()->sortBy(p|$p.lastName)->sortBy(p|$p.firstName)`, now `ORDER BY firstName, lastName` (two Johns in
  their last names' order, as Pure answers; legend-engine writes `ORDER BY firstName` and leaves the tie to the
  database; the test reads first names only, and its answer does not move): the corpus's `query::sort` family, DuckDB
  2,986 -> 3,010 characters, H2 2,729 -> 2,755, within the 2026-11-28 ruling ("up to 1000 chars if it's the right
  fix").

- **The key** is lite's identity of the class, the one `ClassSources` already gives every class source: the mapping's
  `~primaryKey` first, else its main table's PRIMARY KEY (legend-engine's `resolvePrimaryKey` order); under a
  flattened navigation, the navigated class's; for a union, each arm's own key (the stack builder's key threads, each
  null on the other arms' rows, so the identity join compares them null-safe, as Pure compares two empty values); on a
  milestoned table, the version's start dates too (all versions of one object are that many objects). A class with
  none is refused by name (question 1).
- **The joined rows are computed once:** the dialect shares them (one `WITH`), as it shares any repeated subtree.
- **`CutBeforeFanOut` is deleted:** no special case remains. #214's other fix, `sortBy(..)->reverse()` on a class query
  (`ClassSorts`), is kept.
- **Graph fetch and `first()` already count objects** (measured: both answer Pure's way with the new path off), so they
  are untouched.

## What it will not do

- **A filter between two cuts that reads a to-many property** (`take(3)->filter(p|$p.addresses.city == 'NYC')->take(1)`)
  is refused by name: after the first cut an object's own row holds one value of many. Rare; refused, never answered
  wrongly.
- **Two union arms over one table that share its key** count as one object when no arm has a key of its own.
- **Found by this work, not fixed by it** (each on `main` with no cut too): a stacked sort over an EXPRESSION key
  (`sortBy(p|$p.name->length())`) is not carried as a tie-break by a sort over it (`Sorts.carried` carries named and
  plain-column keys only); `Firm.all().employees` projected through a to-many repeats each person's rows (Alice's two
  addresses four times).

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
  - One pinned lean-SQL query grows: DuckDB `TypedProject` +587 characters and 3 subselects in the spike, +668
    characters (92,307 -> 92,975) and 4 subselects (138 -> 142) as built. It is
    `Emp.all()->filter(skills.name == 'Java')->sortByReversed(sal)->limit(1)->project(...)`: right on `main` for its data,
    wrong for a person with two matching skills.
- **The rule over generated orders of operations** (`CutCountsObjectsTest`, on DuckDB, H2 and SQLite), not a list of
  shapes: every sequence of up to three operations, and a fixed sample of four, from nine (a filter on an own property,
  through a to-one, over a to-many; a sort ascending, descending, and one whose key ties, an expression; `take`,
  `drop`, `slice`) with at least one cut, x three projections (a to-many, a to-one then a to-many, a to-one alone):
  about 2,000 queries, each checked against the same query without its cuts, the objects and their order from Pure's
  operations over a list of the test's people. Then the sources: a mapping's `~primaryKey` on a table with none, a
  table with no key (refused by name where rows multiply, answered where nothing does, an `EXISTS` included), a
  to-many mapped in the class mapping, a milestoned navigation, a union (the same id in both sets two people), a
  flattened navigation, and a `groupBy` terminal; and the first audit's failing queries by name.
- **What the generator found that the first version's grid had not** (the first audit's findings among them): a filter
  between a sort and the cut raised an internal error; stacked sorts lost the inner order; a union was refused for a
  key it has, then answered nothing (its identity join compared nulls with `=`); a to-one hop then a to-many was not
  seen to multiply; and on H2 a tie after a filter was cut in the database's order. All fixed.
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

## Amended 2026-12-11, after the first audit

The audit of the first build found the claim "in every shape" false: a filter between a sort and the cut raised an
internal error, stacked sorts lost the inner order, a version of a milestoned object and a union's arms were not told
apart, `~primaryKey` was not honoured, and tables with no key were refused where nothing multiplies. The rule and the
three answers stand; what changed is how the key is found (lite's identity of the class, above), when the path is taken
(only when the joined rows multiply), where filters run (before the first cut, then between the cuts), and the test
(generated orders of operations instead of a grid of templates). What is refused or left open is listed under "What it
will not do".

## Tier and landing

Tier 2 (`core/`). One PR, #214 reworked: `CutBeforeFanOut` out, `ObjectCut` in, `Sorts.sortBy`'s stable order, the
register row's text updated (no shapes left open), the grid and the probes as tests. `run-heavy` once on the final
commit; an xhigh audit against this design.
