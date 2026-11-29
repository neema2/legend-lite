# One equality: the burn-down list

The user, 2026-11-29: "Do we have new list of everything need to fix including all the h2 refusals bc we don't use h2
array? Need to burn this all down to zero."

This file is that list. Every entry is something that is not yet "one comparison, one rule, one answer in every
place", measured, with its count. An entry leaves when its count is zero; nothing is parked anywhere else. The
guards (section 5) read their exception lists from the same facts, so the list cannot drift from the code.

Measured at `7fec4f174` (scratch branch `claude/one-equality-grid`) with the equality grid: 3,199 comparisons, each
asked in about 20 places (a query's statement, `if`, `!`, a list function's lambda, a filter, the list functions, a
test's asserts under each checker). Tools: `tools/equality-measure`; `burn.py` groups a run by cause.

## 1. DuckDB: 137 of 3,199 comparisons are not right in every place (3,062 are)

| # | Cells | Rows | What | Where |
|---|---|---|---|---|
| D1 | 269 | 54 | Refused: a comparison that needs a statement of its own stands inside a list function (two tables: 52 rows; `[..]->cast(@Number)->sort()` against Floats; a membership past a `take`) | kept-in-map, list-filter, list-exists, list-forAll, reads-element |
| D2 | 66 | 33 | Refused (`IllegalStateException`): `removeDuplicates` / `isDistinct` over dates of mixed precision or a year beside another kind | the two functions |
| D3 | 20 | 10 | Fails at run (`DataError`): the same two functions over a date built to the hour, or a date-time typed `Date` beside a year | the two functions |
| D4 | 18 | 9 | **Wrong answer (true)**: `removeDuplicates` / `isDistinct` call a day and a date-time, an Integer and a Float under `Number`, a sorted Number and a Float, the same element | the two functions (and one assert each under the host checker: the enum-against-its-name leniency) |
| D5 | 6 | 3 | **Wrong answer (false)**: the same two functions call a date-time built to the hour and one built to the minute at one instant, and a day typed `Date` and the same day written, different | the two functions |
| D6 | 16 | 15 | Refused (`NotImplemented`): `contains` over a computed list beside a literal of another number kind (10); `hasSameElements` in four shapes (a Variant against another type under an upcast, ...) | contains-computed, hasSameElements |
| D7 | 16 | 4 | Compile error where the comparison should answer: a computed Float beside a written Integer or Decimal, and the reverse | lets, reads-element, function-generic, contains-computed |
| D8 | 12 | 12 | Refused (`TypeInference`): two tables passed to a generic function | function-generic |
| D9 | 14 | 9 | The database checker declines by name: a child declared under its parent's type against a parent (5 rows), and four single asserts | assertEquals, assertNotEquals, assertSameElements, assertContains |
| D10 | 4 | 2 | The database checker fails to decode the record: a list holding a child and a parent (a record of 7 fields under a slot of 6) | assertEquals, assertNotEquals |
| D11 | 3 | 1 | Refused: the max of a mixed list under `removeDuplicates`, `isDistinct`, `assertSameElements` | those three |
| D12 | 2 | 2 | Fails at run: an optional object of a class with no key, read as a list element | reads-element |

| D13 | -- | 1 test | **Wrong answer in the database checker**, found by the real suites (`AssertBarTest.aDateTimeIsComparedAtEveryDigitItCarries`): `assertEquals(%2020-01-01T10:00:00.123456, [%2019-01-01, %2020-01-01T10:00:00.123456789]->max())` passes in the database and fails on the host: a date-time's digits past the microsecond are lost where a mixed list's date-times meet | the test |

The two checkers (6,123 assert cells agree): they differ on 2 verdicts, where the HOST passes an enumeration's value
against the String of its name in `assertSameElements` and `assertContains` (two types: the database checker fails
them, rightly); and on 7 failure messages (5: a table's Decimal cell printed `1` by the host and `1.0` by the
database; 1: a nested object's class printed `?` by the host in `assertContains`; 1 to place).

## The three databases side by side (comparisons of 3,199, by what happens across their places)

| | right in every place | refused in every place | answered only in some | fails somewhere | a wrong answer somewhere | two places contradict |
|---|---|---|---|---|---|---|
| DuckDB, landed `ec4e388b3` | 1,286 | 0 | 1,147 | 351 | 361 | 48 |
| DuckDB, now | 3,062 | 0 | 81 | 47 | 5 | 8 |
| H2, landed | 1,178 | 296 | 738 | 666 | 266 | 49 |
| H2, now | 1,438 | 623 | 761 | 342 | 10 | 29 |
| SQLite, landed | 1,301 | 8 | 1,044 | 323 | 379 | 138 |
| SQLite, now | 2,194 | 10 | 520 | 343 | 33 | 103 |

Zero in the last three columns and 3,199 in the first, on every database, is the finish line.

## 2. H2: 1,761 comparisons not right in every place

Cell by cell against the landed code: 4,747 cells that answered there do not now, 1,059 that did not do.

| # | Cells | Rows | What |
|---|---|---|---|
| H1 | 24,900 | 1,736 | **H2 has no list encoding in lite.** Its dialect carries a list as a JSON array and refuses every list function by name ("reached a dialect without a list encoding": element at an index, filter, transform, sort, reduce, position, distinct, max, min, range, membership, `exists`, `forAll`, `isDistinct`, an unnest). H2 has a native ARRAY type with `ARRAY[...]`, `ARRAY_AGG`, `CARDINALITY`, `ARRAY_CONTAINS`, element access, `UNNEST ... WITH ORDINALITY` and an array built from a sub-query, none of which the dialect uses. Most of these cells never answered on H2; about 2,360 of them answered on the landed code through the whole-side forms this branch deleted (objects, containers, `hasSameElements`), and are refused now |
| H2 | 974 | 468 | `hasSameElements` where it stands, on a database that compares two lists by their rows: refused by name (the same root as H1) |
| H3 | 458 | 127 | Maps: no MAP type, no `MAP_FROM_ENTRIES` on H2 (a map in a comparison fails at run or is refused) |
| H4 | 156 | 60 | A statement H2 cannot parse (`WITH __bs0 AS (SELECT 0 AS "__ix" ...`): the host checker's read of a side |
| H5 | 104 | 8 | Fails at run: a date-time read as JSON text (`Invalid value "JSON '""2020-..."'" for parameter "dateTime"`): an object keyed by a date-time |
| H6 | 66 | 33 | The same refusal as D2 (`removeDuplicates` / `isDistinct` over dates of mixed precision) |
| H7 | 67 | 27 | Small: a collection cast to a multiplicity (36), two tables to a generic function (13), a mixed list's membership of a date (10), an empty map (8) |
| H8 | -- | 10 + 29 | **10 comparisons with a wrong answer somewhere, 29 where two places contradict**: to list row by row |

## 3. SQLite: 1,005 comparisons not right in every place

Cell by cell against the landed code: 4,368 cells that answered there do not now (about 900 of them the ruled
compile error for a date against another type, as on DuckDB), 7,850 that did not do.

| # | Cells | Rows | What |
|---|---|---|---|
| S1 | 1,113 | 468 | `hasSameElements` where it stands: refused by name (SQLite compares two lists by their rows) |
| S2 | 529 | 311 | **Fails at run, new on this branch**: `misuse of aggregate function COUNT()` -- the statement that binds a mixed list for an assert (`EqOverRows.listOverRows`) is not valid SQLite |
| S3 | 303 | 66 | An unnest in a select list: SQLite has no set-returning function there |
| S4 | 138 | 4 | A Decimal's arithmetic (SQLite holds no exact decimal) |
| S5 | 85 | 62 | Two lists of exact numbers written at two scales: refused by name |
| S6 | 66 | 33 | The same refusal as D2 |
| S7 | 142 | 30 | Small: a collection cast to a multiplicity (80), an element past the end (34), two tables to a generic function (13), a mixed list's membership of a date (10), the checker's kind gate (5) |
| S8 | -- | 33 + 103 | **33 comparisons with a wrong answer somewhere, 103 where two places contradict**: to list row by row |

## 4. Not measured by the grid

| # | What | How it is known |
|---|---|---|
| N1 | The rule is restated per carrier: "exact numbers by their value", "two types are never equal" and "a date-time by its instant" are written once for single values (`Equalities`), once for forms (`EqForm`, `CanonicalRenderSql`), once for mixed lists (`TaggedLists`, `KindFamilies`) and once for a table's cells (`SideEqualities.grids`) | read in the code |
| N2 | Tables: one comparison shared by a query and the test checker, with a cell rule of its own, still in `SideEqualities` | read in the code |
| N3 | The single-value rule and the mixed-list rule are not in the clean classes (`Equalities`, `TaggedLists`, `MixedEncoding`) | the ledger: 13,138 old lines, 835 clean |
| N4 | Other assert families with SQL of their own that compares values: the per-element quantified equality, the subset fold | not examined |
| N5 | Relation-level operations (`distinct`, `groupBy` keys, a join's condition over two columns): the database's own equality; whether each holds to the rule for every pair of column types | not examined, not in the grid |
| N6 | The real suites on this commit: the build, the guards' pins, core's tests, PCT, the corpus | the worker's run of `4c52a7fe4` is pending; nothing run on `7fec4f174` |
| N7 | Every database but DuckDB, H2 and SQLite | not run since the deletions |
| N8 | Pins and listings off, measured by the real build at `4c52a7fe4` (to re-measure on the final head, then set or fix each): `JavaEvalLedgerTest` `DatabaseJudge.java` 1,015 against 911; `CarrierPurityRatchetTest` `new SqlExpr.OrderedListAgg(` 4 against 3; `SqlFnSortedTest` both listings (the `Eq*` classes are not in them); the grid's own baseline (`equality_positions_pin_test`) | the worker's report B |
| N9 | **The product's SQL grew** where it may only shrink (DuckDB, `4c52a7fe4`): the lean-SQL rows `channel_a let` (characters 164,231 -> 171,377; plan JSON 2,310,483 -> 2,425,416), `core equal_Any_MANY` (characters 9,102 -> 9,755; repeated 1,514 -> 3,333), `core size_Any`, `core contains_Any`, `core indexOf`; the cast census (operator casts 228 -> 245, print cases 226 -> 283, print casts 146 -> 169); PCT's lite size ratchets (grammar judge characters 367,210 -> 371,659; relation and unclassified plan JSON) | the worker's report B |
| N10 | Real tests red at `4c52a7fe4` for causes in this list: `RootComparisonTest` (2) and `TaggedListTest` (2) on `hasSameElements` where it stands (moved in `7fec4f174`, not yet re-run); `AssertBarTest` (6 of 86: S2, H1, D13, H4) | the worker's report B |

## 5. The guards, each with its exception list

(built next: G1 only the equality classes emit a comparison; G2 the deleted paths stay deleted -- in
`OneEqualityLedgerTest` since `7fec4f174`; G3 the grid's counts as a ratchet, wrong answers and contradictions at
zero; G4 the two checkers agree but for a named list; G5 the test planner reaches the lowering one way)
