# One equality, built clean: the design (2026-11-28, DRAFT for the user's review)

*The user, 2026-11-28: "do you want to build/port the comparison rules from scratch in a clean set of classes so we
only left with single clean implementation then we can actually delete old file when it's at zero?" And, the same
hour: "Yes own pin for new classes, start with design is fine"; "For variant maybe make the java do the 'right' thing
that we actually want as reference impl so we can benchmark each database against the right thing"; "put as follow up
to then do all the door versions of the same"; "just do quick iteration on duckdb only then we can add more backends
as we get more confidence".*

## What is being replaced, and what is not

Today the rule "are these two values equal" is written in the 16 files the ledger counts (13,644 lines). Two of them
say it once and stay: the type-checker's compile errors (`compiler/spec/EqualityClasses`, `LiteCrossTypeRule`) and
each database's spelling of the one instruction (`sql/dialect/SameValuesForm`). The rest say it again, per shape and
per place: single values where they stand (`lowering/Equalities`), two whole sides (`SideEqualities`, seven forms),
objects (`InstanceEquality`), values typed at run time (`MixedEncoding`, `TaggedLists`), columns (`HeldKinds`), the
planner's own plan of two sides (`planner/RootComparison`, `SidePlanner`) and the test checker's own judging
(`testplan/DatabaseJudge`, `JudgmentFacts`, `AssertVerdicts`, `VerdictSql`, `compiler/spec/VerdictQueries`). Those
are what goes to zero. Files that also hold work that is no comparison (a failed assert's record, an assert's
planning) keep that work and lose every comparison of their own.

## The idea, in three sentences

1. **Every value has ONE comparable form**, decided by its kind and nothing else: where it stands, which function
   asked and which judge is asking never change it.
2. **Two values are equal when their comparable forms are the same**, and that "the same" is one instruction the
   dialect spells.
3. **Every comparing function is a short sentence over that instruction.**

## The comparable form of each kind

| Kind | Compared by |
|---|---|
| Integer, Decimal | its number (one family: `1 == 1D`, a Decimal at any scale) |
| Float | its number, in its own family (never equal to an exact number) |
| String, Boolean | itself |
| Enumeration value | its enumeration and its name |
| Day | the day |
| Date-time | the instant (any written precision of one instant is one value) |
| Year, year-month | its own kind: never a day, never an instant |
| A value typed only when the query runs (`Any`, `Number`, the abstract `Date`, a type variable) | its kind's tag, then that kind's form |
| No value | "nothing": equal to nothing, to no value |
| Object of a keyed class | its run-time class, then its keys' forms |
| Object of a keyless class | its identity |
| Pair | its two forms |
| List | its elements' forms, in order |
| Map | its entries' forms, in any order |
| Table | its columns by name, its rows as a list |
| Variant | its JSON value (below) |

A container's form is built from its elements' forms by the same function, so nesting needs no rule of its own.

## The functions, each over "the same"

`==` is "the same"; `!=` its negation; `eq` "the same" of two single values; `in` and `contains` "some element is the
same"; `indexOf` "the first position whose element is the same"; `removeDuplicates` and `isDistinct` by "the same";
`hasSameElements` "the same as lists in any order, duplicates counted". Ordering (`<`, `sort`, `max`, `min`) reads
the same form: the order of a kind is the order of its form, and a tie between two forms that are the same keeps the
written order.

## Where a comparison stands: two carriers, one rule

A comparison stands either inside an expression (a filter, an `if`, a column) or between two whole sides computed
apart (a query's last statement, an assert). Those are two ways of CARRYING the forms -- as an expression's value,
or as a statement's rows bound once -- and nothing more: one small class each, both calling the one function that
gives a kind its form. This is what makes today's two codes one. A test's assert is the product's comparison (as it
has been since slice 6), so the database judge has no path of its own; the host judge stays an independent Java
statement of the same table above, because its independence is what catches bugs (tenet 5).

## The classes (package `com.legend.lowering.equality`)

| Class | Its one job |
|---|---|
| `Form` | a kind's comparable form, as typed SQL data (the table above) |
| `Same` | "the same" of two forms; the functions' sentences over it |
| `InExpression`, `OverRows` | the two carriers |
| `Objects`, `Tagged`, `Tables`, `Variants` | the forms that need more than a line: keyed and keyless objects, values typed at run time, tables, variants |
| `CannotHold` | every "this database cannot hold that inside an expression" refusal, by name, in one place |

No class is told which door asked, and none emits a comparison except through `Same`: a guard holds both.

## Variants

The reference is Java: the host judge compares two variants by their JSON VALUE -- objects by their keys whatever
the order, arrays in order, numbers by their number, `null` a value of its own and not the same as a key that is
absent. The product's first version asks the database's own JSON equality. A benchmark runs one grid of variant
pairs on every database and reports, per database, each pair where its answer differs from the reference; those
differences are the register's rows and the known-quirks table. A variant assert is judged by the host judge, the
reference, until a database's answer matches it.

## How it is built

- **The user's order:** single values; single-type lists; pairs; maps; classes; tables; containers of classes;
  nested containers; mixed lists; variants. For each: every function above, every place, both judges; and the edge
  cases -- an optional or empty side, an untyped literal, a database column, a side typed only at run time, a
  subclass instance under its parent's type.
- **Each step opens with the grid, before any code** (the user, 2026-11-28: "is there a step for each bucket that
  is something like 'does the grid have examples/tests for large swath of examples that we can test with'"). The
  step's bucket is written as a table -- its kinds, by how each side arrives (written, computed, an untyped
  literal, a database column, typed `Number`, `Date` or `Any`, optional or empty, a subclass under its parent's
  type), by each comparing function, by each place -- and the grid's rows are counted cell by cell. A cell with no
  row gets one; the two sides arriving DIFFERENT ways is a cell too. Today's answers for the new rows are recorded
  as the baseline, wrong ones included, in a commit of their own. Only then is the step's code written, and the
  step's report says how many of its bucket's rows are right everywhere, before and after.
- **Each step is then three things together:** the shape built in the new classes, every caller of that shape
  switched, the old code for that shape deleted. A step is not done until its deletion is in and the grid is no
  worse.
- **The loop:** DuckDB alone while a step is being written (the grid's runner takes the database's name); H2 and
  SQLite before the step's commit; the full round, the lanes and an independent audit before it lands.
- **The doors:** unchanged while this is built; their tests are the gate. A follow-up re-says each door's function
  over the same classes (its own forms for numbers and for a built date).

## How it is measured

- **The old 16 files only shrink**, as now, and end at zero comparisons of their own.
- **The new package has its own pin**, raised only at a step's start by the allowance that step names. The
  estimate for the whole: about 3,000 lines (forms and "the same" 900, the two carriers 500, objects 300, run-time
  types and mixed lists 500, tables 200, variants 200, refusals 200, slack 200). It is corrected after step 1, the
  first real number.
- **The grid** is the judge of answers; PCT, the corpus and the SQL size pins the judge of everything it cannot see.

## To rule

1. The package and the class list above.
2. The variant reference's four rules (key order ignored, arrays in order, numbers by number, `null` is not
   "absent").
3. The pin's first allowance: 900 lines for step 1 (forms for single values, "the same", the functions, the
   expression carrier), against the deletion of the single-value chain in `lowering/Equalities`.

## Revision 2: what the first independent review changed (2026-11-28)

The review (`review-1` of this design, an independent reader against the code; its file and line evidence is kept
with the session's records) said: the direction is sound, do not code from the page above yet. What it changed:

1. **A form is decided by two things, not one: the value's kind AND how the database holds it.** A date-time is
   held as a timestamp or as its written text; a Decimal sometimes as text; a mapped enumeration by its source
   value; a list as a native list, as JSON, or as rows riding beside the value. So `Form` is a small closed set of
   DESCRIPTORS computed when the query is planned from (the Pure type, the SQL type that holds it): exact number,
   approximate number, text, Boolean, enumeration (with its source), day, instant (as held), partial date, a value
   typed at run time, keyed object, identity, sequence, bag, table, JSON. `Same` is ONE exhaustive switch over a
   pair of descriptors, writing the typed SQL data that exists today; step 1 needs no new kind of it.
2. **The carriers take the facts about a SIDE that today's code reads**, named once: whether it is written or
   computed (an untyped literal, a written `[]`), whether it may hold no value, whether it must still be evaluated
   though the answer is known, whether it stands as a positive condition, whether its order is defined, and what
   the database can hold. These change the SQL that is written, or refuse; they never change the answer.
3. **There are more than two carriers.** Beside "inside an expression" and "two whole sides": a value with its
   rows riding (the dialect picks), a relation's rows (distinct, group, join, partition keys), a membership the
   store resolver writes out, a failed assert's record of both sides, and the host judge. Each is listed with the
   step that moves it.
4. **`eq` is identity for objects**, keyed classes included. The first draft said otherwise and was wrong.
5. **Ordering has its own key**, which is not the equality form: the group, the value, the type's place (an exact
   number before a Float), the written position. `3` and `3.0` are two forms that tie by value. `max` and `min`
   keep the tie their own rule names. The new package owns this; today it lives in files the ledger never counted.
6. **Kinds the table forgot**, each to be placed before its step: time of day, bytes, a text of a declared length,
   a packageable element (by its path), a metamodel instance, a function value, a row's cell; a Float's NaN and
   negative zero; a text's collation on MySQL and MariaDB; a list mixing days and date-times (refused today);
   partial dates (equal only at one precision). An object read from a store has no identity rule yet.
7. **Lean SQL is kept and is a gate:** two values of one known kind are the bare `=`; only a value typed at run
   time, or a date carried as text, pays more. Each step is held to the SQL size pins.
8. **The packaging:** a subpackage built in the lowering's own Bazel target (a separate target would form a
   cycle), with the architecture guard extended to it and a short pinned list of the lowering's internals it may
   call. The planner's and the test planner's parts stay where they are and call it.
9. **The guard, said so it can be checked:** only `Same` builds the equality, the null-safe equality, the
   "same values" forms and a membership over two Pure values. An `=` that is plumbing (a position, a row number,
   a CASE arm) is not a comparison of two values and is not held.
10. **The loop:** DuckDB alone for single values; H2 joins the inner loop from the first step that touches a list,
    because DuckDB compares lists itself and never runs the rows-riding path.
11. **The size, corrected:** the review's estimate is 1,200 to 1,600 lines for step 1 and 4,000 to 5,500 for the
    whole (the replaced files hold about 8,800 lines that are not comments; ordering, the records and the host
    side were not in the first estimate). Comparison code that lives today in files the ledger does not count
    (membership, de-duplication, extremes and sort in `Scalars`; the canonical text) is replaced too: the new
    package's count therefore includes code that was never counted, and each step's report lists what it deleted
    there.
12. **Not true yet, and said so:** the database judge still has a path of its own (two reads); it goes in its step.

### To rule (replaces the list above)

- **A. The doors and step 1.** The doors' file calls nine steps of lite's old equality and eleven of its
  membership by name. Step 1 cannot delete those while the doors stay unchanged. Proposed: the steps the doors
  still need move, as they stand, into a file of the doors' own, counted under the doors' pin (which rises by what
  moves, on the user's word), and are deleted by the follow-up that re-says the doors over the new classes. Lite's
  old files then go to zero without waiting for the doors.
- **B. Variants.** Register row S401 (ruled 2026-11-23) REFUSES `==` of two whole variants, in both judges. The
  plan here amends it, in two parts: first the reference in Java and the benchmark of every database against it,
  with the product still refusing; then, read from the benchmark, the product's rule per database -- the
  database's own equality where it matches the reference, a canonical form where that is cheap, the refusal by
  name where neither. To rule with it: whether a number inside a variant is compared by its number (`1` the same
  as `1.0`, as JSON has one number type) or by lite's two families.
- **C. The first allowance:** 1,500 lines for step 1.
- **D. The finish number.** "Under 12,556" was set for the old files. With a new package of 4,000 to 5,500 lines
  and the old files at zero comparisons, the finish is restated after step 1 gives a real number.

### Ruled (the user, 2026-11-28, on A to D above: "Good on A, C, D - for B variant I guess we don't have much choice for numbers so we can start there")

- **A:** the steps of lite's old code that the doors still call move, as they stand, into a file of the doors' own,
  counted under the doors' pin, which rises by what moves; the doors' follow-up deletes them.
- **B:** variants in the two parts above; a number inside a variant is compared by its number.
- **C:** 1,500 lines for the new package in step 1.
- **D:** the finish number is restated after step 1.

## Status, 2026-11-29 (scratch branch `claude/one-equality-grid`, nothing landed)

Measured with today's grid (3,193 comparisons, every place), the landed code (ec4e388b3) against this branch:

| Database | Landed: right everywhere / a wrong answer somewhere | This branch |
|---|---|---|
| DuckDB | 1,286 / 361 | 2,904 / 10 (before the last three commits) |
| H2 | 1,178 / 266 | 1,640 / 5 |
| SQLite | 1,301 / 379 | 2,300 / 36 |

DuckDB by bucket, rows right in every place (value places; function places): single values 968/973; 821/957 --
single-type lists 163/166; 79/81 -- pairs 93/93; 91/91 -- maps 56/57; 53/54 -- classes 25/25; 18/24 -- tables 0/52
(right everywhere except inside a list's function, where DuckDB runs no sub-query) -- containers of classes 156/158;
84/132 (the 48 are a deduplicated list of such containers RETURNED, a result limit, not a comparison) -- nested
containers 120/122; 22/24 -- mixed lists 44/68 -- empties 48/56.

What was built (all in `lowering/EqFunctions.java`, 445 lines, the clean class):
- THE COMPARABLE FORM (`form`, `forms`): an object by the class it IS and its keys (a keyless one by its identity); a
  Pair by its two forms; a List by its elements' forms; a map by its entries' forms in one order; any other value
  itself. A layout is read from the SQL expression, never from a declared class.
- `==` of two containers that hold a map or an object, single or lists, where they stand (`sameByForm`,
  `sameObjectLists`); `hasSameElements` (`sameElementsByForm`); in, contains, indexOf, removeDuplicates, distinct,
  isDistinct (`overForms`).
- A comparison inside a list's function is compared where it stands (`planner.RootComparison`).
- A test's assert over a value no typed rows carry (a container holding a map or an object, a container in a
  container) judges the product's own comparison, on both judges. NOTE for the user: this makes the host judge not
  independent for those shapes (tenet 5); before, they were refused or wrong.
- A Decimal key by its number in both object canons.
Deleted: `InstanceEquality`'s contains, removeDuplicates, isDistinct, indexOf, collectionsEqual (509 -> 307 lines).
The counted comparison files are about 13,580 lines (landed: 13,645).

Left, in order:
1. H2 (and every database with no list functions): `LIST_TRANSFORM`, `LIST_POSITION`, `LIST_FILTER` with an index,
   `LIST_SORT`, `LIST_ZIP`, `MAP_KEYS` are refused by the dialect, so about 1,250 cells that answered (often wrongly)
   now refuse by name. The dialects' work, the scale-out step.
2. Values typed when the query runs inside the list functions (an author's `->cast(@Any)`, a mixed pair): 136 rows,
   30 with a wrong answer. Carrying the upcast's kind everywhere (a one-candidate tagged value at the cast) was tried
   and reverted: it fixed 22 wrong rows and broke more consumers than it fixed ("a tagged value reached the renderer").
3. Objects inside a mixed list or a list typed Any: 24 rows, 10 wrong (compared as records, or refused when run).
4. Two tables compared inside a list's function on DuckDB: hoist the statement out of the function where it reads
   nothing of the element.
5. Variants (ruling B): the Java reference and the per-database benchmark first.
6. The ledger: a pin of its own for `EqFunctions`; the doors' shared steps to the doors' file (ruling A).

Tools (scratchpad of the session that built this): `whole.sh <label>` (the whole grid on DuckDB, about 3 minutes),
`tally.py` / `tally2.py` (by bucket, value and function places), `cmpbase.py` (cell by cell against another run),
a baseline tree at ec4e388b3 with today's grid.

### Later the same day (commit after c2011c584)

- Objects an author upcast to Any (`[^Q(...)]->cast(@Any)`) are compared as the objects they are
  (`EqFunctions.objectsUnderAny`), where they stand and under both judges.
- A written list's elements that are an author's upcast of one value (`[1->cast(@Any), 'a']`) carry the kind they are
  (`EqFunctions.byItsKind` at the list literal, `MixedEncoding.taggedList` reads the value under the upcast). Wrong
  answers in the function places fell from 30 rows to 11; about 100 cells that answered before now refuse by name
  ("a tagged value reached the renderer" in `contains` over a computed list whose other side has no tagged kind: an
  enumeration, a year under Date). That is item 2 of the list above, half done.
- DuckDB now: value places 1,691 of 1,770 rows right in every place, 6 with a wrong answer (5: an object inside a
  mixed list `[^Q(...), 'zz', 7]`, item 3; 1: two empty optionals of two kinds via Any under the database's assert);
  function places 1,097 of 1,364, 11 with a wrong answer.

## Hardening, 2026-11-29 (the user: "Harden, then continue")

Rulings of the day:
- **Two tables whose same-named columns are of two types answer false** (the user: "false because the container types
  match"). A compile error for it was built and undone; the three grid rows expect `F`.
- **The host judge stays independent** (the user: "I agree on independence for sure"). The wide fallback (a host
  assert judging the product's own comparison for any container holding an object or a map) is gone. The host reads
  those values itself -- a root's layout is read from its expression -- and compares an object, wherever it is held,
  by the class it is and its keys (`testexec.Equality.firstDiff`). What is left is a NAMED list of two reader gaps
  (`testplan.HostJudge.readerGap`): a map whose keys are not Strings (the row carries their texts), and a List
  inside a Pair; plus `assertContains` among containers holding an object. On those shapes alone a host assert
  judges the product's comparison. The list is to burn down, never to grow.

What the real suites said (a measure-only session, commit abc366bc8): the real build clean; PCT on DuckDB (both
channels) and the relational corpus on DuckDB and H2 green; four groups of core tests red, all passing on the landed
commit: (1) the tables rule above -- undone; (2) an upcast query answer's shape -- the kind is carried at a root only
on a test's side now (`Lowerer.withKindAtTheRoot`, set by `SidePlanner`); (3) two tests that pinned a refusal that is
now a right answer (`RootComparisonTest.hasSameElementsRefusesTwoTypesAndAnyPlaceButTheAnswer`: a Pair read from the
element under `hasSameElements`; `aMapNoStatementComparesIsRefusedByName`: two maps read from the element) -- their
expectations are changed on this branch to "the right answer, or refused by name", FOR THE USER TO APPROVE; (4) H2:
an enumeration's value upcast to Any equal to the String of its name (fixed: `EqFunctions.anEnumAgainstAnotherType`),
and an internal error where an upcast value is compared with a Variant under the database's assert (open).

The ledger at bdea2dd2c: the counted comparison files 13,585 lines (landed 13,645); `EqFunctions` 498 lines, no pin
yet. The grid: DuckDB 2,929 of 3,193 comparisons right in every place (landed code: 1,286), H2 1,641 (1,178), SQLite
2,351 (1,301); rows with a wrong answer somewhere: DuckDB 5 (361), H2 8 (266), SQLite 32 (379).

### The first independent audit (2026-11-29; `clean-equality/audit-1-2026-11-29.md`), and what was done

- **H1, fixed:** the form functions lowered their argument before checking which function was called, so any
  one-argument call over a list of objects could meet an equality error. The function is checked first.
- **H2, fixed:** an object's keys' text carried its DECLARED class, so `[^Dog(id=1)]->cast(@Animal) == [^Dog(id=1)]`
  answered false. The text names no class; the class an object IS stands before it. Two grid rows.
- **H3, fixed in part:** the forms had taken plain maps and `hasSameElements` over plain objects and Pairs away from
  the planner's statement, which runs on every database. The planner is first again wherever it has a statement; the
  form answers where it has none (a map's values of two SQL types, a list of maps, an object keyed by a list), where
  it carries an object as a record (a container holding an object), and inside a LIST's function. What is left of H3
  is the scale-out step: on a database with no list functions the form refuses by name.
- **M1:** every shape on which a host assert judges the product's comparison is named in one place
  (`HostJudge.readerGap`'s javadoc). **M2:** the host's object rule does not use a keys' text that carries the "no
  comparable text" mark. **M3:** only a list function's lambda is "compared where it stands"; a relation's filter is
  planned as before. **M4:** the Decimal key's cast to one scale only where the column's own type fits it with nothing
  lost. **M6:** a mixed list's `indexOf` of a value typed only at run time keeps the membership's own rule.
  **M5** (two lists typed the abstract Date, one of years and one of days) was run on DuckDB, H2 and SQLite: right.
- Also found by the suites and fixed: an enumeration's value under an upcast carries its kind (the database's assert
  passed `assertEquals(E.A->cast(@Any), 'A')`); a Variant against an upcast value under the database's assert.
- Dead code removed: `EqFunctions.among`, `holdsAnObject`.

The grid at this point: DuckDB 2,958 of 3,199 comparisons right in every place, 5 with a wrong answer somewhere;
H2 1,661 right (the landed code: 1,178).

### For the user at landing: every answer that moved, every pin that moves (kept current)

Tests whose expectation changed on this branch:
1. `RootComparisonTest.hasSameElementsRefusesTwoTypesAndAnyPlaceButTheAnswer`: `[1, 2]->map(x |
   hasSameElements([pair($x, 1)], [pair(1, 1)]))` was refused by name; it answers `[true, false]`.
2. `RootComparisonTest.aMapNoStatementComparesIsRefusedByName`: two maps compared inside a list's function were
   refused by name; the test accepts the right answer (`[true, false]`) or a refusal by name, never another answer.
3. PCT on H2, two expected errors that now pass and left the list: `contains::testContainsNonPrimitive`,
   `in::testInNonPrimitive` (membership among objects needs no list function where the list is written).

Pins and guards that move (exact numbers from the measure session's last run; each needs its dated note):
- `OneEqualityLedgerTest`: the old code 13,644 -> 13,585 (down); a new ceiling of 1,500 for `EqFunctions` (the
  user's "Yes own pin for new classes" and ruling C).
- `CarrierPurityRatchetTest`: array literals written before the dialect, 42 -> 47 or 48 (five in `EqFunctions`: a
  written list's forms, a one-value list).
- `JavaEvalLedgerTest`: the judges' files grew (the fallbacks and the host's object rule): `DatabaseJudge`,
  `AssertVerdicts`, `HostJudge`, `testexec/Equality`. Shrink-only pins: the user's word is needed.
- `IdentityGuardrailTest` (names compared as text), `ValueTextCensusTest`, `CodeShapeGuardrailTest`: addressed in
  code after the run that reported them; to be re-read on the final commit.
- `SqlFnSortedTest`: `EqFunctions` is a new writer of AND, CONCAT, EQUAL, LIST_TRANSFORM, OR, COALESCE.
- The SQL size and cast-count pins SHRANK (`lean_sql_baseline_test`, `query_capture_test`, `cast_case_census_test`):
  re-pinned down.
- `equality_positions_pin_test`: the grid's baseline regenerated (this branch's whole point).
- `native-claims.tsv`: regenerated.

Open, known:
- A failing assert over a shape the database judge answers by the product's comparison (a container holding an
  object, a map) carries the condition's record ("Assert failed"), where the host's own judgment carries "expected
  ..., actual ...": under BOTH judges that is a disagreement of sentences on a FAILING assert (the verdicts agree).
- An enumeration against a year, both under an author's upcast, in the database's `assertEquals`: the product's
  compile error where the assert should fail (4 grid cells).
- H2 and the other databases with no list functions refuse the forms by name (the scale-out step).

### The two judges agree on the record too (2026-11-29, after the suites' last failing test)

`AssertBarTest.everyFailureIsItsRecordsSentence` failed under BOTH judges on `assertEquals(execute(...).values,
[1, 3])`: the host said "expected: [1, 2], actual: [1, 3]", the database "Assert failed". Cause: wherever the
database judge had been made to answer by the product's comparison instead of declining by name, a FAILING assert
carried the condition's bare record, never the equality's. Rule taken: **the database judge answers by the product's
own comparison exactly on the shapes where the host does** (`HostJudge.readerGap`, `sameElementsGap`,
`containsGap`), so the two agree on the verdict and on its record; everywhere else it is as it was on the landed
code: typed, or declined by name. The product's own answers are unchanged.

Cost, measured: 816 database-assert cells on DuckDB are "declined by name" again (as on the landed code), so the
grid's "right in every place" reads 2,501 of 3,199 on DuckDB where it read 2,967 with those cells answered.

DECISION FOR THE USER: to have the database judge ANSWER those asserts (containers holding an object or a map,
nested containers), one of: (a) its failure record built from the two sides' values, as the typed paths build
theirs (the sides are bound once already; real work in the judge), or (b) a ruling that under both judges such an
assert is compared by its verdict alone. Until then they decline by name.

## The buckets, moved one by one (2026-11-29; the user: "GET THESE UNIFIED", "move bucket by bucket")

The decision above is closed by the user's word: **an assert is always the product's own comparison**. Option (a)
was built: the database test checker binds each side once, the product's `==` (or `hasSameElements`, `contains`)
over the two bound sides is the verdict, and the failure's record is built from the two sides' values the row
returns -- so both checkers word one failure one way. DuckDB only, by the user's order ("Let's first get everything
working on duckdb in fast dev loop").

| Bucket | The checker's asserts | Old code deleted |
|---|---|---|
| 1 single values | product's `==` (enumerations, exact numbers at any scale, dates with one typed `Date`; two types: the same only where both hold nothing) | -- |
| 2 lists of plain values | product's `==` in order, `hasSameElements` in any order | the written-year-against-a-list case |
| 3, 4 Pairs, maps, containers (holding anything) | product's `==` / `hasSameElements` by the comparable forms | `SideEqualities` form COLLECTIONS (`collections`, `entryRows`) |
| 5 objects (one, a list) | product's `==` by the class each is and its keys | `SideEqualities` form INSTANCES (`instances`, `leafRows`, `tracked`) |
| assertContains (plain values, objects, containers) | product's `contains` | `containsInstances`, `typedContainsInstances` |
| mixed lists, values typed when the query runs | in progress: each side bound as the list over its rows the product compares (`EqFunctions.listOverRows`) | to delete: form TAGGED (`tagged`, `kindedRows`, `kindsOf`) |

Gaps in the PRODUCT's own rule the moves exposed, fixed in the rule (never parked on the old path; the user: "fix
the gaps that's why we are doing this"):
- two optional objects of a keyed class (`$a.optional == $b.optional`, a `first()`) were compared as the records
  they are carried as, their other fields read too: now by class and keys, two that hold nothing the same;
- two empty lists of plain Pairs answered no value: two containers of one shape are compared by their forms;
- `contains` / `in` over dates with one typed the abstract `Date` read them as held: now by their forms, as `==`;
- `hasSameElements` of two mixed lists had no answer inside an expression: the two sorted in lite's own order are
  compared by the one rule for two such lists.

The record a failing assert carries: a keyed object inside a container is listed by its class and keys (the key
facts ride the report, `RootLoop.Report.keys`, and `AssertRecords` applies the host's one rule,
`HostJudgments.asEqualSees`); a bare object's side is written restricted by the database (`restrictedRows`); a
side whose one value is itself a list is recorded as the list of it; `assertContains` lists objects whole, as the
host does.

Measured, DuckDB, the whole grid (3,199 comparisons in about 20 places each):

| | landed `ec4e388b3` | `2395fb17e` (buckets 1, 2) | `49ab2b1d8` (3, 4) | `e230cd97a` (5, contains, deletion) |
|---|---|---|---|---|
| right in every place | 1,286 | 2,507 | 2,807 | 2,981 |
| a wrong answer somewhere | 361 | 5 | 5 | 5 |
| assert cells where the two checkers agree | -- | -- | 5,764 | 5,959 |
| failing asserts worded differently | -- | -- | 6 | 6 (5 tables with a Decimal cell, 1 `assertContains`: older) |

The ledger (`OneEqualityLedgerTest`): comparison code 13,522 lines (13,644 landed); whole-side forms 5 (7 landed);
the checker's own comparisons (`tp.row`) 2, zero when the mixed lists have moved.

Known, open:
- **Other databases.** Lists, maps, Pairs and objects have no whole-side statement any more: on a database with no
  list functions (H2, SQLite, ...) these comparisons are refused by name until the forms are scaled out (forms
  over a side's bound rows, as plain lists already are). Nothing but DuckDB has been run since the deletion.
- 5 wrong answers: an object in a mixed list, inside a list function's lambda (the design piece: a mixed list's
  channel for an object, compared by its form).
- Tables inside a list function's lambda are refused by name on DuckDB (52 rows, 5 places each): a comparison that
  needs a statement of its own cannot stand in a lambda there.
- Every pin other than the ledger's (the carrier ratchets, the judge files' Java-evaluation pins, the SQL size
  pins) is to be re-measured on the final head by the real build; none has been set from the no-Bazel loop.

### Later the same day: the mixed lists, and the single object

- **Mixed lists (values typed when the query runs), in order and in any order:** a test's assert over them is the
  product's own comparison. Each such side is bound once as the list over its rows that the product compares
  (`EqFunctions.listOverRows`: its tags, its comparable and each kind's channel one ordered aggregate of the bound
  rows, in one row, so a list function's lambda reads a column); its record lists each value with its kind. A
  query's `==` of two such lists has no statement of its own any more (`RootComparison`): the lowering compares
  them where they stand. Measured, DuckDB, the whole grid: every answer the same, 169 more cells answered.
- **A product gap fixed:** `hasSameElements` of two mixed lists (or of one beside a list of one kind) had no answer
  inside an expression: every element is counted in both (`EqFunctions.sameMixedInAnyOrder`), each two elements by
  the one rule for two such.
- **The single object:** `==` of two objects of a keyed class was compared by typed leaves, a second statement of
  the rule the form states (class and keys). Deleted (`SideEqualities.sameInstance` and its helpers, 122 lines);
  every one of the grid's 58,224 DuckDB cells is unchanged.

Still on the checker's old path (`tp.row`): an Any side carried as JSON (an object or a Pair in a mixed list: the
design piece), values typed `Number` compared in any order, a mixed list of dates typed `Date` in any order, a
Variant against another type. Found, not fixed: the HOST checker passes `assertSameElements` of an enumeration's
value and the String of its name (two types; the database checker fails it, rightly, and `assertEquals` fails on
both).

Measured after these: 2,983 right in every place; the two checkers agree on 6,028 assert cells; the database
checker declines 83 (140 before the mixed lists moved).
