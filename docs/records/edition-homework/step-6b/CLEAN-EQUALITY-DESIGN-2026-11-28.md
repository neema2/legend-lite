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
