# The one rule: design for phase 3, revision 2 (2026-11-29, NOT approved, no code written)

*Revision 1 (`ONE-RULE-DESIGN-2026-11-29.md`) went to an independent review
(`ONE-RULE-DESIGN-REVIEW-2026-11-29.md`): "build it with the changes, but not from section 4 as written". This
revision takes every one of its points. What is unchanged from revision 1 is not repeated: the table of what each
kind is compared by (its section 3) and what the first build got wrong (its section 1).*

**Amended by the user, 2026-11-29 ("Sql does not have to be identical - has to be lean and answers have to be
correct"), and by the author's two changes put to the user the same hour:** no step has to leave SQL byte-identical;
each step's gates are the answers (the grid cell by cell, the suites) and the size pins, which only go down. The
order of the build is: the facts table; THE GUARD FIRST, as a ratchet over today's sites (the census'
exception list, which every later step shrinks); a spike of one kind (numbers) through `same`, measured in lines
deleted against lines added; then `same` for single values, objects and Pairs, values typed when the query runs,
and the list functions, each as a burn-down of the guard's list.

## 1. The design in six statements

1. **The rule's FACTS are one table in `builtin`, in Pure types only.** One row per kind: what it is compared by,
   which kinds it meets, where it orders. It holds no SQL. The type-checker and the lowering read it; nothing else
   states any of it. The host checker (tests only) cannot read it by the architecture's rule, so it keeps its own
   statement and a test proves the two agree.
2. **A comparison never changes how a value is carried, and no comparison is by text.** `same(a, b)` reads each
   side as it is held and compares typed values: the database's own comparison for a plain kind; a record of typed
   leaves for an object or a Pair; the rows form the product already has for two lists. What none of these covers
   is refused by name. Text keys are out of phase 3 altogether (revision 1 had each dialect write one, which would
   have restated the rule twelve times).
3. **The table has two columns of SQL meaning, both written by the lowering:** the binary comparison (what `same`
   writes for two values) and the normal form (what a list function needs for ONE element: exact numbers in one
   type, a date-time as its instant). The dialect only renders.
4. **The list shortcuts stay, named as derivations of `same`:** two typed lists of plain values compared by the
   rows form; two mixed lists compared tag list by tag list and slot list by slot list. They are today's
   statements, and no statement grows.
5. **`same` takes where it stands as an input.** Whether it is a positive condition, whether a side may be empty,
   whether it is negated, and which door's meaning the call carries are arguments, not things other code finds out
   later by looking at the SQL `same` wrote. Outside a positive condition it answers true or false, never NULL.
6. **Every comparing function is one sentence over `same`:** `==`, `!=`, `eq`, `contains`, `in`, `indexOf`,
   `removeDuplicates`, `removeDuplicatesBy`, `distinct`, `isDistinct`, `hasSameElements`, a map's keys, and a
   test's asserts.

## 2. What is out of phase 3, by name (each on the guard's list of exceptions, with its phase)

| Left as it is | Why | When |
|---|---|---|
| A table's own operations: `distinct`, `groupBy` keys, a window's partition, rank ties, `in` and `equalAny` over a table, `tdsContains`; a mapping's joins and filters | The database's own comparison today. Phase 1 measured them: the joins are right; `in` and `equalAny` over a table check no types; two columns united by `concatenate` group an Integer with a Float | Phase 4 |
| A date-time's digits past what the database holds | Carrying them is a carrier change; the interim reading for asserts stays (register S399) | Phase 4, the user's decision |
| The key text stamped on an object when it is built (`__canon`) | It is part of the carrier: removing it changes SQL that compares nothing | Phase 4 |
| Lists a database holds as JSON text (H2's lists, a list of `Any` holding an object) | Cannot be read as a typed value where they stand; refused by name | Phase 4 (H2's arrays) |
| Two whole Variants | Refused today (register S401), and stays refused | -- |
| Ordering's SQL | Ordering's FACTS move to the table now (three statements become one); its SQL stays where it is | Later |
| Strings on MariaDB and MySQL, which ignore trailing spaces | "The same statement as today" wins in phase 3; measured and ruled with the other databases | Phase 5 |

## 3. The compatibility doors

Only the type-checker reads which door a piece of code came through, and each door's comparing function already
has its own name. Each is registered as `same` plus a typed value saying how it departs (number families, dates
by the precision written, the empty side by where it stands). No second table and no question asked by the
lowering. This is settled before step 1, because the doors' file calls the steps that step 2 deletes.

## 4. The order of the build

Each step lands green on its own, shrinks the ledger, and leaves every statement of the lean-SQL sets
byte-identical on eleven databases (checked here in two minutes, no Bazel).

| Step | What moves | What is deleted |
|---|---|---|
| 0 | The steps the doors share with lite move into the doors' own file | Nothing yet (it unblocks step 2) |
| 1 | The facts table. The type-checker, the lowering's column reader and the families read it. No SQL changes | The copies: about 20 decisions of "one family or two", five tests of "is this an exact number", the seven lists of comparing functions, three statements of where a type orders |
| 2 | `same` for two single values, as a refactor proven byte-identical, with the empty-side and negation steps inside it | `Equalities`' ladder (about 400 lines of facts) and the code that looks at a comparison's SQL to find out what it was |
| 3 | Objects and Pairs, leaf by leaf through `same` | The object comparison's other statements |
| 4 | Values typed when the query runs | The mixed lists' own element comparison and families |
| 5 | The list functions as sentences over `same` and the normal form | Their rules for each carrier |
| 6 | The guard: the family and instant helpers exist nowhere outside the table; only the equality classes write a comparison of the user's values; every exception is on a named list. The break test: change one fact, and a test fails | -- |

The ledger counts the table and the new code with the old, so the shrink is real.

## 5. Measured before step 2 (probes, not guesses)

Each database's comparison of two records, and of records inside a list (empty leaves, -0.0, NaN, case, trailing
spaces, Decimal scales, date-time precision); whether `a == b` agrees with `[a]->contains(b)` and with
`[a, b]->removeDuplicates()->size() == 1` on each database; every place that looks at a comparison's SQL shape;
the 211 places outside the equality classes that write an equality into SQL, sorted into "the user's values" and
"the plan's own bookkeeping".

## 6. For the user to rule

1. This design, as revised.
2. `eq` over two keyed objects: by identity (what it does today) or by keys (what `==` does). The rule is not
   written anywhere.
3. The three things section 2 leaves for phase 4 that the review called the user's to choose: nanosecond digits,
   the stamped key text, the table operations. Recommended: as section 2 has them.
