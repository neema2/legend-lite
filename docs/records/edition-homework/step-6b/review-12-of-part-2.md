# Review 12: an independent audit of step 6B part 2 (2026-11-28, `bc114f81e..5fbbdba24`, main sources)

*A separate reviewer (read-only, given the diff and the rules, never the author's conclusions; nothing built or
run by it). Its findings are leads until each is checked; what was done about each is in the last column, filled
as it is done.*

| # | Sev. | Finding (the reviewer's words, shortened) | Failing input | What was done |
|---|---|---|---|---|
| H1 | HIGH | A key slot declared as a KEYLESS class is compared by identity even where the value's own class has keys (`SideEqualities.leaves`, the arm added in part 2). `EqualityKeys` says such a value is judged by its own class's keys; the host checker does that. Reaches `contains`, `in`, `indexOf`, the deduplications, Pairs; the two checkers disagree; every door. | `Class Shape {name}`, `Class Circle extends Shape {<<equality.Key>> r}`, `Class Holder {<<equality.Key>> s: Shape[1]}`: `^Holder(s=^Circle(name='a', r=1)) == ^Holder(s=^Circle(name='b', r=1))` is true in Pure, false here; before part 2 refused by name | |
| H2 | HIGH | `UserCallInliner.givenAsAny` changes what a generic function's body sees, not only its comparisons: a written value under `->cast(@Any)` is no literal to `match` and `instanceOf` any more. | `t::kind<T>(x: T[1]) { $x->match([i: Integer[1] \| 'int', a: Any[1] \| 'any']) }`, `t::kind(1->cast(@Any))`: 'int' before and in Pure, 'any' now; `$x->instanceOf(Integer)`: true before, refused now | |
| M1 | MED | `hasSameElements` / `assertSameElements` of two SINGLE objects or Pairs is refused now (the planner stands aside, `sameInstances` returns null for one each in any order); the exception is not caught in the checker's instance branch. | `hasSameElements(^Q(id=1, n='a'), ^Q(id=1, n='b'))` | |
| M2 | MED | Under `LEGACY_SQL_NULL_UNSAFE_EQUALS` / `verbatimEquality` the new arms are gated off but the planner stands aside regardless: maps fall to the database's `=` (entry order), lists of keyed objects mix a struct list with a VARCHAR list. | `newMap([pair(1,'a'), pair(2,'b')]) == newMap([pair(2,'b'), pair(1,'a')])` at a door | |
| M3 | MED | The checkers disagree on a map NESTED in a List with Decimal keys at two scales (the host re-keys only a side that is itself a map). | `assertEquals(list([newMap([pair(1.0D,'a')])]), list([newMap([pair(1.00D,'a')])]))` | |
| M4 | MED | The checkers disagree at legend-pure's door on Lists of plain values: the database checker's new branch sends any List to the product's `==` (by value), the host fails it. Before: unjudged. | `assertEquals(list([1]), list([1.0]))` at legend-pure's door | |
| M5 | MED | A map, or a List of maps, inside a PAIR is still left to the database's own comparison (`ComparedBy.container` excludes Pairs; `leaves` fails on a map leaf). Contradicts the record. | `pair(1, newMap([pair(1,'a'), pair(2,'b')])) == pair(1, newMap([pair(2,'b'), pair(1,'a')]))`: true in Pure, false here | |
| M6 | MED | Maps whose keys or values are carried as TEXT are compared as texts (`oneMapType` admits a date's text; `ComparedBy.exactOr`'s default "a value with no typed class" makes two untyped keys comparable: an invariant-4 smell). | `newMap([pair(date(2020,1,1,10), 1)]) == newMap([pair(date(2020,1,1,10,0), 1)])`: false, true by the instant | |
| M7 | MED | The DOORS' answers moved, ungated, and the note for the user does not say so: the family rule and the table arm feed every door's type-checker (`$p.n == 'a'` with `n: Number[1]` a constant false now at legend-pure's door; two optional sides of two families refused); the typed leaves, two declared classes by their leaves, Pairs holding objects, the date-time list's carrier, `LayoutTypes`, `givenAsAny`, the sub-query hoist, the operand parentheses, the JSON and H2 refusals. | | |
| M8 | MED | `JavaEvalLedgerTest` fails and the note is silent: `DatabaseJudge` 1068 against a pin of 907, `HostJudgments` 762/649, `JudgmentFacts` 281/240, and six smaller; about 330 more lines of test checker. | | |
| M9 | MED | The door-read ratchet was pinned DOWN (6 to 3) while the reads grew: 4 `doorsRule(` sites became 13 `productsOwn(` call sites. The guard counts the helper, not the reads; the record presents it as a shrink. | | |
| L1 | LOW | `SubqueriesOutOfLambdas` hoists a sub-query from under a `CASE` branch no element takes: a side that raises can raise where Pure never evaluates it. Not in the user's note. | | |
| L2 | LOW | A child class that ADDS a key, compared under its parent's declared type, is judged by the declared class's keys. Older than part 2, spread by it; the record's "the class it actually is, then its keys" overstates. | `[^C(id=1, code='x')->cast(@P)]->contains(^C(id=1, code='y')->cast(@P))`: true here, false in Pure | |
| L3 | LOW | The table arm matches columns by NAME, the run-time comparison by POSITION: `a:Integer, b:Float` against `b:Integer, a:Float` is a compile error for columns the run never pairs. | | |
| L4 | LOW | A written negative-year date-time in such a list is refused as "one the database computes". | | |
| L5 | LOW | `JudgmentFacts.refuseObjectKeys` refuses cases the host got right (two maps keyed by the very same object). | | |
| L6 | LOW | Architecture: `ComparedBy`'s shape-string match is a type check inside the lowering (invariant 2); "two maps the same" has three rules in the lowering with different admission tests, besides the planner's and the canon. | | |
| L7 | LOW | The record's "two kinds each given as Any" holds for scalar literals only; a written list or Pair under `->cast(@Any)` is still refused at the call. | | |

**Found sound by the reviewer:** `ExactKey`; `Equality.sameElements` over Lists; the operand parentheses; H2's
refusals; the year arms and `aPartialDateAgainstAFullOne`; `kindThroughUpcasts`; `atTheCall`'s family refusal;
`ComparedBy`'s empty containers, empty needle and `indexOf`; `single`'s `LIMIT 1`; the leaf-by-leaf membership; no
`default ->` in a render method; nothing the null checker would reject.

**Not covered by it:** any database's own semantics (nothing was run); whether the date-time list's carrier changes
printed results; `SideEqualities.pair`'s form selection and the checker's table and tagged branches in depth; the
measure's code; the dialects other than DuckDB, SQLite, MariaDB and H2.
