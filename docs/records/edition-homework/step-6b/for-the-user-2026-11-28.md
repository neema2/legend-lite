# Step 6B: what is waiting for the user's word (gathered 2026-11-28, about 04:50 UTC)

*One page, so nothing found on the way is lost. Nothing here blocks the slices in flight.*

## A. A compatibility door answers differently than before (slice 5), each toward its own upstream

| # | Where | Before | Now | Why |
|---|---|---|---|---|
| A1 | legend-pure's door: a value upcast to `Number`, `Any` or `Date` and then filtered, sorted, deduplicated, reversed or cut (`take`, `drop`, `slice`, `tail`, `init`), or one value read from such a list (`toOne`, `first`, `last`, `at`, `head`), compared with a value of another type. `[2, 1]->cast(@Number)->sort()->contains(1.0)` | the database's comparison: true | false | legend-pure compares by the type a value holds, and an Integer is no Float there. The type-checker now reads the held type through these functions (`EqualityClasses.valuesOf`), for lite's rule and for this door alike. legend-engine's door does not move. |
| A2 | legend-pure's door: two optional enumeration values that both hold nothing, `==` | no value (the database's `=`) | true | Pure: two empty sides are equal. The enumeration exception in the empty-side rule copied legend-engine's SQL. legend-engine's door inside a store query does not move. |

PCT runs at legend-pure's door: if a PCT test's answer moves for A1 or A2, it is listed with the lanes' reports.

## B. To rule (the measure marks these `?`; `measure-gaps-2026-11-28.md`)

1. **A number literal against a value typed only when the query runs** (`1->cast(@Number) == 1.0`): the rule does
   not say whether the literal adapts; the code adapts a whole number.
2. **A literal read through a `let`**: it is a variable there, which the literal rule does not adapt (a compile
   error where the same written in place is accepted).
3. **A literal the query itself upcast** (`1.0->cast(@Number)`): RULED 2026-11-28 ("Okay to literal recommend")
   and built: false against an Integer wherever it is written, through a `let` too (the upcast is no longer folded
   off the literal).
4. **Inside a function over one type variable**, two literals under an upcast to `Any` are refused at the call
   (an Integer and a String), two computed values under the same upcast are compared when the query runs.

## C. Found on the way, not equality's (each a task; none fixed without the user's word where SQL size may move)

| Task | What | Size risk |
|---|---|---|
| 26 | A `map` over an EMPTY property value answers a value (`$r.i->map(x \| 7)` is 7 where `i` holds nothing): the store resolver composes the function over the read with no guard | SQL size pins may move |
| 27 | About sixty time-series words whose refusal check sits on rows a later filter drops | none known |
| 29 | A `map` whose function may answer nothing is typed with its source's count (`[2]`), so the Java checker fails an `assertEquals` over such a list | new compile errors possible |
| - | ONE year written under the abstract `Date` against ONE held date-time fails when the query runs (the answer is false) | none |

## C2. RULED: the `map` fix goes in, its SQL size pin moved

The user, 2026-11-28 about 05:55 UTC: "I will say it's okay to bump small char SQL pins to fix bugs like map()".
**A `map` over a list that another `map` built with gaps** (`[1, 2]->map(x | if($x == 1, |1, |[]))->map(y | 7)`
answered `[7, 7]`; Pure answers `[7]`) is fixed in slice 5 again: where the query's text shows a list is built with
such gaps, the next `map` reads it without them. It adds a list filter, twice, to ONE of core's pinned statements
(+66 characters on DuckDB: `...->map(i | $i->get('sku'))->map(s | $s->to(@String)->toOne())` over a JSON payload,
where an item with no `sku` was a gap the second `map` was applied to). The pin is regenerated with the fix and
the rise is named in that commit. How the ruling is read until the user says otherwise: a rise of under about 100
characters in a statement, for a fix of a wrong answer, each rise listed to the user; anything larger is asked first.

## D. Standing

- `vol_swap_volatility` default `@BTCUSD` is refused again where gs-quant answers (register S149), since slice 2.
- Slice 7 (a door's comparison as its own function chosen by the type-checker) needs the edition package
  (`compiler.spec.edition`), which does not exist yet: the edition program's step.
- A `let` read twice is computed twice: the lean-SQL follow-up's first slice, as planned.

## E. Passing to refusing, counted (the user's question of 2026-11-28, about 04:57 UTC)

- Slice 1: none (CI green, lanes with no difference).
- Slice 2: one, deliberate: the gs-quant case `vol_swap_volatility` default `@BTCUSD` (section D).
- Slice 3: none in the local round or in the lanes back so far; comparisons that FAILED when the query ran inside
  a DuckDB list's function (two tables, two maps, pairs) are refused by name now.
- Slice 3 to slice 5, the measure: of 5,701 results asked in both runs, none went from answered to refused; 8 went
  from refused to answered. Slice 6's measure is slice 5's.
- Known, slice 5, by reading and with no test on it: two date-times with digits past the microsecond, the same to
  the letter, compared equal as texts and now raise the named refusal that reading them as instants raises.
- **Slice 5's first full local round (2026-11-28, about 06:00 UTC), one passing to refusing, on H2 only:**
  `assert(!['1'->fromJson(), '2'->fromJson()]->cast(@Any)->take(1)->contains('a'))` passed everywhere and is refused
  by name on H2 now (`AssertBarTest`, its expectation moved with a dated note). The type a list holds is now read
  through `take`, so this is the plain `...->cast(@Any)->contains('a')`: never a member, the list still evaluated
  (the ruling "Build 3") -- which H2 has no SQL for, and has always refused for the plain form. Until slice 5 the
  `take` hid the list from that reading and a constant false answered with the list unread. DuckDB and SQLite
  answer as before. **The user may rule it the other way** (keep the constant where H2 cannot evaluate the list).
- The same round, refused to answered: `[1, 2]->map(x | hasSameElements([$x, 2], [2, 1]))` answers on a database
  that compares lists (`RootComparisonTest`'s expectation moved; a Pair there is still refused by name).
- The same round, a slice 5 defect found and fixed before anything was pushed: a membership written in a
  function's body with a whole-number list, called with a Float literal (`f(1.0)`, body `$v->in([0, 1])`),
  answered false (three tests: `LiteralRuleAnswersTest`, `RunTimeComparisonTest`, `UpstreamTiesTest`).

## F. After the morning's rulings (2026-11-28, about 06:45 UTC)

- **A known gap left by the `map` fix:** a `map` over ONE optional value is guarded wherever the query's own rows
  are read, but not inside a nested filter's own scope or an association's join condition (those scopes carry no
  `isNotEmpty` to build the guard with). There the function is applied as before. Its own small change; no test
  reaches it today as far as the round shows.
- **A literal the query upcasts, inside a function over one type variable** (`t::sameT(1->cast(@Number),
  1.0->cast(@Number))`): false when the query runs, as where the two are written. It was a compile error (the upcast
  was folded off before the call was checked). The same pair under an upcast to `Any` is still refused at the call:
  point B4 above, still to rule; the author's recommendation is "compared when the query runs" for both.
- **Slice 7 (the doors)**: its half page is `slice-7-half-page.md`; a guard pins the lowering's three kinds of
  door reads for a comparison (6, 1, 22) so they can only shrink. The choice put to the user: close 6B today
  without it and build it next, or build it now and close a day later.
- **The "test checker only shrinks" ledger went up** (`JavaEvalLedgerTest`, pins moved with the reason):
  `DatabaseJudge` 827 to 907 stripped lines, `SidePlanner` 102 to 108, `JudgmentFacts` 237 to 240, `VerdictSql` 1,119
  to 1,120. The new path (an assert as the product's own comparison over sides bound once) stands BESIDE the judge's
  old member until the kinds it does not take yet move too (class instances, tables, mixed lists, values typed at run
  time: part 2); the old member is deleted then and the pins come down. Told to the user in the session the same
  morning ("the checker file is 85 lines longer").
- **Point B4 is now half-moved:** a literal upcast to `Number` or `Date` is compared when the query runs inside a
  function over one type variable; the same under `Any` is still refused at the call. One rule for both is owed.

## G. Part 2, everything that is not a mixed list (2026-11-28, afternoon; none of it run under the full build yet)

Answers that MOVED, each for the user's eye at the full round (tests that move with them are listed then):

- **From "false" to a compile error:** a value declared `Number` or the abstract `Date` (a year) against a type of
  another family (`1 == %2020`, `1->cast(@Number) == 'a'`; the user's ruling of the morning); two tables whose
  columns of one name are of two types (`v:Integer` against `v:Float` or `v:String`).
- **From a compile error to "compared when the query runs":** two kinds each given as `Any` to a function over one
  type variable (point B4, ruled "Compared when query runs"; now one rule for `Number`, `Date` and `Any`).
- **From a database's error to an answer:** a date-time or a day against a year (false); a list that holds a
  date-time built to the hour beside a written one; `removeDuplicates`, `isDistinct` and `hasSameElements` over maps
  and over Lists that hold objects (by keys or identity, a map by its entries whatever order they were written in).
- **From a database's error to a refusal by name, on H2:** a list's or a map's type, and the map functions.
- **In the test checkers:** the host compares a map's exact-number keys by value and matches Lists in any order;
  both refuse a map keyed by objects by name (the host had called two such maps different).

Decisions asked of the user:
1. **Two tables whose columns are written in another order** (`id, s` against `s, id`, the same rows): equal, or
   not? Today "not" everywhere. The design line of part 2 says a row is compared by its columns matched by name.
2. **The one full Bazel round and an independent audit**, on the user's word, then the push.
3. **SQLite, date-times written at two precisions** are "not equal" there (older than part 2): now, or with
   SQLite's own lane beside it.
