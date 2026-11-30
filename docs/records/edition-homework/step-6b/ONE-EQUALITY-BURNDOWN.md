# One equality: the burn-down list

The user, 2026-11-29: "Do we have new list of everything need to fix including all the h2 refusals bc we don't use h2
array? Need to burn this all down to zero."

This file is that list. Every entry is something that is not yet "one comparison, one rule, one answer in every
place", measured, with its count. An entry leaves when its count is zero; nothing is parked anywhere else. The
guards (section 5) read their exception lists from the same facts, so the list cannot drift from the code.

Measured at `7fec4f174` (scratch branch `claude/one-equality-grid`) with the equality grid: 3,199 comparisons, each
asked in about 20 places (a query's statement, `if`, `!`, a list function's lambda, a filter, the list functions, a
test's asserts under each checker). Tools: `tools/equality-measure`; `burn.py` groups a run by cause.

## THE PLAN (2026-11-29, the user: "Go")

The user, the same day: "Can you please stop running things randomly. Please let's get one credible plan together and
make sure it's good and comprehensive enough for what we want to achieve and then we go run fast."

**The goal.** One equality, proven: one rule, one road, nothing else compares, one answer everywhere, a guard for
each (section 0's five statements). CI green on every lane throughout.

**Two rules that would have prevented the breakage of 2026-11-29.**
1. A comparison never changes how a value is carried. It reads the value as it is held and derives what it needs.
   (The channel for objects in mixed lists changed the carrier: 17 corpus tests broke and statements that compare
   nothing grew.)
2. SQL that compares nothing stays byte-identical to the landed code's. The worker checks it each round.

**The phases, each with one gate.**

| # | Goal | Done when |
|---|---|---|
| 0 | A green base, no new behaviour: the two features that broke the real suites back to their landed behaviour (the object channel in mixed lists; two objects compared by a printed key), the checker regressions, the pins | The worker's round green; SQL size at or under landed; CI green on #141; every database lane run once |
| 1 | Widen the grid on DuckDB and H2 (test code only): the functions, table operations, ordering, edge values, places and kinds it never asked (section 0, part B) | Each measured and ratcheted |
| 2 | Delete the product-versus-test duplication: the dead members; the three assert families with SQL of their own (every element equals, is a subset, a list against a table's cells); the checker's own decision tree; tables' cells on the single-value rule | One guarded road from the test planner to the comparison |
| 3 | Design the one rule (written while phases 0 and 1 run), reviewed independently, approved by the user; then build it and delete the old | Only the equality classes write a comparison of the user's values |
| 4 | Answers to zero on DuckDB and H2: H2's arrays; objects in mixed lists built so the carrier does not change; the older bugs found on the way | Grid ratchets at zero wrong and zero contradictions; refusals only by name |
| 5 | The nine other databases, and the two compatibility doors | A ratchet for each, burned down |
| 6 | Proof and landing: the laws, the break test, the audit at the highest setting, the records, the user's decisions in one sitting | CI and every lane green on the final commit |

**How a phase runs.** One backlog, worked from the top. An item: reproduce, fix inside the one place, its own
check, next; a discovery is written here, not chased. A group of items: the DuckDB grid cell by cell here, then one
worker round on a pushed scratch commit; nothing is done before that round says so. One push to #141 and one report
(ledger first) for each phase. Each item its own commit. **Stop-loss:** a phase whose gate is not green after three
rounds goes back to the user with options.

**The user's rulings on the plan (2026-11-29).** "Def fix forward". The two core tests that assert mixed lists on H2
become named gaps until phase 4 ("yes"). The six pins raised before the user's word stand as temporary ceilings at
their measured values, each brought back with its final number at the end of phase 3 ("Pins are okay"). SQLite is
out of the equality work ("we can skip sqllite for this whole thing"): no ratchet, no burn-down; its PCT lane still
runs with the others. Postgres PCT runs with the other server lanes at each phase's end, and in CI on every push
("it can be done with the other servers").

**The user's ruling of 2026-11-29, the afternoon: "Defer h2 arrays, focus on big ticket items first to close out
this program".** H2's arrays leave the program: lite's H2 dialect holds no list, a list comparison on H2 is REFUSED
BY NAME, and that is within "one answer everywhere, or refused by name". Phase 4's H2 target becomes: no wrong
answer, no contradiction, and every non-answer a refusal by name. The scope of H2's arrays is written for the
follow-up (`h2-arrays-scope-2026-11-29.md`: no LATERAL on H2, an index walk, six steps). The two assert families
the test checker answers with SQL of its own (every element equals, is a subset) do not wait for it: they compare
one element with another, two single values, which the product's rule answers on H2 -- the checker keeps its rows
and calls the product's comparison for each pair (to be built and measured; said to the user as a reading of the
code, not yet a result). The order to close out: phase 0 and 1 onto #141; phase 3 (the one rule, the old statements
deleted) once the user has ruled its design; the guard; phase 2's remainder; wrong answers and contradictions to
zero; the other databases' wrong answers; landing.

**The user's ruling on the SQL, 2026-11-29: "Sql does not have to be identical - has to be lean and answers have to
be correct".** Rule 2 of this plan (SQL that compares nothing stays byte-identical) and the design's byte-identical
gate are withdrawn. What judges a change is what `AGENTS.md` always said: the answers (the grid, cell by cell, and
the suites) and the product's SQL size pins, which only go down. A statement may change its text; no pinned size
may grow.

**PHASE 3, FIRST BATCH (2026-11-29, branch `claude/one-equality-p2`): the guard first, the facts once, and the
comparisons written outside the equality classes moved in.** Each step was judged by the grid (all 80,124 outcomes
on DuckDB and on H2 the same after every one) and by both guard groups; no full round per step (the user: "We need
to go faster dev loop").

| Step | What |
|---|---|
| The guard, as a ratchet | `OneEqualityGuardTest`: every file outside the equality classes that writes a comparing instruction is pinned (220 mentions in 43 files, 28 built in 15 dialect files, 5 in three passes over the built SQL); a file not listed may write none; each entry carries what the census found in it |
| The facts, once | `compiler/element/type/EqualityFacts`: an exact number, a number's place, a date, a type declared open. Eight copies deleted in the type-checker, the planner and the lowering |
| Membership | `contains`, `in`, `indexOf` moved whole from the native rules' file to `EqMember` |
| Not equal | `!=` and `not(==)` moved whole from the null rules' file to `EqNot` |
| Which values are one | `mode`, `removeDuplicatesBy`, `isDistinct` out of the rules' table, `uniqueValueOnly`, the dedup filter: `EqDistinct` |
| Lists typed at run time | `hasSameElements` over mixed lists and untyped cells out of the main lowering file, into `EqTagged` |
| A mapped enumeration | its comparison by the column's source values moved whole to `EqEnum`; the old file is deleted |

The ledger: the old comparison code 12,773 -> 12,732; what moved into the equality classes from files the ledger
never counted is pinned apart (`EqMember` 370, `EqNot` 145, `EqDistinct` 110, `EqEnum` 112 lines). Of the census'
50 places outside the equality classes that compare the user's values, 21 could move and 19 have; what is left
outside is the test checker's non-equality asserts (an error's message, a tolerance, JSON), `isOnDay`, and 16 table
operations (`distinct`, group keys, quantifiers, pivots, the calendar join), which are the database's own until
ruled. NOT yet done: folding the old equality code (`Equalities`, `TaggedLists`, `SideEqualities`,
`InstanceEquality`) into the equality classes and unifying what is inside them -- the rule is in one fenced place
now, but still written once for each way a value is carried.

**PHASE 4, THE WRONG ANSWERS ON DUCKDB (2026-11-29, branch `claude/one-equality-p2`).** Judged by the grid, cell by
cell against the commit before (no cell newly wrong; every cell that stopped answering named below), the guards and
the size pins. Pure's side of every row is read from the pinned sources
(`pure-equality-definitions-2026-11-29.md`).

| What was wrong | Why | The fix, and where it lives |
|---|---|---|
| `removeDuplicatesBy(x\|$x)` and `removeDuplicates` with `{a, b \| $a == $b}` kept two keyed objects of one key | they compared the whole record | both are `removeDuplicates`: `EqSame.overForms` |
| A map kept two keys for two keyed objects of one key, and did not find a value by a third | the database compares a key as the record it holds | `EqSame.overMapKeys`: `get` and `keys` by the keys' forms, the last entry of a key its value |
| `[1->cast(@Number), 1.0->cast(@Number)]` was one element under `removeDuplicates`, `isDistinct`, `distinct`, `union` | a list of upcast literals was the database's one promoted type | a mixed list reads every element through the upcast its author wrote (`EqForm.held`) |
| `distinct` over a mixed list was refused, or compared JSON text | it was a copy of `removeDuplicates`' rule without its mixed-list reading | `distinct` IS `removeDuplicates`' rule; the copy is deleted |
| Dates built at two precisions (to the hour, to the minute) stayed two under the dedup functions | their texts were compared | by their forms, as `==` and `contains` compare them: `EqForm.formsOfDates`, `EqForm.firstOfEach` |
| `1 == %2020-01-01->cast(@Number)` answered false | the type-checker read through any cast to an abstract type | one fact for the type-checker and the lowering: `EqualityFacts.castNeverFails`; a cast that can fail keeps its raise |
| A written map's lookup did not find `%10:00:00` under `%10:00:00.000` | the compiler compared two written keys by their text | the fold rule: the compiler answers only the certain pairs (the same token; two types never equal), the last entry of a key; any other lookup is the database's (`LiteralUnroll.spelledLookup`) |
| `removeDuplicates` and `isDistinct` raised an internal error over a computed date beside a written one | a mixed list could not name the computed date's kind | it declines, and the list is compared by its dates' forms |
| The test checker's `assertNotContains` compared printed records where a container holds an object | only `assertContains` asked the product's membership there | one arm for both asserts (`AssertVerdicts`) |
| The grid expected `assertEq` of two keyed objects to pass | `eq` is identity | the grid's expected answer for `assertEq` is `eq`'s |

Measured on the grid (3,426 comparisons, 80,124 outcomes a database), this step against the commit before:

| | DuckDB | H2 |
|---|---|---|
| Places with a wrong answer | 365 -> 123, none new | 420 -> 402, 2 new |
| Places that fail | 1,139 -> 952, none new | 1,276 -> 1,247, none new |
| Places refused by name | 3,960 -> 3,148 | 20,773 -> 20,812 |
| The pin: comparisons not right in every place, wrong lines, contradictions | 1,259 / 144 / 118 -> 1,228 / 44 / 21 | 2,303 / 57 / 37 -> 2,304 / 49 / 29 |

About 800 places on DuckDB that were refused (`distinct` and `union` over a mixed list) now answer, and answer
right. The ledger: the old comparison code 12,732 -> 12,731; the clean classes 1,273 lines (ceiling 1,500). No
lean-SQL baseline moved. One ceiling rose with a dated note, for the user at the end: the list instructions written
in the lowering, 193 -> 198 (a map's lookup by its keys' forms). The guard now sees a map's lookup too
(`MAP_EXTRACT`; its two existing sites pinned).

**What this step cost on H2, by name.** (1) Two places newly wrong: the test checker's `assertNotContains` over a
Decimal, or a Pair, in a list in a Pair now asks the product's membership, as `assertContains` did already, and H2's
answer for a list it holds as text is wrong there (H2's lists: deferred by the user). (2) Five written-map lookups
that the compiler used to answer are refused by name on H2 (`LIST_GET reached a dialect without a list encoding`):
two Floats, two times, two date-times of other written values, and a date-time a millisecond apart. The compiler
compared their written tokens, which the fold rule forbids for these kinds; on DuckDB the database answers them.
That is the pin's first number on H2 rising by one, which is the user's to confirm.

**Still wrong on DuckDB after this step (123 places), by cause.** A computed number beside a literal of the other
family in one list under the dedup functions and `union` (the list is the database's one promoted type: six
comparisons); a time beside its own text in a list of `Any` (the mixed list has no kind for a time, so the JSON
texts are compared); `union` of two one-element lists of two number families; a map's keys typed `Any` holding 1
and 1.0D, and dates built at two precisions as a map's keys; the test checker reading a Decimal column as 2, and an
enumeration and the String of its name through `Any` as the same; and the 32 table places (`in` and `equalAny`
over a table, united columns), which are named exceptions until ruled. Found beside it, not an equality:
`[1, 1.5]->map(x|$x + 1)` fails on DuckDB (a mixed Number list is carried as JSON and the addition has no type).

**The real build of the step before (`967a5280a`, the worker's round 17):** the build, ErrorProne and NullAway
clean; the local gate green but for one guard, a pin that had to follow the membership rules from `Scalars` to
`EqMember` (`CompatConstantPoolTest`, moved here with a dated note); the pin tests 10 of 10; PCT on DuckDB, H2 and
channel B 25 of 25, every size ratchet holding.

**THE USER'S RULINGS OF 2026-11-29 ("Yes to all decision", to the four put that day), and what each became.**

| Put to the user | Ruled | Built |
|---|---|---|
| `eq(1, 1D)`: Pure says false, lite says true | Pure's | `eq` is the same type and the same value: `EqSame.eq`. False where the two types are written, both sides still evaluated; by each value's own type where the types are known only when the query runs; a whole-number literal against a Decimal value still reads as a Decimal. `assertEq` of such a pair asks the product's `eq` under both checkers (it passed after the first cut: a contradiction the grid showed). `1 == 1D` is unchanged |
| `eq` over two Pairs or Lists built apart: Pure says false (identity), lite compares by value | lite's, recorded | register S436, the differences page's section 30, the `eq` rule in `AGENTS.md`; the grid's `eq` place expects the comparison's own answer there |
| H2's pin, comparisons not right in every place, 2,303 -> 2,304 | confirmed | the pin's note quotes it |
| The list instructions written in the lowering, 193 -> 198 | confirmed | the ceiling's note quotes it |
| Push phases 2 to 4 to PR #141 once the worker's real build is green | yes | waits on round 18 |

Measured on the grid against the commit before: on DuckDB nothing but the intended answers moved (wrong places
123 -> 123, none new; the pin unchanged). On H2 the `eq` place over 14 container rows is now counted wrong where it
was "for the user to rule": the answer did not move, it is H2's Decimal inside a container held as text, the same
cause as its other places (wrong places 402 -> 416; the pin unchanged). The ledger: the old comparison code
12,731 -> 12,730; the clean classes 1,315 lines. No lean-SQL baseline moved.

**Corrections to section 0.** B3: most asserts are already on the one road -- `assertEquals`, `assertNotEquals`,
`assertSameElements`, `assertEq`, `assertNotEq`, `assertIs` on enumerations, `assertContains`, `assertNotContains`
and an `assert` of a condition (read in `DatabaseJudge.ARM`); the grid does not ask them, which is a column each. The
three with comparison SQL of their own are phase 2's. `assertEqWithinTolerance`, `assertTdsEquivalent` and
`assertJsonStringsEqual` are other relations by design. Sections 3 (SQLite) and every SQLite count: no longer worked.

**Found on the way, for their phases.** Phase 4: a table literal's `d:Decimal` column is typed with no decimal
places while it holds fractions (`compiler/spec/TdsChecker`), so the host checker reads 1.5 as 2 there and
`assertEquals(2D, a column holding 1.5)` passed under both checkers on the landed code; `1 != a day cast to Number`
answers where the cast raises; a computed list of variants that holds an object is compared as JSON where it stands
(a written one is refused by name since phase 0). The second audit's open findings (scratchpad `audit-2`): M-2 (a
JSON-carried Decimal read at 18 decimal places), M-5 (an unset list beside an empty one), M-6 (two date-time lists
held another way under `==`), M-8 (comparison code in files the ledger does not count: `Lowerer`, `Scalars`,
`CanonicalRenderSql`, `ValueCollections`, the host's two files), L-3 to L-8.

**Phase 0, what the worker's round 14 and the local runs brought (2026-11-29).** Fixed: a property declared
Decimal over an INTEGER column was declined by the database checker (the step that reads a printed Decimal back as
its number took a DECIMAL column alone). Recorded as named gaps in core's `AssertBarTest`, each with its reason
beside it:

| Database | Bodies | What the database checker does | Why |
|---|---|---|---|
| H2 | 16 (nine mixed-list bodies, four lists of mixed numbers, the any-order compare of Pairs, two of metamodel documents) | Refuses by name; the host checker answers | H2 holds no list in lite; the checker's own second comparison, deleted, had answered them. Phase 4 (A4) |
| H2 | 1: `assertEquals(pair(1, 1.50D), pair(1, 1.5D))` | FAILS it: a wrong verdict | H2 carries a Pair as JSON text, so the PRODUCT's `pair(1, 1.50D) == pair(1, 1.5D)` is false there, on the landed code too; the assert is the product's comparison now. Phase 4 (A5) |
| SQLite | 2 bodies refused by name (any-order compares over rows), 4 wrong verdicts (the same Pair; three date-times out of a list of dates, read by their written precision) | Recorded as it answers | Out of the equality work by the user's word; not worked |

Better than before on H2 and SQLite, their exceptions removed: `assertContains` over a store's Decimal column
(was refused on every database), a List and a Map under SQLite's database checker, a List under H2's,
`assertEquals([], 'null'->fromJson())` one record on H2.

**The product's SQL against the landed code (2026-11-29, measured here on every statement of the lean-SQL sets
and by CI's own pin test, which now run without Bazel in under a minute).** The worker's round 14 found 67 pinned
rows above the landed size, not the one first reported. Seven causes, each fixed where it was written:

| What was larger | Why | Now |
|---|---|---|
| A computed mixed list compared with another (PCT's `[...]->removeDuplicates()->sort() == [...]`: +780 characters on DuckDB, +7,400 on Postgres, +29,000 on Snowflake) | A query's last statement had a form of its own that bound each side once; it was a second reading of every kind and is deleted, and the comparison every other place already had wrote the sorted list twice, once for its length and once for its elements | The comparison stands over the sort's own one row and reads its column (`EqTagged.positionsOnce`): 3,346 -> 2,485 on DuckDB, 16,740 -> about 8,500 on Snowflake |
| The same comparison read a written list's `[1, 2, ..]` at every arm | A written list holds each position at its own index | The index is read (`EqTagged.positionAt`) |
| Every list function over objects: +8 | The clean classes' lambda names were one character longer than the landed code's | Shorter than the landed code's |
| `contains`, `in`, `indexOf` of one written object: +100 | Its comparable text was written with the object's literal inside it three times | The list of it, so the text reads it once |
| `isDistinct` over objects: a new subselect, +6,500 of plan | Written as two lengths over the list's texts | The one "all distinct" instruction every dialect already writes |
| A Cypher list of dates searched for a date: +85 | Both cast to text to be compared | Two values held as the database's own date are compared by it (`EqForm.heldAlike`) |
| `indexOf` over objects with no key: +765; every statement with a written object's identity | The guard that raises where an identity is not tracked was written around identities that are written in the query | A written object's identity is read where it is written, in comparisons only (`EqForm.identity`) |
| The class an object IS, read from the object where the landed code wrote the declared class: +19 an object | Right (the run-time class is part of the value), and kept | Where every object of the list is written as one class, that class's name is written |

After them: no statement of either set is larger than on the landed code on any of the eleven databases measured;
DuckDB's are 52,000 characters smaller in all, SQLite's 63,000, MySQL's 21,000, Snowflake's 9,000. Every statement
that differs from the landed code's compares something (89 on DuckDB, read one by one by their query text).

**The size baselines regenerated (2026-11-29), by their own generators run here.** Of 22,542 pinned numbers 185
went down, 22,334 stayed and 23 went up; the cast-and-case census: 22 down, none up. The 23, for the user:

| Up | What it is |
|---|---|
| "queries refused", 2 -> 5 and 6 -> 9, two families on each of eleven databases (22 numbers) | Six queries the landed code answered are refused: a year compared or ordered against a String, an Integer or a Float (`'2014'->compare(%2014)`). It is the compile error the equality rule says it is, built on this branch before the user ruled it: decision F1, keep or revert |
| "subselects" 0 -> 1, `contains` on DuckDB (1 number) | `[^Side(id='a', n=1)]->contains(^Side(id='a', n=2))`: 886 -> 529 characters. With each object's property reads folded to the values written, the two objects' key texts are one expression (both keys are 'a'), and the existing bind-once step binds it in a derived table, which the pin counts as a subselect |

**The test checker's own SQL on PCT (the lite lane's size ratchets), 2026-11-29.** Two suites were above their
landed pins, by two causes in the checker, not the product: every verdict's plan record carried a new field written
as `"keys":null` (+12 characters a record: +5,688 on the relation suite), and one value compared with a list was
written 19 characters longer than the landed form (three uses in one test: +57 on the unclassified suite). The
field is written only where a record holds it. The landed form is back for every list but a list of Decimals,
where it was wrong (it read a Decimal column at the type stated for it and rounded: a wrong PASS, measured this
day) and the longer form stays. Measured here test by test, with each landed pin reproduced first: relation and
unclassified are exactly their landed numbers; essential 879,880 -> 671,863 characters, standard 755,908 ->
744,236, grammar 367,210 -> 365,918; no statement count moved. `ratchets.tsv` is written from that measure.

**The independent audit of phase 0's diff (Opus, high; 3e65aee3e..384f3fb58; about 150 expressions run on this
tree, the phase's base and the landed code), 2026-11-29.** What it found, and what was done:

| # | Finding | Done |
|---|---|---|
| H1 | One value asserted against a list of Pairs holding a Decimal: a wrong PASS (the list read at its stated type and rounded -- the fix for plain Decimal lists had missed a Decimal inside a container) | Fixed: any list that holds a Decimal anywhere takes the form that reads no stated type |
| H2 | `hasSameElements([2D, 10D], a query grid's cells 10 and 2)` answered false (landed: true; the phase's base: refused): the Decimal compared as its JSON text | Refused by name again; only an Integer, a Float, a String or a Boolean list is read beside a grid's untyped cells. Answering it is phase 4's |
| H3 | Two dates carried as text, compared by their forms: meant for an assert's bound sides, it also took the product's `==` -- raising on H2, moving one product answer, and writing 2,000 characters where 91 stood | Fixed: only two bound columns take it (`EqForm.sameBoundDates`); the product's `==` is as landed |
| H4 | `assertEquals(a date-time with nanoseconds, the max of a list of dates holding it to the microsecond)`: the database checker PASSES where the landed code failed it rightly. Older than this phase, from the whole-side forms' deletion | NOT FIXED: it is entry A2 (a date-time's digits past the microsecond in a mixed list). To the user as a wrong verdict the landed code did not give |
| H5 | Two mixed lists differing only in nanoseconds pass under both checkers | Older than the branch: the landed code too. Phase 4, with A2 |
| M1 | A sorted mixed list reversed, compared: refused where the landed code answered | Fixed: the positions' subquery is read once wherever it stands under list functions |
| M2 | One value or a one-element list beside a grid's cells: refused where the landed code answered | Fixed: a side of one value is the list of it |
| M3 | The ledger's notes said "shrink" where the counted code grew within the phase | Notes corrected: 12,923 at the phase's base, 12,946 at its end (+23; 698 under the landed code); the test checker's file was 45 over its pin before the phase and the phase adds 9 |
| M4 | The H2 Pair gap in core's assert test is a wrong verdict, not a refusal, and the "yes" quoted covers mixed lists | To the user by name (it was in the status of this day) |
| Low | A results file of a test run here had been committed at the repository's root | Removed |

Recorded, not fixed (older, the same on the landed code): the host checker passes an enumeration's value against
the String of its name (and the database checker's record prints the value as a String); a list of a year-month
and a day cast to `Date`, searched for a day, raises; an assert over a filtered list of nanosecond date-times
raises; `contains(2D)` over a grid's whole-number cells is false; `hasSameElements` over two written lists is
refused with words about "the row or element it stands in" where there is neither.

**More found on the way.** Phase 1 (the grid): its `contains-computed` place writes a list inside a list for a
list-valued side (DuckDB fails the statement; seen on the new Decimal-column rows); a Decimal property over an
INTEGER column is a row the store grid should ask. Tools: the real test classes run here without Bazel (scratchpad
`jt.sh`, `jtp.sh`: the build tree's test launcher with the edit tree's classes in front), so a worker round is
confirmation, not discovery.

**PHASE 1, FIRST BATCH (2026-11-29, branch `claude/one-equality-p1`, test code only; DuckDB; not yet ratcheted).**
Ten places the grid never asked, each over the same 1,131 comparisons of two single values, judged by the report's
own classes (a list function over one written list decides at run time, as `removeDuplicates` does):

| Place | Right | Wrong | Fails | Refused by name | What the not-right ones are |
|---|---|---|---|---|---|
| `eq(L, R)` | 1,056 | 71 | 0 | 4 | Two keyed objects of one key: `eq` answers by identity where `==` answers by keys. Whether that is the rule for `eq` is NOT WRITTEN anywhere: a decision for the user (then the place takes its own expected answer) |
| `[R, L]->distinct()` | 485 | 13 | 55 | 578 | No branch for a mixed list (573 refusals: the inventory's finding, measured). Wrong: a day and a date-time are ONE element (9); an Integer and a Decimal of one value are TWO (4) -- the database's own distinct, not the rule |
| `->removeDuplicatesBy(x \| $x)` | 424 | 85 | 43 | 579 | The same refusals; keyed objects compared by identity (76); an Integer and a Float through `Number` one element (9) |
| `->removeDuplicates({a, b \| $a == $b})` | 993 | 73 | 59 | 6 | The `==` inside the function: keyed objects by identity (65); an Integer and a Float through `Number` equal (8) |
| `[L]->union([R])` | 651 | 13 | 112 | 355 | Mixed lists refused (352); the statement fails on two date-times built to different precision (76: "cannot concatenate lists of types") |
| a map's key found by `get` | 674 | 102 | 350 | 5 | The statement fails for most key kinds (350: the database's map takes one key type); a keyed object is not found by an equal one (81); the key 1 is found by 1.0 through `Number` (21) |
| two equal keys in `newMap` are one | 810 | 77 | 0 | 0 | Keyed objects: two equal keys are two entries (77) |
| `assertEq` (both checkers) | 1,471 | 11 | 376 | 404 | Over anything that is no plain value the host checker RAISES (376) where the database checker refuses by name (396) |
| `assertNotEq` (both checkers) | 1,092 | 0 | 0 | 1,170 | Half the comparisons are not planned at all ("the program road does not plan this body"): an enumeration's two values, to begin with |
| `assertNotContains` (both checkers) | 2,214 | 39 | 0 | 9 | The two older bugs: a table literal's Decimal column read by the host checker (23), the host's leniency for an enumeration against its name (16) |

Every row above goes to phase 4 with its count; nothing is fixed in phase 1.

**Second batch, ordering (B4).** The grid already asked `<`, `<=`, `>`, `>=`, `max`, `min` and `sort` for seven
kinds and `<` across each two kinds (105 comparisons). Added: `compare` (negative, positive, zero for one value in
two writings), `>=` and `>` of one value in two writings, `greatest`, `least`, a descending `sort` by a comparing
function, `sortBy`, and an Integer against a Decimal of one value (neither before the other, compare zero): 67
more. All 172 are right in every place on DuckDB. On H2: none wrong, none failing; 100 refused everywhere and 74
answered only in some places, every one of them the list H2 does not hold (`max`, `min`, `sort`, `greatest`,
`least` over a list: A4). So B4 holds on DuckDB as measured, and the law "two equal values never order apart" has
rows.

**The whole grid with both batches, DuckDB and H2 (run `p1d`, 2026-11-29; not yet the pinned baseline).** Right in
every place: DuckDB 2,134, H2 1,090 (before the new places: 3,050 and 1,442 -- the fall is the new places' open
rows, no old cell moved). H2 on the new places: `eq` 935 right, 55 wrong, 291 refused, 33 failing; a map's key
refused nearly everywhere (1,290); `assertEq` 1,544 right, 248 failing, 836 refused; `assertNotEq` 1,232 right,
1,392 refused; `assertNotContains` 1,451 right, 12 wrong, 174 failing, 991 refused. The places over a list are left
out on H2, which holds none.

**Third batch, the table operations (B2, N5): two columns of a store's table compared by an operation over
tables.** 32 pairs of columns, ten places, the same on DuckDB and H2:

| Place | What was measured |
|---|---|
| A join's and an asOfJoin's condition | Right for every pair: a compile error for two kinds, by value for an Integer and a Decimal, two empty values equal |
| `in` and `equalAny` over a table | NO TYPES ARE CHECKED. An Integer in a Float's table, a Decimal in a Float's, a day in a date-time's: answered by the database's own comparison (6 wrong comparisons). Every other pair of two kinds raises IN THE DATABASE ("cannot compare INTEGER and VARCHAR") where the rule says a compile error (22 comparisons fail) |
| `tdsContains` over the row's own table | Refused for every pair (`UnfoldableRef`): a place left out on both databases |
| Group keys, `distinct`, a window's partition, rank and dense-rank ties, over the two columns united by `concatenate` | `concatenate` unites an Integer or a Decimal column with a Float's, and then 1 and 1.0 are one key, one row, one partition, one rank (the 6 wrong comparisons above are these too). Every other pair of two kinds is refused by `concatenate` by name |

A pivot's keys are not asked (its answer's columns are data).

**Fourth batch, what a mapping writes (B5).** A mapping's join and a mapping's filter over two columns, and an
enumeration mapped from a column's values: right on both databases for two columns of one kind and for an Integer
with a Decimal. For an Integer against a Float column and a day against a date-time column the mapping's `=` is
the database's own (1 = 1.0 is true; a day equals its midnight): marked "to rule", since the mapping's author
wrote the comparison in the store's language, not in Pure. Not asked: a milestoned class's date filter, a graph
fetch's parent-to-child match, an object compared by its primary key (each needs a store of its own).

**Fifth batch, the kinds never asked (B6).** The sized column types (TINYINT, REAL, CHAR(5), NUMERIC(12, 4)) against
the plain ones, and a mapped enumeration: right in all nine store places on both databases (a CHAR column against
a VARCHAR is "to rule": both databases answer that 'a' padded equals 'a'). A type as a value (`Integer ==
Integer`, a class, an enumeration): right wherever the product compares; four assert shapes refuse by name. A time
of day: `==` is right in every product place, but NO ASSERT CAN JUDGE A TIME (the host checker raises, the
database checker declines); the deduplication functions call a time and the String of it ONE element; and a time
written to another precision is not found as a map's key. Not askable: a byte (lite has no way to write one), a
unit of measure (no lowering), a query's own parameter (this measure has no road for one).

**Phase 1's whole run (2026-11-29, on the phase-0 head `1749b17b2`), and the ratchet.** Every one of the 58,476
outcomes pinned at the end of phase 0 is unchanged on both databases; 21,648 outcomes are new on each. The grid is
now 3,426 comparisons:

| | Right everywhere | Refused by name everywhere | Answered only in some places | Fails somewhere | A wrong answer somewhere | Contradicts |
|---|---|---|---|---|---|---|
| DuckDB | 2,169 | 2 | 417 | 697 | 23 | 118 |
| H2 | 1,126 | 601 | 1,140 | 466 | 39 | 54 |

"Right everywhere" is lower than at the end of phase 0 (3,050 and 1,442) because each comparison is now asked in
ten more places, and a comparison counts only when it is right in all of them; no answer moved. The burn-down pins
(`EqualityPositionsPinTest`): DuckDB {1,259, 144, 118}, H2 {2,303, 97, 54}. Phase 4 burns these down.

## 0. THE WHOLE LIST (2026-11-29)

The user: "What is the full list of things we need to do to get to real provable one equality? Very clearly in plain
English. All of the things, not your next best guess that every round leaves out bunch of things until we ask again."

"One equality" is five statements. It is real when all five are true and proven, and not before:

1. **One rule.** What makes two values equal is written once.
2. **One road.** Every comparison, whoever wrote it and wherever it stands, goes through that one place.
3. **Nothing else.** No other code decides whether two of the user's values are the same.
4. **One answer.** The same comparison answers the same in every place and on every database, or is refused by name.
5. **Proven.** A guard fails the build the day any of the four stops being true.

Today none of the five is fully true. The ledger: 13,134 lines of old comparison code in 17 files (landed: 13,644),
842 lines in the four clean classes. The grid: of 3,199 comparisons, right in every place on DuckDB 3,062, on SQLite
2,481, on H2 1,438. Everything below must be done; an item marked UNKNOWN has never been measured, so its size is
not known.

### Part A. Answers the grid already shows are wrong or missing (measured; sections 1 to 3 hold the counts)

| # | What |
|---|---|
| A1 | DuckDB, wrong answers: `removeDuplicates` and `isDistinct` use the database's own "distinct", not the rule (12 comparisons: an Integer and a Float, a day and a date-time, a pair holding each, two date-times of one instant built to different precision) -- D4, D5 |
| A2 | DuckDB, wrong answer in the database test checker: a date-time's digits past the microsecond are lost in a mixed list -- D13 |
| A3 | DuckDB, refused or failing where it should answer: a comparison that needs a statement of its own inside a list function, two tables above all (D1, D8); the two dedup functions over dates of mixed precision (D2, D3); `contains` over a computed list and four shapes of `hasSameElements` (D6); a computed Float beside a written whole number (D7); the test checker on a child declared as its parent, and a list of a child and a parent (D9, D10); the max of a mixed list (D11); an optional object with no key (D12) |
| A4 | H2 has no list at all in lite: a list is carried as JSON text and every list function is refused. H2 has a real array type; the dialect must use it (H1, H2: 1,736 comparisons). About 2,360 cells that answered on the landed code are refused now, because the code that answered them was a second path and is deleted |
| A5 | H2, the rest: maps (H3), a statement H2 cannot parse (H4), a date-time read as JSON text (H5), mixed-precision dates (H6), small ones (H7), and 10 wrong answers and 29 contradictions to list row by row (H8) |
| A6 | SQLite: `hasSameElements` where it stands (S1), an unnest in a select list (S3), no exact decimal (S4), two scales in a list (S5), mixed-precision dates (S6), small ones (S7), and 33 wrong answers and 103 contradictions to list row by row (S8). S2 (the `COUNT` refusal this branch introduced) is fixed: 2,194 -> 2,481 right |
| A7 | The two test checkers disagree on 2 verdicts (the host passes an enumeration's value against the String of its name) and 7 failure messages |

### Part B. Comparisons the grid does not ask (UNKNOWN until asked: each is added to the grid, then burned down)

The grid asks `==`, `!=`, `in`, `contains`, `indexOf`, `removeDuplicates`, `isDistinct`, `hasSameElements` and four
asserts, in 31 places, on three databases. It does not ask:

| # | What is not asked |
|---|---|
| B1 | Other functions that decide "are these two the same": `eq`, `is`; a list's `distinct`, `removeDuplicatesBy`, `removeDuplicates` given a comparing function, `union`, `uniqueValueOnly`, `mode`, a list's `groupBy`; a map's key (`get`, `put`, `keys`, two equal keys in `newMap`); `objectReferenceIn` |
| B2 | Table operations: `distinct`, the keys of `groupBy`, a `join`'s and an `asOfJoin`'s condition over two columns of different types, `pivot`'s keys, a window's partition, the ties of `rank` and `denseRank`, `in` and `tdsContains` over a table, `equalAny` / `equalAll` (N5) |
| B3 | The other asserts: `assertEq`, `assertNotEq`, `assertIs`, `assertIsNot`, `assertNotContains`, `assertEqWithinTolerance`, `assertTdsEquivalent`, `assertJsonStringsEqual`, `assertError`'s message; and the test checker's two other SQL families, "every element equals" and "is a subset" (N4) |
| B4 | Ordering: `<`, `<=`, `>`, `>=`, `max`, `min`, `greatest`, `least`, `sort`, `sortBy`, `compare`. The rule says ordering refuses the same pairs equality refuses and that two equal values never order apart; nothing checks the two agree |
| B5 | Comparisons lite writes on the user's behalf: a mapping's joins and filters, a milestoning date filter, an enumeration mapping's source values, the parent-to-child match of a graph fetch, an object read from a database compared by its primary key |
| B6 | Kinds of value: `StrictTime`, units of measure, bytes, the sized column types (`TinyInt`, `Float4`, `Varchar(n)`, `Numeric(p, s)`), a type or a function as a value, a query's run-time parameter |
| B7 | Edge values: not-a-number, infinity, negative zero, a whole number past 64 bits, two Strings that differ by case or by a trailing space (some databases call them equal by default), a date-time with a time zone |
| B8 | Places: a constraint, a derived property, a mapping's expression, an aggregation's lambda, a join's condition, more than the two table places the grid has |
| B9 | The two compatibility doors (legend-pure's, legend-engine's): the grid has never been run there with each door's expected answers |
| B10 | Nine databases: Postgres, MariaDB, MySQL, Trino, ClickHouse, Snowflake, Databricks, BigQuery, MongoDB. The grid has not run on any of them on this code |

### Part C. The code is not one yet (statements 1 to 3)

| # | What |
|---|---|
| C1 | The rule is still written several times, once for each way a value is carried: single values (`Equalities`, 990 lines), mixed lists (`TaggedLists`, `MixedEncoding`), objects and containers by their text (`EqForm`, `CanonicalRenderSql`, `InstanceEquality`), a table's cells (`SideEqualities`), and each database's own form (`SameValuesForm`). "Exact numbers by value", "two types are never equal", "a date-time by its instant" must each be written once and called by all (N1) |
| C2 | The single-value rule and the mixed-list rule are not in the clean classes; move them in and delete the old (N3). The clean classes' ceiling of 1,500 lines must rise for the move: the user's word |
| C3 | `SideEqualities` (1,888 lines) still holds old helpers and the tables' comparison; tables move to the clean classes, the rest is deleted (N2) |
| C4 | The database test checker is 5,887 lines in five files (`AssertVerdicts`, `VerdictSql`, `DatabaseJudge`, `VerdictQueries`, `JudgmentFacts`), nearly half the ledger. It must come down to: bind the two sides, call the product's comparison, write the failure record |
| C5 | The "may these two types be compared at all" decision is made in five places (the type-checker's `LiteCrossTypeRule` and `EqualityClasses`, the planner's `RootComparison`, the lowering's `HeldKinds`, the test checker's own test of two types): one place |
| C6 | 231 places in 49 files outside the dialects write an equality, a membership or a distinct into SQL; 20 of them are in the clean classes. Nobody has sorted the other 211 into "compares the user's values" (must call the one rule) and "compares the plan's own bookkeeping, a tag or a position" (allowed, by name) |
| C7 | Each of the 12 dialects writes the one instruction its own way (77 places). Each must mean the same; only three are measured |
| C8 | The doors' comparison rules are one file by design (314 lines), but which tie rule applies is still chosen from the doors' table, and the lowering still asks once whether a call is legend-engine's equality |
| C9 | Java that compares values by design, each to be named in the guard and shown to agree with the rule: the host test checker (`testexec/`, 5,770 lines, the independent second judge: its own rule must be one place too), the compiler's comparison of written tokens (`LiteralUnroll.comparedHere`), and the edge's presenters and referee. Any other Java comparer found by the census is a defect |

### Part D. The proof (statement 5)

| # | Guard | State |
|---|---|---|
| D-G1 | Only the equality classes may write a comparison of the user's values; every other place is on a named list (from C6), default refuse | to build |
| D-G2 | The deleted second paths stay deleted | built (`OneEqualityLedgerTest`) |
| D-G3 | The grid as a ratchet: by database, the comparisons not right, the wrong answers, the contradictions; only down; finish zero | built 2026-11-29 for three databases (`EqualityPositionsPinTest`); the other nine and the doors to add |
| D-G4 | The two test checkers agree on every assert, but for a named list | to build |
| D-G5 | The test planner reaches the comparison one way | to build |
| D-G6 | Every comparing function is in the one registry, and every registered function's rule is in the equality classes (a new comparing function cannot be added beside it) | to build |
| D-G7 | The laws, checked over the grid's values: every function gives `==`'s answer; `a == b` is `b == a`; equal values never order apart; a pair `==` refuses is refused by ordering too | to build |
| D-G8 | Every database gives the same answer to the same comparison, or refuses by name | to build |
| D-G9 | The break test, run once at the end and recorded: break the one rule on purpose on a branch that never lands and run the grid. Every cell must change; one that does not is a second path | to run |
| D-G10 | The ledger at its finish numbers: the old line count's target set from what is left, the clean classes' ceiling, "classes that write a comparison: one family" | open |

### Part E. The real suites, the pins and the sizes

| # | What |
|---|---|
| E1 | The real build on the head (it was red at `df7793a12` on a null check; fixed in `e8112783a`, the worker's round is running) |
| E2 | Core's tests red when last run (`4c52a7fe4`): `AssertBarTest` 6 of 86, `RootComparisonTest` 2, `TaggedListTest` 2 |
| E3 | Pins and listings off: the test checker's file (1,015 lines against 911), the ordered-list ratchet (4 against 3), the function listings, the PCT size ratchets |
| E4 | **The product's SQL grew where it may only shrink**: it must come back to the landed size or under, row by row (N9) |
| E5 | Not run on the head: PCT on any database but DuckDB, the corpus on H2, the stress suites, the warehouse, DataCube; PCT and the corpus on DuckDB were unchanged at `4c52a7fe4` |
| E6 | The speed of the new forms (a mixed list bound for an assert, objects by their text): never measured. The design's ruling of a Java reference and a benchmark for each database is not built |
| E7 | The independent audit (Opus, high) of this branch is running; one more at the highest setting before landing |
| E8 | CI on the pull request on every operating system; the nine database lanes; the heavy session |

### Part F. The user's decisions (nothing else can settle these)

| # | Decision | Where it stands (2026-11-30) |
|---|---|---|
| F1 | Keep or revert the compile error for a year or a `Date` against a String, an Integer or a Float | Asked by the user ("Is that a real example or made up? Did pct or corpus change to fail?"). Measured: no PCT or corpus test changed outcome because of it -- the six queries are `testCompareMixedTypes`'s, a test failing under lite's own rules since 2026-11-25 on `5->compare('5')`, and legend-pure's door (channel A) passes it on all 11 databases. Kept as built until the user's word. **Ruled: kept** (the user, 2026-11-30: "F1 I'm good") |
| F2 | The host checker's leniency (an enumeration's value against the String of its name passes): fix the host, or rule it | The user: "yes fix but also needs upstream door for engine". The host is fixed to the rule; legend-engine's door answers as legend-engine does, its answer read or run first. Older than the landing. **Deferred** (the user, 2026-11-30: "put it on next follow ups to fix with the rest of the work we need to do to move all the stuff out of test into platform"): item B9 of `edition-homework/remaining-work-2026-11-30.md` |
| F3 | The host checker's named reader gaps | The user: "okay" (kept, named, in the remaining-work plan's part B) |
| F4 | Two changed expectations in `RootComparisonTest` | The user: "okay"; the map test tightened back from "any refusal" to the right answer on DuckDB and SQLite and H2's own `DialectCapability` |
| F5 | The pins that went up (the carrier ratchets, the test checker's file), and slice 7's 314 / 17 / 102 | The user: "okay" |
| F6 | The clean classes' ceiling for C2 | The user: "okay" (1,500) |
| F7 | Every answer that moved against the landed code, with its register row, in one sitting at the end | The user: "we need to understand if any new pct or corpus tests changed from passing", then "Have any pct or corpus tests failed in compatibility mode". Measured against `main` (c04c30ec5): PCT channel A passes everything on 11 databases; channel B's compatibility lanes newly fail one test (`testFloatStdDev` on Postgres, S421) and fix 96; the corpus newly fails 15 on DuckDB (14 `calendarAggregations`, golden data recorded with H2's decimals, which legend-engine fails on DuckDB too, S131/S132; `testToSQLStringSplitPart`, S426) and 1 on H2 (`testCmeValue`, IEEE division), and fixes 3 and 8. **Ruled: accepted** (the user, 2026-11-30: "The one pct and the calendar tests are fine") |

### Part G. Records made true, last

`AGENTS.md`'s "NOT ONE EQUALITY YET" and "Two codes still" paragraphs, the finish-line record, the design record,
the semantics register and the page of differences from legend-engine. They change only when Parts A to E read zero.

### Part H. Landing

The pull request (#141) for CI at each milestone; the program branch moves only on green; `main` only on the user's
word. The probe branches and the superseded stash are deleted.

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

## 6. Every assert's verdict from the product (2026-11-29)

The user's goal, that day: "The main thing I wanted was the tests not to have special logic outside of the project -
so the tests actually reflect and TEST what the product/platform actually does not its own implementation of what the
product does (except the java host which is exactly explicitly that carved out exception as a check on the product)".
And the rule for what a move exposes: a wrong answer or an error on DuckDB is a product bug and is fixed in the
product; a refusal that is H2's own (no list functions) is accepted, recorded, and the Java host judges there.

Under the database checker an assert's verdict is now the product's own function: the Pure condition the assert
means is built by `compiler.spec.VerdictQueries` and lowered by the product (`planner.SidePlanner.over`,
`overSides`), or planned as a side whose one Boolean the checker reads. The checker still builds the row that
carries the failure's values; it decides nothing.

| Assert | Its verdict is | Since |
|---|---|---|
| `assert`, `assertFalse` | the condition, planned by the product | before step 6 |
| `assertEquals`, `assertNotEquals`, `assertEq`, `assertNotEq` | the product's `==` over the two sides bound once | step 6B, slice 6 |
| `assertSameElements` | the product's `hasSameElements` | step 6B, slice 6 |
| `assertContains`, `assertNotContains` | the product's `contains` | 2026-11-29 |
| `assertSize` | the product's `size` and `==` | 2026-11-26 |
| `assertInstanceOf`, `assertIs` | the product's `instanceOf` (its static answer, or its native planned as a side) | before step 6 |
| a `forAll` over `contains` (the subset idiom) | the product's `forAll` and `contains` (the checker's own fold deleted) | 2026-11-29 |
| an `assertEquals` inside a `forAll`, element by element | the product's `==` of each element's two operands (`VerdictQueries.judgedPairs`) | 2026-11-29 |
| `assertEmpty`, `assertNotEmpty` | the product's `isEmpty` (the checker's count of rows and of a graph's root objects deleted) | 2026-11-29 |
| `assertJsonStringsEqual` | the product's `==` of the two canonical texts; an unordered root by its `hasSameElements` | 2026-11-29 |
| `assertEquals`, `assertSameElements` of two tables | the product's own table comparison, `SideEqualities.grids`: the one entry `==` and `hasSameElements` of two tables take (`planner.RootComparison`) | 2026-11-29 |
| `assertEqWithinTolerance` | the product's `abs($e - $a) - abs($t) <= 0` (`VerdictQueries.withinTolerance`; below) | 2026-11-29 |
| `assertTdsEquivalent` | per column, the condition legend-pure defines (`VerdictQueries.cellsAlike`): two numbers `abs($e - $a) - abs($t) <= 0`, two dates `abs(dateDiff($e, $a, SECONDS)) - abs($s) <= 0`, any other two the product's `==`; the rows joined by position and counted | 2026-11-29 |
| `assertError` | the product's `==` of the raised message, line and column with the expected ones (`VerdictQueries.raisedAs`); whether anything was raised, and whether it carried a position, is the plan's own | 2026-11-29 |

Each move was probed before and after under both checkers on DuckDB and H2 (125 test bodies in all: 46, then 14
tolerance, 22 two-table, 23 `assertTdsEquivalent`, 20 `assertError`): every outcome and every failure message is the
same, except three `assertTdsEquivalent` bodies the database checker answered wrongly before and now answers as the
host does (two date-times a millisecond apart with 0 seconds allowed: it said FAIL; a store Decimal column and date
columns on DuckDB: it raised). The grid is unchanged (80,124 cells on each database).

**No assert has a comparison of its own left** (the guard `OneEqualityGuardTest.theTestCheckerComparesNothingOfItsOwn...`
lists the methods that may write a comparing instruction in `VerdictSql` and `SideEqualities`, default deny, each
with what it does; the guard reads those two files only, for comparing instructions only, so it is narrower than
"the checker": the landing audit of 2026-11-30). What the checker still does of its own: it chooses which of the
product's conditions an assert means (in `DatabaseJudge`: two types or one, a tolerance's arithmetic or a date's,
a document or a value); `assertTdsEquivalent` writes legend-pure's "two cells that both hold nothing are alike"
itself; it builds the row that carries a
failure's values, joins two tables' rows by position and counts them, and writes the canonical form of
`assertJsonStringsEqual`'s two documents (keys sorted, compact: the assert's own definition, the product has no
"same JSON document" function; the comparison of the two canonical texts is the product's).

**`assertEqWithinTolerance` and `assertTdsEquivalent`, ruled (the user, 2026-11-29, "Go").** Pure's definition is
`abs($e - $a) <= abs($delta)`. Written as the product's own over values typed `Number`, lite's ordering rule of
2026-11-27 orders an exact number and a Float of the same value by family, so `abs(1.5 - 2.5) <= 1` would read
false where Pure reads true; the user did not want a cast to Float, nor a compile error. The condition is taken to
the left, `abs($e - $a) - abs($t) <= 0` (the tolerance by its size, as legend-pure's `abs($delta)`): a subtraction keeps its typed promotion (computing is not comparing), and the
comparison is then of one number with the literal `0`, which reads as the type it is written against. Whole numbers
stay whole (`abs(3 - 5) - 2` is the Integer 0). Probed on all 14 tolerance bodies: identical to before. A recorded
lite inconsistency, not fixed: `abs(1.5 - 2.5)->cast(@Number) <= 1->cast(@Number)` is false while
`abs((1.5)->cast(@Number) - (2.5)->cast(@Number)) <= 1->cast(@Number)` is true.
