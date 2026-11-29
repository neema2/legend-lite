# The one rule: design for phase 3 (2026-11-29, DRAFT -- not approved, no code written)

*Phase 3 of the plan of 2026-11-29 (`ONE-EQUALITY-BURNDOWN.md`, top section). The user: "Is this the right expert
plan?" -- and the answer given: the hard question, what the one rule is physically, gets a design, an independent
review and the user's OK before any code. This is that design. It amends `CLEAN-EQUALITY-DESIGN-2026-11-28.md`, whose
table of what each kind is compared by stands; what changes is how that table becomes SQL.*

## 1. What the first build got wrong (2026-11-28 and 29)

The first design said "every value has one comparable form, and two values are equal when their forms are the
same". Built, it went wrong in four ways, each measured:

| What was built | What it cost |
|---|---|
| An object's form was the TEXT of its class and keys, used even where two single objects meet | Each such comparison doubled (1,220 to 2,400 characters); the size pins went up |
| A list holding an object was given a new carrier that held the forms beside the elements | 17 corpus tests that only map, match or concatenate such lists failed; statements that compare nothing grew six-fold |
| The forms were added BESIDE the rule for single values and the rule for mixed lists | The rule is stated more often than before, not once |
| A list inside a mixed list was compared by the database's print of it | `list(['1'])` equalled `list([1])` |

Three of the four are one mistake: a form was treated as something to STORE (in text, in the carrier) and not as
something a comparison DERIVES when it runs.

## 2. The design in five statements

1. **The rule is a table, in one file.** One row per kind: what it is compared by, which kinds it may meet, and
   where it orders. Nothing else in the product states any of it. (The table is section 3.)
2. **A comparison reads values as they are carried and derives what it needs.** No carrier changes for a
   comparison's sake; SQL that compares nothing is byte-identical to today's.
3. **Typed wherever the database can; text only where it must.** Two values of one kind whose own SQL comparison
   is the rule are compared by it, as today, with nothing added. A record of typed leaves stands for an object. A
   text stands for a value only where a database cannot hold the typed thing in the place it is needed, and that
   choice is the dialect's, never the lowering's.
4. **Every comparing function is one sentence over `same(a, b)`.** `==`, `contains`, `in`, `indexOf`,
   `removeDuplicates`, `distinct`, `isDistinct`, `hasSameElements`, and a test's asserts: each calls the one
   function and adds only its own shape (some element, the first position, each kept once, any order).
5. **Each carrier is an adapter with no rule in it.** A single value, a typed list, a list typed when the query
   runs, an object's record, rows bound for an assert, a table: each says how to READ one element as (kind, value)
   and nothing about what equal means.

## 3. The table (the rule, stated once)

| Kind | Compared by | Meets | Typed form |
|---|---|---|---|
| Integer, Decimal | its number | each other (one family) | the number in one exact type wide enough for both |
| Float | its number | Floats alone | itself |
| String | its characters, exactly | Strings | itself |
| Boolean | itself | Booleans | itself |
| Enumeration value | its enumeration and name | values of that enumeration | its name (the enumeration is in the type) |
| Day | the day | days | itself |
| Date-time | the instant, every digit written | date-times | the instant; digits past what the database's type holds, beside it |
| Year, year-month | its precision and value | the same precision | its text |
| Object, keyed class | run-time class, then each key by its own row | objects | a record: the class, then each key's form |
| Object, keyless class | its identity | objects | its identity |
| Pair | first, then second | Pairs | a record of the two forms |
| List | elements in order | lists | the list of its elements' forms |
| Map | entries, any order | maps | the entries' forms, sorted |
| Variant | its JSON value (register S401) | Variants | as today |
| Table | column names, rows in order, cells by their kinds | tables | its rows, each a record of its cells' forms |
| A value typed when the query runs (`Any`, `Number`, `Date`, a type variable) | its kind's tag, then that kind's row | by the tag | a record: the tag and one typed slot for each kind present |
| Nothing | two nothings are equal; nothing equals no value | everything | the absence itself |

"Meets" is also the compile-time rule (two written types that do not meet are a compile error) and the ordering
rule (what may be ordered against what). One table, three readers: the type-checker, the lowering, the host judge's
Java (which stays an independent statement of the same table, tenet 5).

## 4. How the table becomes SQL

`same(a, b)`, for two elements read by their carriers as (kind, value):

- **Both kinds known when the query is compiled and they meet:** the typed forms compared by the database's own
  null-safe comparison. For a kind whose form is itself this is `a = b`, the statement written today.
- **Known and they do not meet:** a compile error on lite's own door; never reaches SQL.
- **A kind known only when the query runs:** the tag compared, then the slot the tag names. One instruction the
  dialect writes (a `CASE` over the kinds present, as the mixed lists write it today, but in one place).
- **Objects and Pairs:** leaf by leaf, each leaf through `same` again. Nesting needs no rule of its own.

A list function that needs ONE comparable value for each element (dedupe, membership, any order) asks the dialect
for it: `key(element)`. DuckDB and Postgres hold a record there, so the key is the typed record; a database that
holds no record inside a list gets the key as canonical text, written by that dialect from the same table. The
lowering never chooses text.

## 5. What is stated where today, and what is deleted

From the inventory (`inventory-one-rule-2026-11-29.md`, an independent read of 26 files at `3e65aee3e`, every
line cited there). Its own estimate: about 2,700 lines state the rule's facts and about 4,900 carry values.

| What the inventory found | Count |
|---|---|
| Places that decide "Integer and Decimal are one family, a Float is another" | about 20, across the type-checker, the lowering, the planner and the test checker |
| Copies of "is this an exact number" | 6 (four over types, two over kind names) |
| Copies each of "is this a date", "is this typed only when the query runs", "is this a written literal" | 4 to 7 |
| Statements of "a date-time by its instant" | 7 arms in one method, then three more methods; one copy differs (no length test) |
| Ways a keyed object is compared | 3: typed leaves, the text of its keys, a text stamped when it is built |
| Ways a map is compared in any entry order | 3 |
| Lists of "which functions compare" | 7; `removeDuplicates`, `distinct`, `isDistinct` are missing from the type-checker's, `indexOf` from the column reader's |
| The rule for a number literal read as its neighbour's type | 2 copies with different exactness tests |

**Where the code departs from the rule today** (each goes to phase 4 with its grid row): the lowering lets an
enumeration's value meet a String where the type-checker does not; `eq` takes the rule but neither of `==`'s two
after-steps (the same-values instruction, the empty side); `distinct` has no branch for a mixed list where
`removeDuplicates` has one; "a String exactly" is stated nowhere (it rests on each database's default).

**What the build deletes.** Each fact gets one row of the table (section 3) and every other statement of it goes:

- `Equalities`' ladder for two single values (about 400 lines of facts) becomes the first two bullets of section 4.
- `TaggedLists`' element comparison and the families (about 150 and 170) become the third bullet; the mixed list's
  carrier (tags and typed slots, which the result writers read) stays as it is.
- `InstanceEquality` and the object half of `EqForm` (about 110 and 120) become the fourth bullet; of the three
  ways an object is compared, typed leaves and one key text for lists remain, generated from one walk.
- The copies of the helper tests and the seven lists of comparing functions become the table's "Meets" column and
  the one registry (`builtin/Comparisons`).
- The test checker's own decisions about a pair (about 60 lines of facts) are phase 2's.

A first target, to be confirmed at review: the roughly 2,700 lines that state facts come down to under 1,000 (the
table, `same`, `key`, and each dialect's writing). The plumbing is counted apart and shrinks in phase 2, not here.

## 6. The budget (gates for the build)

- Every statement in the lean-SQL baselines that compares two values of one statically known kind is
  byte-identical before and after.
- No row of the lean-SQL baselines or the PCT size ratchets grows. A row may shrink.
- The grid on DuckDB and H2: no cell worse.
- Non-comparison SQL: byte-identical (the worker's probe over the corpus and PCT query sets).

## 7. What must be measured before the build (probes, not guesses)

| Question | How |
|---|---|
| Does each database compare two records natively, and hold a record in a list? | One probe statement for each of the twelve dialects, through the lanes; the vendor's page read for each "cannot" |
| Is an exact type wide enough for an Integer beside a Decimal on each database, or does a pair need text? | The same probes; today's `holdsEveryInteger` cases |
| What does a date-time past the database's precision cost as a second slot? | The grid's nanosecond rows, sized before and after |
| Does the tag-then-slot instruction, written once, come out no larger than today's mixed-list comparison? | The lean-SQL rows for `equal_Any_MANY`, `contains_Any`, `indexOf`, `isDistinct` |

## 8. Order of the build (each step a move and a deletion, gated)

1. The table, and `same` for two single values of known kinds; `Equalities`' chain deleted behind it.
2. Objects and Pairs, leaf by leaf; the object comparison's other statements deleted.
3. Values typed when the query runs; the mixed lists' element comparison deleted.
4. The list functions as sentences over `same` and `key`; their per-carrier rules deleted.
5. Tables' cells through `same`; the cell rule deleted.
6. The guard: only the equality classes write a comparison of the user's values; every other site on a named list.

## 9. Open questions for the review

- Whether the type-checker should read the same table object (one Java source of "Meets") or keep its own with a
  test that the two agree. The first is one source; the second keeps the frontend free of lowering types.
- Whether ordering (`<`, `sort`, `max`, `min`) moves onto the table in this phase or stays where it is with an
  agreement test. Leaning: agreement test now, move later.
- The compatibility doors call lite's steps by name today (`AsWritten`). After this they call `same` with their own
  table. Whether a door's table is a second table object or a list of differences from lite's.
