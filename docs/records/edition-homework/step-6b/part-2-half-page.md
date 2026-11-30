# Step 6B part 2: the kinds that are not plain values (2026-11-28, written before it is built)

*The half page the plan of record asks for. Read by a read-only research pass over `claude/step-6b-next`
(2026-11-28; nothing built or run) and by the author. Stacked on the landing of slices 5 and 6 (`bc114f81e`).*

## The design, in one line (the user, 2026-11-28: "Yes that's right ... now extend to everything")

**Reduce each side to what it is compared by, then ONE instruction.** A plain value is compared by itself; a
date-time by its instant (done, slices 3 and 5); an object by its keys, or its identity where it has none; an
element of a mixed list by its type family and its value; a table is a list of rows, a row compared by its columns
matched by name. The lowering makes the reduction in one place per kind and emits the one "same values"
instruction (in order, in any order, or membership) over the two reduced sides, with their rows riding; each
dialect writes it over two values where its database holds lists, over the rows where it does not. It is what
slices 1 to 6 built for lists of one plain type, extended to every kind. What goes: the second implementation of
each kind's rule in `SideEqualities` (`instances`, `tagged`, `collections`, `values`, and `grids` as a comparison of
its own -- its two compile-time checks, column names and a defined row order, stay as checks).

## What is really there today (one correction to how part 2 was described)

For WHOLE sides of class instances, tables and mixed lists the test checker and the product already run ONE code:
`lowering/SideEqualities` (`pair` and its forms, `grids`), which `planner/RootComparison` calls for a query's
comparison and `testplan/DatabaseJudge` calls for an assert's (`JudgmentFacts.typedPair`, `tp.row`). What the
checker still has of its OWN is smaller than "its comparison code": its gates (which pair goes where, what is
"unjudged"), and four membership and grid helpers nothing else calls. The second code that step 6B is about is
`SideEqualities` (whole sides) beside `Equalities` (values where they stand).

## The pieces, in order

| | What | Why this order | Done when |
|---|---|---|---|
| **D** | Values typed only when the query runs (`Number`, `Any`, the abstract `Date`), and days and date-times under `assertContains`, take the path slices 5 and 6 built: the product's own comparison over sides bound once | 10 of the measure's 12 assert rows that are not right on DuckDB are these; the product's rule exists already | those rows right; `SideEqualities.contains` and `VerdictSql.typedContains` deleted |
| **B** | Two tables: the checker asks the planner's ONE entry for a comparison of two relations (`RootComparison`), with the values its failure record reads, instead of calling `grids` itself | the comparison is the same code already; only the entry and the record's values are missing | `VerdictSql.typedGridPair`, `gridColumn`, `gridCells`, `DatabaseJudge.gridColumnPair` deleted |
| **A** | Class instances (keyed, keyless, Pairs, an instance carried as its text) | real lowering work: instances in any order, many-valued instances on a database with no lists, the record's values cut down to the keys | `containsInstances` deleted; the measure's Pairs row right |
| **C** | Mixed lists | hardest: a bound column of a mixed value has to be turned back into what the mixed-list code reads, and the column that orders it may not be carried | `containsTagged` deleted |

After all four: `JudgmentFacts.TypedPair` and the checker's `tp.row` block go, and the ledger's pins come down below
where slice 6 found them.

## D, the first piece: what changes

1. **The assert's comparison is the test author's.** The product reads the kinds a comparison's sides hold only
   for a comparison the query's author wrote (a source position: `Equalities.heldApart`, `Equalities.member`,
   `HeldKinds`). The comparison the checker builds for an assert has none, so the reading is skipped. The assert's
   own position is carried to the built call (`VerdictQueries.sameSides`, `sameElements`, `containsOf`).
2. **The gates widen:** `DatabaseJudge.databaseVerdict` and `databaseContains` take sides declared `Number`, `Any`
   or `Date`; `SideEqualities.boundOnce` lets two sides be held in two kinds there (the product answers "never
   equal, both evaluated" for them).
3. **A membership's rows are read as its values are compared:** a day or a date-time by its instant, as the "same
   values" instruction's rows are (`SideEqualities.instants`), with the needle read the same way.

Not verified by reading, to probe first: what position an assert inside a helper function carries; whether the
checker's struct layout for an instance is the product's (`sqlTypeOf`), for A; whether the mixed list's ordering
column is needed to compare two lists, for C.

## Tests that judge each piece (run with `--test_filter`)

D: `exec/RunTimeComparisonTest`, `NumberFamiliesTest`, `DatesTypedByTheirColumnsTest`, `ContainsOverloadTest`,
`LiteralChannelTest`, `testplan/NumberKindsEdgeTest`, `AssertBarTest#theLastFamiliesAreTypedOrRefusedByName`.
B: `exec/RootComparisonTest`, `AssertBarTest#aTableComparisonIsOneOutcomeOnEveryDatabase`.
A: `AssertBarTest#instancesAreComparedByTheirKeysOrTheirIdentity`, `#aMetamodelPairOfSeveralSetsIsOneOutcome`,
`exec/StructValueTest`, `RootComparisonTest#anObjectWithNoKeyIsEqualToItselfAndToNoOther`.
C: `exec/TaggedListTest`, `TaggedListEdgeTest`, `TaggedSelectionTest`.
After every change that could move them: `//core:guardrails`, `//core:guardrails_edge`, `//core:census`.

## D, as built so far (the no-Bazel loop, 2026-11-28, about 09:20 UTC; not reviewed, guards not run yet)

- **Step 1, done:** the assert's source position rides to the comparison the database judge builds
  (`BodyDriver.ExecEnv.assertAt`, set in `AssertVerdicts.planDatabase`; `VerdictQueries.sameSides`, `sameElements`,
  `containsOf` stamp the built call).
- **Step 2, started:** `assertContains` over sides declared `Number` (each held in one number kind) takes the
  product's `contains` (`DatabaseJudge.databaseContains`'s gate; `SideEqualities.boundOnce(..., typedAtRunTime, ...)`).
  Probed on DuckDB and H2 under both judges: an Integer among Floats fails with the host's record, the same kind
  passes.
- **Found, to fix before D lands: the two judges disagree on a written number literal against a value typed at
  run time.** `assertContains([[2, 1]->cast(@Number)->sort()->at(0), 5], 1.0)`: the product, and so the database
  judge now, read the literal `1.0` as the Integer it is compared with (the literal rule; the user's ruling of
  2026-11-28 keeps that) and pass; the host judge compares a Float with an Integer and fails. Until D the database
  judge said "unjudged" there, so nothing showed it. The host judge has to read a written literal the same way
  (the judgment's facts say which side is a written literal), or a both-judges run of such an assert reports a
  disagreement.
- **Still to do in D:** the same for `assertEquals` / `assertNotEquals` / `assertSameElements` (the gate in
  `databaseVerdict`); the abstract `Date` and days and date-times under `assertContains` (the membership's rows read
  by their instants, the needle the same way); `Any`; then the measure, the judging tests named above, the guards.

## D, later the same day (about 10:00 UTC)

- **Sides declared `Number` are done for all four asserts** (`assertEquals`, `assertNotEquals`,
  `assertSameElements`, `assertContains`): each bound side is shown to the product as the kind its column holds,
  under the type it is declared (`VerdictQueries.heldAs`: a typed value of that kind beneath an upcast), so the
  product reads the kinds exactly as it reads an upcast the query writes -- through `let`s too, where the query's
  text names no kind. Both judges agree in every probe on DuckDB and H2 (two families fail with the host's record;
  an Integer beside a Decimal passes).
- **The measure** (the no-Bazel loop): DuckDB 198 of 229 right everywhere (194 at the landing), none failing, none
  wrong, none contradicting; H2 165. The four rows that moved are the `Number` rows of `assertContains`; the
  baseline file is this run's.
- **Guards and tests on the first cut** (Bazel, `//core:guardrails`, `guardrails_edge`, `core_tests_testplan`,
  `_exec`, `_compiler`, `_lowering`): pass. The judge ledger is UP (`DatabaseJudge` 907 to 929, `BodyDriver` +5,
  `AssertVerdicts` +1): it must be back under its pins when D lands, by deleting the old member's branches this
  path replaces.
- **Tried and taken back: the abstract `Date`.** A side declared `Date` is planned with two candidate kinds (the
  judge's rider lists a day and a date-time), so there is no ONE held kind to show the product. It needs the
  side's plan to say which kind each value holds, as a mixed list's does: with piece C, or by refining the rider
  where the query's text names the kind.
- **Left on the old path on purpose:** a side written as number literals against a value typed at run time (the
  host judge does not read a written literal as the product does: owed).

## Objects, maps, enumerations and the DuckDB fix (2026-11-28, about 13:00 to 15:30 UTC; the no-Bazel loop only)

*Not reviewed (the audit started on the first cut was stopped by the user's interrupt and not restarted), guards and
Bazel tests not run yet. The user, the same afternoon: mixed lists LAST, after the step 7 research is read.*

**One reduction for what an object is compared by** (`InstanceEquality.reduced`, over the leaves
`SideEqualities.pairedLeaves` names): the class it actually is, then its keys by value, or its identity where its
class declares no key. Every operation built on `equal` over objects reads it:

| Operation | Before | Now |
|---|---|---|
| `==`, `hasSameElements` of two lists of objects | a statement of its own (`SideEqualities.instances`); inside a row, the TEXT of the keys | the one "same values" instruction over the two lists, each object reduced, the sides' rows riding (`InstanceEquality.sameInstances`); the planner stands aside (`SideEqualities.instancesAsValues`) |
| `contains`, `in` | the text of the keys | the reduced value among the reduced list, the list's rows riding (`memberInstances`; `CarrierStrategies.membershipRule` reads a struct needle leaf by leaf) |
| `indexOf`, `removeDuplicates`, `isDistinct` | the text of the keys | the same reduction (`reducedBy`); the text only where a leaf has no typed reading |
| an assert of two sides of objects, `assertContains` of objects | the checker's own statements (`instances`, `containsInstances`) | the product's comparison over sides bound once (`SideEqualities.boundInstances`) |

Deleted: `SideEqualities.instances`, `containsInstances`, `VerdictSql.typedContainsInstances`.

**What it fixed, each measured before and after:**

- A Decimal key written at two scales (`1.0D`, `1.00D`): `indexOf` answered -1 (wrong) on DuckDB; right now.
- Two Pairs, an Integer against a Decimal: false on SQLite, refused on H2, "unjudged" by the database checker; right on
  all three, judged.
- A list of Pairs compared inside a list's function on DuckDB: refused; right now.
- `contains` of an object on H2: refused; right now (the rows ride). On SQLite an Integer against a Decimal inside
  Pairs: false; right now.
- **The class an object actually is** (the user: "Does it work for polymorphic at runtime too?"): a child under its
  parent's type was already compared rightly by `==`; `contains` of a child among a list typed its parent's answered
  FALSE (a fold on the two DECLARED classes, `InstanceEquality.equality`, there before this work). Two declared
  classes are now compared by the class each actually is, then keys or identity, where both layouts carry the class
  and the two declare the same keys (`SideEqualities.oneReadingOfTwoClasses`); the fold stays for two objects built
  where they stand.
- The host checker compared a classifier present on ONE side only (a list of built objects carries each one's, one
  built object read as a value carries none): `assertContains([^Q(id=2, ...)], ^Q(id=2, ...))` failed under the host
  checker alone. It compares the classifier where both sides carry one (`HostJudgments.asEqualSees`).

**Maps:** two single maps are compared as values, each as its entries sorted by key (`Equalities.sameMaps`,
`SideEqualities.entriesOf`, the reduction the statement form used); the planner stands aside
(`SideEqualities.mapsAsValues`). So a map read from the row, refused by name until now, is answered. SQLite, which
refused every comparison of two maps, answers the ones held as one map type.

**Enumerations:** two lists of one enumeration join the kinds compared as values (`SideEqualities.plainKind`).

**Two types the query's text names** (a list of whole numbers under `Number` against Floats under `Number`): the
planner stands aside for what `Equalities.heldApart` answers (`Equalities.apartByTheText`).

**DuckDB runs no sub-query inside a list's function**, which refused every comparison that is a statement of its own
there (two tables, date lists held two ways, a side read whole). One fix in the dialect, for every kind
(`sql/dialect/SubqueriesOutOfLambdas`): a sub-query that reads nothing of the lambda's element is read once outside
it -- `list_transform([{s0: (sub-query)}], __held -> list_filter(xs, x -> ... __held.s0 ...))[1]`. The one
difference: it is evaluated once even over an empty list, so a comparison whose side raises is raised there too
(to record for the user).

**Known and left:** on a database that carries a list as JSON text, two lists of objects holding exact numbers at
two scales, compared where the sides read the row, are refused by name (they answered false); `indexOf` over Pairs
there still compares texts (the database follow-up's row D8). `removeDuplicates` and `isDistinct` over a keyed class
no longer ask the layout for an identity (they are by the keys). A single-object pick for a side bound once is a
sub-query with `LIMIT 1` (H2 2.5 has no `ANY_VALUE`).

## The grid, and objects inside containers (2026-11-28, about 16:00 to 18:00 UTC; the no-Bazel loop)

**The user's questions that made it:** "we should check Pairs with objects and Pairs with value+object mixed. And Maps
as well? That's only key equality or key and value match. ... Do we have a full matrix of types and container types
that we should check each combination?" There was none: the measure's rows had been added as problems were found.

**The grid** (`EqualityMeasure.grid`): 13 kinds of value (Integer, Decimal, Float, String, Boolean, an enumeration, a
day, a date-time, a year, a keyed object, an object with no key, a child under its parent's type, a Pair) in 8
containers (a Pair's first, a Pair's second, a Pair in a Pair, a map's value, a map's key, `list([...])`, a computed
list, a computed list of Pairs), each as two comparisons: two writings of one value (equal) and two values (not).
The containers that build one value are asked of the other comparing functions too. 350 more rows; the measure is
600 comparisons in 20 places on three databases.

**What its first run showed on DuckDB:** every plain kind right in every place in a Pair and in a list; the failures
were objects inside containers, and smaller items below.

**Objects inside containers, the root cause and the fix.** A carrier that holds an object in a slot had no layout:
`LayoutTypes.sqlTypeOf` handed a Pair, a list or a map to the layoutless mapping, which raised "no SQL type for Pure
class" at the object. So such a value could be no statement's answer and no assert's side, and where it was compared
as a value the database compared every field (a keyed object in a Pair was "not equal" to one with the same keys).
`LayoutTypes.sqlTypeOf` now builds the carrier's shape over each slot's own type, a class by its layout. With it:

| | Before | Now (DuckDB, SQLite; H2 where it holds no list) |
|---|---|---|
| `pair(^Q(id=1, note='a'), 1) == pair(^Q(id=1, note='b'), 1)` | false | true: the object by its keys |
| the same as an assert, either checker | an internal error | judged, the two checkers agree, one record |
| a Pair holding an object with no key | by every field, by luck right | by the object's identity (`SideEqualities.leaves`: a slot declared a model class with no key) |
| `indexOf` of a Pair holding an object | by every field | by the reduction (`InstanceEquality.claims`) |
| `list([^Q(...), ...]) == list([...])` | by every field | as its instances (`InstanceEquality.instancesOf`); never by a side's rows: a List is one value |
| two maps to objects | an internal error | as values, entries sorted by key, each object reduced (`InstanceEquality.sameMapsOfInstances`) |
| an object as a map's key | an internal error | refused by name |

**Maps** (the user's question): keys AND values must match; the order the entries were written in is no part of it.
Probed: a value differs, a key differs, one more entry: false; the other order: true; whole-number keys: fine.

**Also built here:** an assert's membership over sides declared the abstract `Date` is the product's own (two days,
or a day and a date-time: `SideEqualities.heldDateKind` reads the kind off the query's text or the column;
`VerdictQueries.heldAs` shows it). Two date-times under `Date` stay with the old member until their rows ride read
as instants. The database checker judges two sides of model classes declared of two classes
(`SideEqualities.instancesOfTwoClasses`); the host checker compares each such object by the class it actually is
(`HostJudgments.asEqualSees`). The lowering asks the door's table in one place (`Lowerer.productsOwn`; the ratchet's
pin 6 to 3).

**Found by the grid, open:**
- `list([1, 1])->in([list([1, 1])])` raises a data error on DuckDB (a list among lists); `assertEquals` of two
  `list(...)` values is unjudged by the database checker.
- A map whose keys are Decimals written at two scales: the host checker says "not equal" (the product refuses the
  pair by name).
- A year inside a Pair or a map: answered in some places only.
- Reading a list of a child and a parent as a RESULT fails in exec ("a struct cell of 7 attributes under a slot of 6
  fields": the plan types the list by its declared class).
- On SQLite, `indexOf` over Pairs of plain values still compares texts.

## One reduction for containers; the grid's second and third runs (2026-11-28, about 12:00 to 13:30 UTC by the machine's clock)

*(The earlier sections' clock times were written from memory of the day and run ahead of the machine's clock; the
order of the sections is the order of the work.)*

**A mistake, recorded:** a full Bazel round (guards, core's tests, PCT, both corpora) was started in the middle of the
work, on code the null checker had never seen (the no-Bazel loop compiles with plain javac). It failed at the build
on seven lines, ran no test, and removed a jar the no-Bazel loop compiles against. The user: "Why did you kick off
bazel". The rule kept since: the fast loop until the code is finished; then ONE full round, with the audit, CI and
the lanes beside it. A build with no tests (`bazel build //core:equality_measure`, one minute) restores the loop.

**The grid's second run** (after the layout fix): `==` right in queries for objects inside Pairs, map values and
`list(...)`; what stayed wrong was one cause in the product and three in the checkers.

**The product's cause, fixed: `lowering/ComparedBy`.** One recursion over a value's Pure type and the SQL type that
holds it: a plain value is itself; an object or a Pair is its leaves (`InstanceEquality.reduced`); a List is its
elements, each reduced; a map is its entries sorted by key, each value reduced (`SideEqualities.entriesOf`).
`==` of two single containers (`sameOnes`), of two lists of containers (`sameMany`), and `contains`, `in`,
`indexOf` over containers (`among`) read it. Before: a membership over maps compared them in the order their
entries were written (`[m1, m2]->contains(m)` with `m` written in another order: false), and one over maps or Lists
that hold objects compared every field of each object. The planner stands aside for any two single maps
(`SideEqualities.singleMaps`); what has no typed comparison (a map in a map, an object as a map's key, a date held
as its text, two shapes) is refused by name where it is lowered, never left to the database's own comparison. Two
maps whose Decimal values or keys are written at two scales, refused by name until now, are compared by value on
DuckDB; a database that carries composites as JSON text refuses them by name (`SameValuesForm
.refuseExactNumbersOfTwoScales`, now read for "not distinct" too and off how a value is built).

**The checkers:**
- The database checker judges an assert over maps and Lists by the product's comparison, sides bound once
  (`SideEqualities.boundContainers`); a pair the product refuses is "unjudged" with the product's reason.
- The host checker restricts each keyed object it meets inside a map or a List to its class's keys
  (`JudgmentFacts.classesHeld` lists the classes at planning; `HostJudgments.insideRestricted`).
- A side's one struct, list or map is picked by a sub-query with `LIMIT 1` (`SideEqualities.single`).

**Open, found by the grid and left:**
- the host checker: an assert of maps whose keys are Decimals at two scales (it compares the keys' texts); a
  membership over lists of `list(...)` of objects (the objects carry no class on its wire there); `assertContains`
  over a Pair holding an object with no key, or a child, where the answer is "not contained" (its wire carries no
  identity inside a Pair);
- the two checkers' failure RECORDS differ in text for a failing assert of two `list(...)` of objects (the verdicts
  agree);
- `in` over a written list holding ONE `list(...)` (a written list of one value is that value);
- a year inside a Pair or a map under the database checker (dates of several precisions: with the mixed lists);
- H2 holds no list: a `list(...)` or a map there is refused by name.

## The type grid, the fast run, and what they found (2026-11-28, afternoon)

**The user:** "Do we have this as a comprehensive grid? Like even just for every single-valued type/primitive not even
in containers ... in product and judges and for every compare? Like is that even guaranteed clean right now?" It was
not: the 73 single-valued rows were picked by hand. And: "Can we build a super fast one that runs in seconds against
duckdb?"

**Built (`EqualityMeasure.types`):** the nine plain kinds (Integer, Decimal, Float, String, Boolean, an enumeration,
a day, a date-time, a year), every ordered pair, from five sources (written; computed; typed `Number`, `Date`,
`Any`), with the answer the rule gives; and ORDERING, as comparisons of an ordering's answer with a written Boolean
so every place asks it (`<`, `<=`, `>`, `>=`, `max`, `sort` for each kind that has an order; a whole number against a
Decimal by value; two kinds with no order a compile error in every place, expectation `C`). The comparing-function
places gained `removeDuplicates`, `isDistinct`, `hasSameElements` and `assertSameElements`. The measure is 1,400
comparisons.

**The fast run:** `-Dmeasure.backends=duckdb -Dmeasure.threads=4 -Dmeasure.reuse=true` (through the no-Bazel loop:
`fast2.sh <tree> --jvm_flag=-D... --positions <dir>`): one database, four workers, each keeping ONE session for its
storeless runs. 24,000 queries in about 45 seconds, the same answers line for line as the run that opens a database
per query (which took 142 seconds: sampled, the workers stood in DuckDB's start-up). A full run of the 600
comparisons before the type grid on three databases was about 4.5 minutes (the "25 minutes" said earlier in the day
was no measurement).

**What the type grid found on DuckDB:**
- **Fixed:** an ordering's answer sought in a list (`(1.0D < 1.5D)->in([true])`) was a database error on every
  database: `1.0 < 1.5 IN (TRUE)` is `1.0 < (1.5 IN (TRUE))`. A comparison that is the operand of `IN`,
  `IS [NOT] NULL` or `IS [NOT] DISTINCT FROM` is parenthesized (`AnsiSqlRenderer.PREDICATE_OPERAND`). All 196
  ordering comparisons are right in every place.
- **Fixed:** `removeDuplicates`, `distinct` and `isDistinct` over date-times carried as their written texts go by
  their instants (`Equalities.dateTimesByInstant`).
- **Open, the deduplications do not hold to the equality rule:** a whole number and a Decimal of one value are
  "distinct" (`[1, 1.0D]->isDistinct()`); a whole number and a Float under `Number` are one after
  `removeDuplicates`; a day and a date-time are "not distinct"; two kinds in one list: `isDistinct` refused by name.
- **Open, values typed `Any`:** a whole number against a Decimal of one value is "not equal" in `contains` (one
  direction), `removeDuplicates`, `isDistinct`, `hasSameElements` and in both checkers; `==` is right.
- **Open, years:** a computed year against a date-time is a database error; a written list of a built date-time and
  a written one cannot be built on DuckDB.
- **For the user:** a year, or a value typed `Number`, against a kind it can never be (`1 == %2020`,
  `1->cast(@Number) == 'a'`) answers false, where a day against a whole number is a compile error.
- The checkers leave about 110 of these comparisons unjudged or refused (typed `Any`, typed `Date`).

Most of the open items are the family the user put last (several types in one list, a type known only when the query
runs): with the mixed lists, after the step 7 research.

## Everything that is not a mixed list (2026-11-28, afternoon)

**The user:** "Let's fix everything that is not mixed list? Do we have similar thing for objects and tables too in
fast version? Should we build that up more. What are we missing?"

**The grid grew** to 1,596 comparisons (60 seconds on DuckDB): objects kind by kind (`EqualityMeasure.objects`: keyed,
keyless, a child under its parent's type, a key that is an object, a key of many values, `eq`), tables
(`tables`: each kind of cell, an empty cell, one more row, rows in another order, a row twice, a column's name, a
column of another type, `hasSameElements`), and every kind with no value on a side (`empties`, after the
single-valued rows: nothing is in a list, an empty needle included).

**Fixed, each found by the grid and confirmed by a re-run:**

| What | Before | Now |
|---|---|---|
| A table's whole-number column against a Float's or a String's of the same name | false when the query ran | a compile error, as the two values are anywhere (`EqualityClasses.differing`, the table arm) |
| `removeDuplicates`, `distinct`, `isDistinct` over maps, and over Lists or maps that hold objects | by the order a map's entries were written in; an object by every field | by the one reduction (`ComparedBy.withoutDuplicates`) |
| `hasSameElements` over lists of maps, or of Lists that hold objects | refused by name | the "same values" instruction in any order over the reduced lists (`ComparedBy.sameMany`); the planner stands aside |
| A written list of a date-time built to the hour and a written one | a database error on DuckDB wherever it stood | one list of written texts, compared by their instants (`LiteralSpelling.dateTimesInOneCarrier`); beside a COMPUTED date-time it is refused by name |
| A date-time or a day against a year, computed, under `Date`, in a list, inside a function | a database error ("invalid timestamp field format") | false, both sides evaluated (`Equalities.equal` skips the instant reading where the text says two kinds; `MixedEncoding.kindThroughUpcasts` reads a cast to the same type through; `EqualityClasses.aPartialDateAgainstAFullOne` at the call) |
| Two kinds each given as `Any` to a function over one type variable | that call's compile error (literals), or refused by this morning's family rule (computed) | compared when the query runs: false (the user's ruling, B4). The family rule reads the types the caller DECLARED (`LiteCrossTypeRule.atTheCall`); the caller's upcast over a written value is kept into the function (`UserCallInliner.givenAsAny`) |
| A date-precision question over the abstract `Date` | an internal error | refused by name |

**The checkers:**

| What | Before | Now |
|---|---|---|
| Host: a map whose keys are Decimals written at two scales | "not equal" (the keys' texts were compared) | by value; planning says the keys are exact numbers (`SideFacts.exactKeys`), the host compares each by its number and still writes it as its text (`HostJudgments.ExactKey`) |
| Host: `assertSameElements` over Lists (`list([1, 1])`) | "unjudged: sort over ArrayList" | matched in any order, as maps and instances are (`Equality.sameElements`) |
| Database: `assertSameElements` over lists of maps or of Lists that hold objects | unjudged | the product's `hasSameElements` of the two, each side bound once |

**Later the same afternoon, from the three-database run** (1,596 comparisons on H2, DuckDB and SQLite in two and a
half minutes with four workers):
- Both checkers refuse a map KEYED BY OBJECTS by name, as the product does (`JudgmentFacts.refuseObjectKeys`): the
  host had compared the keys' texts and called two such maps different.
- H2 refuses a list's and a map's TYPE and the map functions by name (`H2.arrayTypeName`, `mapTypeName`, the
  `MAP_*` arms): a checker's statement had cast a side's absent value to `BIGINT[]` or called `map_from_entries`,
  and the run was H2's own syntax error -- about 120 of the grid's rows on H2.
- A null check with no Bazel (`na.sh` in the session's scratchpad: plain javac with Error Prone's NullAway and the
  build's flags) reads the changed files; it cannot see the annotations of classes it reads from jars, so only its
  reports of other kinds are signal. One was taken (`EqualityClasses.family`).

**Open, not mixed lists:**
- SQLITE, date-times written at two precisions (`%2020-01-01T10:00:00.000 == %2020-01-01T10:00:00`): false, in the
  product and both checkers, wherever a date-time stands (about 40 rows). SQLite holds a date-time as its text and
  the two texts differ. Older than part 2. Reading every date-time as an instant there is a long expression per
  value; writing the literals in one form changes what a literal matches in a table. Left for a session with
  SQLite's own lane beside it.
- SQLite: two 38-digit Decimals that differ are "equal" (its numbers are doubles); `removeDuplicates` over Pairs
  that hold an Integer and a Decimal of one value keeps both.
- The host checker cannot read a list that holds a child and a parent object (the list's layout is the parent's,
  the database's value has the child's extra field): an internal error from `exec.JdbcDecode`. A layout question,
  not an equality one; two grid rows.
- The database checker leaves unjudged: a membership under the abstract `Date`, and objects whose key holds many
  values (the product answers both).
- A table passed to a function over one type variable is a type-inference refusal (a table is no `T[*]`).
- A date-time held by the database against a date typed `Date` whose kind the text does not name (a computed year)
  is still read as an instant.
- **For the user: two tables whose columns are written in another order** answer false everywhere today (the
  product and both checkers; `SideEqualities.columnsDiffer` is by position). This record's design line says "a row
  compared by its columns matched by name"; the checker's comment cites the ruling of 2026-11-03 for "in order". The
  grid's expectation is `?` until the user rules.
- Nothing here has run under the full build (the null checker included), the guards, core's tests, PCT or the
  corpora: the one full round is owed, on the user's word.

**Measured at the end of the afternoon** (1,584 comparisons with an expectation; "clean" is right in every place it
is asked, "refused" is a refusal by name in some place and right in the others):

| | clean | refused somewhere | fails somewhere | wrong somewhere |
|---|---|---|---|---|
| Product, DuckDB, at noon | 1,073 | 443 | 51 | 47 |
| Product, DuckDB, now | 1,111 | 443 | 16 | 14 |
| Checkers, DuckDB, at noon | 1,379 | 178 | 37 | 20 |
| Checkers, DuckDB, now | 1,425 | 151 | 2 | 6 |
| Product, H2, now | 1,079 | 492 | 9 | 4 |
| Checkers, H2, now | 1,011 | 564 | 4 | 5 |
| Product, SQLite, now | 971 | 548 | 9 | 56 |
| Checkers, SQLite, now | 1,302 | 251 | 8 | 23 |

(Noon's "wrong" and "fails" counted 30 rows that were the measure's own mistake: the empty-side rows asked of `in`
and `contains`.) On DuckDB every product row still wrong or failing is a deduplication or a membership over TWO
KINDS in one list, or two exact numbers typed `Any` -- the family left for last -- and three rows that pass a table
to a function over one type variable. The whole of core compiles under the null checker run without Bazel (1,232
files, no report).

## Before the one full round (2026-11-28, evening)

**The user:** SQLite's date-times "later". Of two tables whose columns are written in another order: "what do
people usually expect?" -- told: order matters by default and ignoring it is an opt-in (SQL's set operations match
by position, `UNION BY NAME` is the opt-in; pandas' and Polars' frame equality is false for another column order,
their test helpers have a flag to ignore it; from memory of those tools, not re-read; legend-pure's own answer not
read). The author's earlier recommendation ("equal, matched by name") is withdrawn: today's answer stays, no code
changed, the grid's row stays `?` until the user says otherwise. And: "Yes go for bazel but should we fix all the
non-mixed list stuff outstanding first?" -- yes: the fast loop compiles against the jars a Bazel run rebuilds, so
nothing can be built beside the round.

**The grid grew again** (1,660 comparisons): every ordered pair of the store's six column kinds (a whole number
against a Decimal by value; any other two a compile error where written, and inside a function of `Any` equal only
where both hold nothing), memberships of a column in a written list, and empty containers (a List or a map that
holds nothing; a computed list of no object, map, Pair or List under `==`, `isDistinct`, `removeDuplicates`,
`hasSameElements`). All of the store's new rows and the product's empty-container rows were right as built.

**Fixed from it:**
- The database checker failed `assertEquals(list([]), list([]))` with an internal error ("a failed typed row's
  verdict is false, not null"): a written `list([])` is no value, and the two bound sides were compared by a plain
  `=`. Its container sides are shown to the product as holding at most one, as its plain sides are.
- The database checker judges a membership of date-times typed the abstract `Date` (it left it unjudged).

**Left, and why:**
- **A list that holds a child and a parent object** read by the host checker (an internal error in
  `exec.JdbcDecode`): the list is declared the parent's class and built with the child's extra field, so its
  declared layout and its value disagree. It is a list that holds two KINDS of thing -- the question the mixed
  lists ask of a list's carrier, for classes -- and goes with them.
- **Objects read from a database table** (the user, the same evening: "Why don't values and objects from database
  work?"). VALUES do: every pair of column kinds, a column in a list, and whole sides read through a class
  (`t::R.all()->sortBy(...)->map(r | $r.id) == [1, 2, 3]`, `contains`, `hasSameElements`, two projected tables) are
  planned by the product and judged by both checkers; what refused them was the measure's own road, which asks a
  bare value as a test body's last line, and the test planner admits no such line through a class's extent
  (`testplan.BodyClass`, "a value through a user class's extent"). The author had read that refusal as the
  product's. OBJECTS do not, and it is no part of what part 2 built: an object read whole from a store travels as
  the JSON of its mapped columns and carries NO identity (`docs/OBJECT_IDENTITY_2026_10_20.md`, section 3, case 2:
  "a later phase, measured against the engine first" -- legend-engine gives each row's object the mapping's primary
  key). Measured on DuckDB, 2026-11-28: `==` of two sorted lists of them, `hasSameElements` and `removeDuplicates`
  answer, by the text of every mapped column (not by keys, not by identity); `contains` is a database error
  (`list_contains(VARCHAR, VARCHAR)`); two single objects (`...->toOne() == ...->toOne()`) are refused with the
  message for an unordered list; `$r == $r` inside a filter is refused ("object-space use of the instance
  variable"); the database checker leaves every such assert unjudged ("keyless-instance"), the host compares every
  field. Its own piece: the identity of a row's object (the primary key), upstream's answers run first.
- The database checker leaves objects whose key holds many values unjudged (the host and the product answer).
- On a failing `assertEquals(list([]), list([1]))` the two checkers' records write the actual side differently
  (`[[1]]` and `[1]`); the verdicts agree.
- A date-time the database holds against a date typed `Date` whose kind the text does not name is still read as an
  instant (a year built by `date(2020)` is caught by its constructor; one from another computation is not).
