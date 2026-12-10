# The equality rule: strict typing

*Moved word for word from `AGENTS.md` on 2026-12-09 (its lines 383-508 at `ca100650`), when AGENTS.md became a
short briefing and the rulings their own files (the user, 2026-12-09: "What's the right expert industry practice",
then "Yes"). `AGENTS.md` states the rule in brief and links here; this file is the ruling as made. A later ruling is
added below as a dated "Amended" section, or as a new file that names this one.*

**The equality rule — strict typing (ruled by the user, 2026-11-24: "Love it";
`docs/records/compat-stage-b-plan-2026-11-24.md`) `[CONVENTION until B3 step 3]`.**
Two values are equal only when they have the same type and the same value; a
value is what it denotes, not how it was written. Decided as a tenet, never by
matching upstream's answers (the user: "We just should decide our tenets").
- **Different types never compare.** Where the types are known when the query is
  compiled (literals, columns, parameters, computed expressions), comparing two
  different types is a compile error naming the fix: an exact number and a Float
  (below); a day and a date-time; an enumeration and a String; two unrelated
  classes. `==`, `!=`, `in`, `contains`, `indexOf`, the deduplications, joins and
  ordering (`<`, `max`, `min`, `sort`) all hold to it.
- **Numbers are of two families** (the user, 2026-11-27: "Yes I like the rule, keep
  ordering strict"; the rule is the user's own, "exact with exact (int and decimal
  when fits) vs approx (float) only and let untyped literals only when lossless"):
  exact (Integer, Decimal) and approximate (Float). Within a family a comparison is
  by value: `1 == 1D` is true, `2 < 2.5D` is true. Across the two the writer
  converts: an exact number against a Float is the compile error above, ordering
  included, and at run time the two are never equal. In a mixed list an Integer and
  a Decimal of one value are one element (a duplicate, a member, the same position);
  a sort places a tie of value by family, an exact number before a Float, and two
  equal exact numbers keep the order they were written in. Until this ruling
  Integer, Float and Decimal were three types never equal (2026-11-24).
- **A type only a column gives** (the user, 2026-11-27: "great do it"; for dates,
  "You can do the error way if it's only for lite mode"): a property declared
  `Number`, `Any` or the abstract `Date` takes the type its column holds once the
  query is planned. Two that can never be equal there (an exact number's column
  against a Float's, a day's against a date-time's) are refused where the query is
  planned, in lite's mode alone (`lowering.HeldKinds`), for "the same" and for an
  ordering alike (the user, 2026-11-27: "We don't really want date vs datetime to
  work for greater than/less than vs not for equal"). Only a comparison the
  query's author wrote: one in a function's body is the function's.
  A written number literal still adapts; a written day does not read as a
  date-time (a day is no instant).
- **Inside a function whose types the caller gives** (the user, 2026-11-27: "the
  split with compile error when we know"): a parameter declared `Any`, `Number` or
  the abstract `Date` is compared when the query runs; a comparison between the
  caller's own columns or a type variable's values is that call's compile error
  where the two types differ, naming the function.
- **Two tables** (the user, 2026-11-27, to "should we be strict with 2 table equals and have a separate operator
  or function for multiset compare?": "Yeah or ~= if want to be cute, or setCompare()"): `==` compares two tables'
  columns by name and their rows IN ORDER; a side whose order the query does not define is a compile error naming
  the fixes. `hasSameElements(a, b)` (lite's own function, register S430) compares two lists or two tables in any
  order, duplicates counted. One operator, one meaning. A list whose order the query does not define is refused
  under `==` the same way.
- **Wherever it stands** (the user, 2026-11-27: "why cant we do the work we promised to get to one equality?"): a
  comparison of two whole sides (computed lists, maps, tables) answers the same as a query's last statement, as an
  `if`'s condition, under `&&`, `||` or `!`, and in a test's `assert(...)`: one statement plans it
  (`planner.RootComparison`). Only a comparison whose sides read the row it stands in is still the database's own.
- **An empty side** (the user, 2026-11-27: "Yes do the empty side fix"; the closing batch's rule after its two
  reviews): `$x.nick == 'a'` where `nick` holds no value is false, and two empty sides are equal, as Pure says,
  wherever the comparison stands. Where it is a POSITIVE condition (a filter's, a join's, an `if`'s, and `&&`, `||`
  beneath them) the database's "no value" already is that answer and the statement is as written
  (`Lowerer.asCondition`); everywhere else -- a kept value, an operand, a window's or an aggregate's input, anything
  under `!` or a `forAll` -- the equality answers for its empty side where it is written (`Lowerer.written`,
  `lowering.Equalities.emptySidesAsPure`). On lite's route and at legend-pure's door; legend-engine's door answers
  as legend-engine does, by where the comparison runs (legend-engine's equality is a function of its own,
  `Pure.Lite.EQUAL_AS_WRITTEN_IN_PLACE`: outside any store query the planner makes it legend-pure's, worked out from
  the program's shape (`compiler.spec.edition.OutsideAStoreQuery`), and one that reaches `Lowerer.written` is inside
  a store query by construction. The one-edition program's P6 and L4, 2026-12-02, amended under the plan of record's
  item 22 (4): until then read with a stamp on the call; before step 6B's slice 7, 2026-11-28, the lowering asked
  the door's table).
- **`eq`** (the user, 2026-11-29, to the two answers put that day: "Yes to all decision"): `eq` is the same type
  and the same value, as legend-pure defines it -- `eq(1, 1D)` is false where `1 == 1D` is true -- and an object's
  identity (two instances written apart are never `eq`, whatever their keys). Two Pairs or Lists built apart,
  never `eq` in legend-pure, are compared by their values in lite, which holds no identity for a written value
  (register S436). A whole-number literal against a Decimal value still reads as a Decimal (`lowering.EqSame.eq`).
- **NOT ONE EQUALITY YET, and how it is measured** (the user, 2026-11-28: "Each time I ask the bad code somehow
  keeps going up ... How do we make this actually real one equality for real?"): the code that compares two values
  was 12,556 lines before step 6B and 13,470 when its slices 1 to 6 landed; the answers converged, the code did
  not. The finish line is numbers, in `docs/records/edition-homework/step-6b/ONE-EQUALITY-FINISH-LINE.md`, and
  `OneEqualityLedgerTest` holds them: the comparison code only shrinks; its pins move up on the user's own word
  alone, never by a dated note; a step is done when its deletion is done and its independent audit is in; every
  report leads with the ledger.
- **Two codes still, until step 6B** (the architecture audit of step 6's closing batch, 2026-11-27; the user:
  "let's do A and then fast follow with B"): two WHOLE sides are compared by one code wherever they stand
  (`planner.RootComparison` over `lowering.SideEqualities`, which the test checkers call too); two SINGLE values
  where they stand are lowered by another (`lowering.Equalities`). They hold the same rules and are meant to
  agree; where they are known not to is listed in
  `docs/records/edition-homework/step-6-closing-batch-2026-11-27.md`. Do not describe the product as having one
  comparison code until 6B lands, and do not add a third.
- **An assert is the comparison it means** (the user, 2026-11-26: "yes compile
  error"): on lite's own door an assert of two written types is refused when the
  body is compiled.
- **A test's verdict is the product's own answer** (the user, 2026-11-29: "the tests actually reflect and TEST
  what the product/platform actually does not its own implementation of what the product does (except the java
  host which is exactly explicitly that carved out exception as a check on the product)"): under the database
  checker an assert is the Pure condition it means (`compiler.spec.AssertConditions`), lowered by the product
  (`planner.SidePlanner.over`, `overSides`) or planned as a side whose one Boolean the checker reads; the
  checker builds the failure's record and decides nothing. A move that exposes a wrong answer or an error on a
  database with lists is a product bug, fixed in the product; a refusal that is H2's own (no list functions) is
  accepted and recorded, and the Java host judges there (the user, the same day). Every assert is moved: two
  tables take the product's own table comparison (the one `==` of two tables takes), `assertEqWithinTolerance`
  and `assertTdsEquivalent` are the conditions legend-pure defines with no kind cast (`abs($e - $a) - abs($t) <= 0`;
  the user, "Go"), and `assertError`'s match of what was raised is the product's `==`. Guard:
  `OneEqualityGuardTest.theTestCheckerComparesNothingOfItsOwn_onlyTheNamedMethodsWriteAComparison`; the list is
  section 6 of `docs/records/edition-homework/step-6b/ONE-EQUALITY-BURNDOWN.md`.
- **A number literal reads as the type of the value it is written against** (the
  user, 2026-11-26: "okay for float/decimal literal compare"): `$x.qty > 0` over a
  Float is `> 0.0`, `$x.salary < 50000` over a Decimal is `< 50000D`, when the
  literal is exact in that type. Still a compile error: two literals (`1 == 1.0`),
  two values, a literal that is not exact there (`1.5` against an Integer), a
  Decimal literal (`1.5D`: its suffix states its type). The literal is read by its
  written digits; nothing is computed from a row (`compiler.spec.NumberLiterals`).
- **Inside functions and mapping code too** (the edition program's step 4,
  2026-11-26): a function's, a derived property's, a constraint's and a mapping's
  Pure hold to the same rule, the error raised when the body is compiled. A
  function whose body is typed into each call (generic over a relation's columns,
  or taking a table with no declared columns) is held to it at the call (below,
  since the edition program's step 6).
- **Types known only at run time** (`Any`, `Number`, the abstract `Date`, a generic
  position) carry their type beside the value; equal means the same type and the
  same value, and a mixed list orders by value, then by type.
- **Within one type, the value, not its spelling:** a Decimal by its number (S139),
  a date-time by its instant (S399).
- **Classes:** the run-time class is part of the value — the same class, then the
  keys of a keyed class or the identity of a keyless one.
- **Arithmetic keeps its typed promotion** (`1 + 1.5` is a Float): computing is not
  comparing.
- **Upstream's looseness lives at the doors:** legend-pure's door rewrites a
  cross-type `==` to `false`, legend-engine's to the database's comparison inside a store query and to legend-pure's
  answer outside one, where legend-engine's own Java runs it (the one-edition program's item 14: outside a store
  legend-engine means Pure, its Java agreeing with legend-pure's but in the registered places, S456 to S460; L4,
  2026-12-03, amended under the plan of record's item 22 (4): until then the database's comparison wherever it stood).
  One case found since is the user's to rule (that plan's item 28): an Integer and a Float of one value each, which
  legend-engine's Java compares as Java primitives, `1 == 1.0` true, where legend-pure and lite answer false.
