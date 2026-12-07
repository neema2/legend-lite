# Landing train 1: independent audit, head 98e3acafeb (base main 2a35b99442)

Scope: the backfill build (112294a9, f1a4c5df included), the placement pass (79fbaae7, the commits after d00e9322
included), g2-deletes (be0e615e, items 1, 3 and 5), and the integrator's merge commits (c1eaec6b7b, 3408d109f6,
96793a6fcb, a34bc31757, 71e596c89d). I read the code only. I ran no Bazel, edited nothing, committed nothing.
"CONFIRMED" means traced through the head code and main's code; nothing was run.

## Blockers

### B1. (f), and (a) against the build's own stated answer: at legend-engine's door, outside a store query, an Integer literal against a computed Decimal now matches by value under `in`, `contains`, `indexOf` and `eq`. It used to match by type. CONFIRMED by trace.

**Where:**
- `core/src/main/java/com/legend/compiler/spec/edition/OutsideAStoreQuery.java:86-95`. The `byType` test and
  `eqOfTwoExactTypes` decide this.
- `core/src/main/java/com/legend/compiler/spec/typed/ExactTypes.java:34-55`. `ofTwoExactTypes` carries the literal
  exception: `readsAsDecimal(whole, decimal) = whole instanceof TypedCInteger && !written(decimal)`.

**Scenario:** legend-engine's door, code placed outside any store query.
- Examples: `[1D, 2D]->filter(x|$x > 0D)->contains(1)`, `1->in(<that list>)`, `<that list>->indexOf(1)`, and
  `eq(1, <a computed Decimal[1]>)`.
- On head the Integer side is a `TypedCInteger`, and the Decimal side is not written literals. So:
  1. `readsAsDecimal` is true.
  2. `ofTwoExactTypes` is false.
  3. `EqualityClasses.neverEqual(Integer, Decimal)` is empty, because they are one family.
  4. The call becomes its `...AsWritten` twin, which is the database's `IN`, `=` or index.
- Answers on head: true, true, 0, true.
- On main (`OutsideAStoreQuery.acrossTypesAsPure` at 2a35b99442:57-67), `EqualityClasses.crossing` named
  Integer/Decimal. `PureCrossTypes.answer` (head `edge/PureCrossTypes.java:105-107`, unchanged) then answered:
  - MEMBERSHIP false;
  - INDEX -1;
  - EQUALITY with a never-empty side false.
- So each answer moves false/-1 -> true/index.
- The same values written as literals (`1->in([1D, 2D])`) still answer false, so the answer depends on how the list was
  written.

**Why it holds the landing:**
- The listed moves at legend-engine's door are `1 == 1D` and the raising `at(5)` side. This move is not listed.
- It contradicts the build's own record and javadoc:
  - `OutsideAStoreQuery.java:63-67`: "in, contains and indexOf find nothing, as both upstreams answer".
  - placement BUILD.md, the engine runner's table: "Lite matches it on all four".
- legend-engine's own Java answers `in`, `contains` and `indexOf` by type whatever the list's spelling.
- S460 rules `eq(1, 1D)` false at this door.
- The literal exception was written for lite's `eq` against a column (`eq($x.salary, 50000)`). The move of
  `ofTwoExactTypes` into `ExactTypes` for option 2 carried it into membership and index at a compatibility door.

**Smallest fix:** choose one.
- (i) Ask the by-type question at this door without the literal exception. Read held types only: a
  `ExactTypes.ofTwoExactTypesHeld(l, r)`, or a flagless variant of `ofTwoExactTypes` that skips `readsAsDecimal`, used
  at `OutsideAStoreQuery.java:89-90` alone. A literal list and a computed list then answer alike, as legend-engine does.
- (ii) Keep the code. List the move and post it to the user (expression, legend-engine's answer, lite's answer). Correct
  the javadoc at `OutsideAStoreQuery.java:63-67` and the record's "matches it on all four".

Option (i) is a few lines plus a test with a computed Decimal list at legend-engine's door (`in`, `contains`,
`indexOf`, `eq`).

### B2. (f): option 2 also moves two crossings that main left to the database: containers whose inner types are never equal, and never-equal sides that may both be empty. At legend-pure's door as well, which the record says "nothing moves". PLAUSIBLE: main's database answer was not run.

**Where:** `core/src/main/java/com/legend/compiler/spec/edition/OutsideAStoreQuery.java:91-98`. When
`EqualityClasses.neverEqual` is non-empty, the call is answered `answeredNeverEqual()`. `neverEqual` reads inside a
pair, a list and a map (`EqualityClasses.java:223`, and its `differing`). The lowering is `Lowerer.java:4040-4059`:
- false where a side holds a value;
- true only where both sides are empty.

**Scenarios:** code placed outside any store query.
- (a) `pair(1, 'a') == pair(1.0, 'a')`, and the same over lists and maps.
- (b) `Integer[0..1] == Float[0..1]` with values `1` and `1.0`, e.g. `[1]->first() == [1.0]->first()`. Also String
  against number sides that may be empty.
- On main, `PureCrossTypes.answer` (head lines 97-101 and 105, unchanged) returned the call as written for both:
  - (a) by `insideAContainer`, whose comment reads "what legend-pure answers for these was not read, so the
    comparison stays the database's";
  - (b) by `neverEmpty` false.
- So main gave the database's `=`. For (b) that is `1 = 1.0`, which is true on DuckDB and H2.
- On head both are false (or true where both are empty).
- This holds at legend-engine's door outside a store query, and at legend-pure's door. A legend-pure door body with no
  store read is placed outside (`UserCallInliner.stampOutside`, `ClassSources.outsideStore`), and its typer
  (`PureCrossTypes.inBody`) leaves these two kinds as the `...AsWritten` call, which option 2 now answers.

**Why it holds the landing:**
- Both are moved answers that are not listed.
- (b) at legend-engine's door is the Integer/Float case the plan of record's item 28 leaves to the user:
  legend-engine's Java `1 == 1.0` is true. The literal form was already false on main. The maybe-empty form now moves
  from true to false without the user's word.
- These moves go toward Pure at legend-pure's door, but they still have to be listed and posted.

**Smallest fix:**
- Run the two scenarios at both doors on 2a35b99442 and on head (`PureMeaningEngineTest` or `UpstreamTiesTest` style,
  one test each).
- If they move, list them with the train's moved answers and post them (legend-pure's door: toward Pure;
  legend-engine's door (b): item 28's case).
- Correct placement BUILD.md's "legend-pure's door: nothing moves".
- If the user wants no move, do not answer containers and maybe-empty sides here. That restores main's
  `insideAContainer` / `neverEmpty` split.

## Checked, no blocker

- **g2-deletes, item 1:** `ErrorRecord$Words` is replaced by `ErrorRecord.wrapped(String)`, and
  `PureMessages.compile` words through `record.wrapped(switch (record.code()) {...})`. Same text for every code.
- **g2-deletes, item 3:** `Routes#rawPath` is deleted, and `answer(method, URI, body)` is used instead. The store route
  reads `uri.getRawPath()`; the others read `getPath()`, as before. Equivalent.
- **g2-deletes, item 5:** `OrderedAsserts$AtAssert` is replaced by `found(n, lets)` / `record Found(call, fn, side,
  lets)`. `UpstreamTestBodies` rewrites by identity (`IdentityHashMap`, `replaced` via `mapChildren`). The same asserts
  are found and replaced.
  - Pins match the ruling: CONTRACT_MEMBERS 1392 -> 1396 (+4 ruled, after the deletions' shrinks), TEST_ONLY_DOORS
    255 -> 259, READ_API +2 (`Found#call`, `Found#lets`).
- **Backfill (f1a4c5df):**
  - `JoinChecker.unnamedKept` refuses an operand whose dynamic columns the output does not hold. It covers every join
    form and `AsOfJoinChecker`, which matches the listed "4 forms plus a grid".
  - The pivot `toJSON` and key-value JSON refusals are by name.
  - The judge is derived once (`PlanningOptions#judge`/`planned`, a nullable judge asked for), and HarnessDoor's
    judge field is deleted. Each door's judge is the same as before (LITE BOTH, PURE and ENGINE HOST).
- **Placement pass:**
  - `EditionPass.settle` runs once at the end of `StoreResolver.resolve`, kept lets included. `Venue.assertPlaced`
    throws on an undecided call. No edition is read after the type-checker (`NoEditionAfterTheTypeCheckerTest`,
    `RULED` empty).
  - `NoValueOfTheCores.refused` is moved verbatim.
  - No new hook, flag or outside call site found. OneSeam CrossTypeRule 10 -> 9, EditionRows 26 -> 25, Routes 3 -> 2.
    The scoreboard totals all go down.
- **Merges:**
  - c1eaec6b7b's remerge-diff resolves HarnessDoor, EngineProjectAudience, ExecuteOptions, PlanningOptions and
    PlanAllocations as its message says: main's PlanStyle deletion plus the backfill's derived judge. `withJudges`
    keeps the backfill's (no single-judge overwrite); `judge()` derives the same answer. No lost intent found.
  - The other four merges touch pins and notes only.
- **Guards:** every pin change is down or carries a ruling, with one exception, OpenClassMembersTest (follow-up 5).
  - Down: JavaEval BodyPlanner 288 -> 283, FramePlanner 162 -> 153, BodyDriver 489 -> 488.
  - OneEqualityLedger CLEAN +`ExactTypes`: the code moved from `EqSame` and `EqForm`, which were CLEAN already.
  - EditionReadsLedger now counts THE_PASS's reads, which is stricter.

## Follow-ups (do not hold the landing)

1. **legend-pure's `in` and `contains` (Integer against Decimal) answers.** Under the user's "Legend-pure we should
   only care about compiled", compiled legend-pure answers `in` and `contains` of an Integer against a Decimal true:
   they are defined by `==`, and `CompiledSupport.eq(Number, Number)` compares `toString()`. Lite answers false
   (unchanged from main), and the javadoc and record say legend-pure agrees. That is an unrecorded departure; one line
   to the user. Compiled `indexOf` was not read.
2. **Stale citation in S462.** `docs/SEMANTICS_REGISTER.md` S462 cites `OutsideAStoreQuery.acrossTypesAsPure`, which
   is deleted. S460 should name `ExactTypes.ofTwoExactTypes` beside `lowering.EqSame.eq`.
3. **Stale javadoc in `OrderedAsserts.refusePositionReads`.** It still links `{@link #rewrite}`, which item 5 deleted.
4. **`ExactTypes.written` and `eq`.** `written` now accepts a non-empty collection of Decimal literals. Its javadoc
   says `eq`'s sides are single values. If `eq(1, [1D])` types (a `[1]` collection), lite's own `eq` answer moves.
   Probe it once.
5. **OpenClassMembersTest floor `reads > 10` -> `> 8`.** It is dated and follows a deletion, and the rows stay exact.
   It rests on "the orchestrator's word, the user told", not on a user ruling. Confirm that the user saw it.
6. **OneEqualityLedger coverage.** The comparison decisions in `OutsideAStoreQuery.asLitesComparison` (never equal,
   by-type) are equality code that `OneEqualityLedger` does not count. Consider adding the class.
7. **Roads that skip the resolver.** `Venue.assertPlaced` guards the lowering on every road through
   `StoreResolver.resolve`. `resolveNested` skips the pass on purpose. Name every road that lowers without
   `resolve` in `NoDefaultPlacementTest`, so one added later is caught.

VERDICT: land after fixing 2 blockers
