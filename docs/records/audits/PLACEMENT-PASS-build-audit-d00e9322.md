# The placement-pass build (claude/build-placement-pass-f4703r): build audit at d00e9322

Filed verbatim (2026-12-07 ~05:25Z). An independent audit agent, at xhigh effort, was given the branch, the user's
rulings and the rules, not the author's conclusion. It read the code and traced it by hand; it ran nothing.

**Audit of claude/build-placement-pass-f4703r (d00e9322, 16 commits on 836bd31e).** Code read and traced by hand; no
Bazel, no tests run. Worktree used at /tmp/claude-0/s/840299938062/scratchpad/wt2 and removed (`wt` already existed at
another commit and was left alone).

## BLOCKERS

**1. Two membership rewrites drop the outside mark, so a call legend-engine's door should answer Pure's way gets the
database's answer** (`resolver/Substitution.java:1111` in-subquery, `:2876` `rewriteMembershipExists`).
- How the mark is set: model-to-model transforms are marked outside before substitution (`ClassSources.java:245-247`,
  `:824`).
- What goes wrong: Substitution rewrites a marked membership over a to-many navigation into an EXISTS, minting the
  equality with `mintedInside(eqCalleeOf(membership))`; the membership call goes away, taking its mark and recorded
  types with it. The membership is still the in-place one, `containsAsWrittenInPlace`, whose equality is
  `equalAsWrittenInPlace` (`Comparisons.equalityOf:205`). The pass sees that equality unmarked, treats it as inside a
  store query, and keeps the database's comparison.
- On main, `outsideStore` had already rewritten the membership to `containsAsWritten`, so the EXISTS took
  `equalAsWritten`, and a membership across types was already `false`.
- Scenario (legend-engine door): mapping `Target: Pure { ~src Person  atOne: $src.firms.id->contains(1.0) }` over
  relational Person→Firm (to-many), then graph-fetch `atOne`. Main: false. Branch: `EXISTS(... ID = 1.0)`, true for
  firm 1. Also, `LEGACY_SQL_NULL_UNSAFE_EQUALS` now applies to this model-to-model code.
- `:597` (tdsContains) does the same rewrite and carries the mark with `.placedAs(call)`; these two sites need the same.
  The record's "inside the EXISTS by construction" confuses where the SQL sits with where the code runs.
- `NoDefaultPlacementTest` cannot see this, because `mintedInside` is allowed everywhere.

## SHOULD-FIX

**2. Let values kept for later reads skip the pass.** `UserCallInliner.java:484/489` puts the marked let values into
`queryLets`; `ProductStatements.seeded` (`:404-411`) adds them as seed statements after the pass. `SeedableLets.java:37-51`
test-lowers each seed; the new escape check throws there, and the probe's broad `catch (RuntimeException)` swallows it,
so the let quietly stops being seedable. On main the value was already Pure's and was seeded. Scenario (engine door):
`let n = 'abcdef'->substring(0,2); Person.all()->graphFetch(#{Person{firmNamed($n){legalName}}}#)…` now hits the
unseeded-let wall. So the escape check does not cover every road: this probe swallows it.

**3. `placedAlike` now refuses function values that main accepted.** `OutsideAStoreQuery.placedAlike`
(`all(n).equals(n)`, `:107`) walks into earlier lets' values, which are substituted by reference; those values are now
marked but undecided, so `all` changes them and the check fails. Scenario (engine door):
`let p='abcdef'->substring(0,2); let f=[{s:String[1]|$s+$p},{s:String[1]|$s}]->at(0); $f->eval('x')`. Main: `'xab'`.
Branch: refused, "a function value that is computed (the let 'f')". Fix: skip calls that are already `outside()`.

**4. Ruling (a) is not fully met, and invariant 7 is weakened.** The one refusal runs only at `ProductStatements:165` and
`BodyPlanner.stagedSide:222`, and `StoreEscapees:22` no longer looks inside a no-value call. `Compiler.lowerResolved`
(`:944-947`) and `PlanAllocations.activityLite` (`:151-154`) resolve and lower with no refusal, so on those roads a
`TypedGetAll` or `TypedUserCall` inside `toSQLString(|Person.all()…)` now survives phase H. The pass-through still
descends: `ChainNormalizer.normalize`, `runtimeIfsAsUnions` and `SubQueryLift.lift` (`StoreResolver:261-275`) walk into
the call's arguments before `resolveNode`'s check. Fix: refuse at the end of `resolve`, after the pass, or check the
predicate first in the statement loop.

**5. The two red pin rises are mostly avoidable.**
- `CrossTypeRule` 10→11: the second `inBody` call in `acrossTypesAsPure` (`:66`/`:71`); both branches build the same
  comparison record, so one call would do.
- `EditionRows` 26→29: +1 from that same second branch (two `puresCrossTypes()` calls); +1 from `EditionPass:84-87`
  repeating `OutsideAStoreQuery.node:97-100`'s slice decision; +1 from `puresCrossTypes` calling `rows(PURE)` directly.
- The new chain end `OutsideAStoreQuery#call` goes away if the pass calls `node`, whose row main pinned and this build
  deleted.
- Don't ask the user to raise pins for duplicated code.

**6. The guards and the record claim more than the code does.**
- Ruling (ii), "an unmarked call is a refusal", is not built: unmarked means inside. The 79 conversions turn `new X(`
  into `X.mintedInside(` — the same default under a new name; a rebuild through `mintedInside` passes the guard
  (finding 1).
- `TypedSlice`'s canonical constructor accepts a literal `false`, and `placed()`/`meaning()` drop marks without the guard
  seeing it.
- `NoEditionAfterTheTypeCheckerTest` is blind one call away: `EditionRules.puresCrossTypes()` reads `Edition.PURE` on the
  pass's behalf.
- `EditionReadsLedgerTest` exempts `com.legend.compiler..` as "the type-checker", so the pass's own reads are not counted
  (`OutsideAStoreQuery.call`, `OfTheDatabase.settledCall`, `puresOwn`).
- Under 2.5, "6 → 2" should be reported as: deleted 5, added 1, reclassified 3.

## NITs
- `EditionPass:69-123` reads the execute and frame flags again and calls `Feature.answered` a second time;
  `BodyPlanner.featuresOf` says it is "the one place the flags are read", and `ExecuteChainAssembly` already folds an
  execute's context flags into its `TypedFrom`.
- The pass runs on every nested resolve too (`ClassSources:963`, `SubQueryLift:241/278/322`), not once per statement.
- "One refusal remains" is not quite true: `BodyPlanner:320` and `FramePlanner:136` still refuse such calls, and `:320`
  is probably dead now.
- In `BodyDriver`, `OrderedAsserts.refuse` now runs before the S427 refusal, so which error a user sees can change.
- Marks are left out of `equals`/`hashCode`; equality-keyed maps in the resolver (`StackBuilder` sets, `aggReads`) could
  now merge an inside call and an outside call that main kept apart by their different callees.
- Stale or garbled text: `EngineTestsStyleTest`'s DisplayName says "the type-checker reads the context" (the pass does);
  `Venue`'s javadoc says "CHECKED DECIDED"; an orphaned javadoc at `ExecutionContext:168`;
  `ExecutionContext.contextFeatures` only forwards.
- The newly added tests assert answers (the `EngineTestsStyleTest` flag tests, `PureMeaningEngineTest`'s generic-body
  test), but the record does not show they pass on main.

## VERIFIED FINE
- Every pin in the diff moved down with a dated note: scoreboard 166→163, 320→316, 317→313, 257→253; `CrossTypeRule` row
  43→40; `EditionRows` 147→146; JavaEval 288→287; BodyDriver 489→488; CoreContract 1398→1397. The
  `CodeShapeGuardrailTest` row rename covers the same field.
- No expected value, refusal text or pinned SQL changed in any modified test (one method renamed, one test stand-in
  added); no golden or roster files changed.
- Which statements count as inside a store query is the same rule as main; the five former decision sites now only mark.
- One pass decides; `placedAlike` is the only other caller.
- Every resolve ends in the pass; the escape check sits at both `Lowerer.lower` entries.
- `with`, `calling`, `withChildren`, `withInfo` and `asWritten` keep the marks; slice rebuilds carry `outside`; no raw
  `TypedNativeCall` constructor is left in the resolver, planner, inliner or pass.
- Lite's product is unchanged: with no edition rows installed, the pass changes nothing.

**Verdict: land after fixes.**
