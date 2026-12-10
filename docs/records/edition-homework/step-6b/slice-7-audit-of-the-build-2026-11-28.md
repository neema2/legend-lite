# Independent audit of step 6B slice 7 (T1, T2, T3), branch claude/one-equality

Audited range: `568d2a668~1..f622120de` in /home/user/ll-one. HEAD moved while I worked: a fifth commit,
`f622120de` ("comments that still pointed at the deleted door reads"), landed on top of T3 (`d18c75c54`). It is
included. Read-only: no Bazel run, nothing edited.

Spec read: the plan's section 10 (from the scratchpad copy `slice7-plan.md`; **the plan in the worktree,
`docs/records/edition-homework/step-6b/slice-7-PLAN-2026-11-28.md`, has no section 10**, and neither does the copy in
/home/user/legend-lite), then sections 9 and 5/A1, ONE-EQUALITY-FINISH-LINE.md and AGENTS.md.

## Conclusion first

- **Answers.** I found no input where lite's answer or SQL changes, and none where a real door's answer changes,
  beyond what the plan already names: the store resolver's own comparisons (10.5), the iqrClassifyTest trial
  lowering, and the harnesses that type under one setting and plan in another's style (8.1 q4, still open). I
  checked T3 step by step against the old code under both values of the flag, and it is equivalent on both paths.
- **Rules.** Two problems:
  1. The generated and measured files were not regenerated (`native-claims.tsv`, the spec's `ratchets.tsv`). The
     plan's 10.4 requires it, and the build's drift test and ratchet tests will be red. This is not an answer
     change.
  2. The ledger reads −7 for T3 only because the new comparison file, `lowering/KindFamilies`, is not counted, and
     because the doors' equality was written into an uncounted file, `lowering/Scalars`. Counted honestly, T3
     deleted nothing net.
- **The flag.** `KindFamilies` is a principled value. `Scalars.Reading` (`Equalities::member` against `asGiven`) is
  the old flag's branch turned into a strategy object. It always travels together with the kinds relation, so the
  two parameters are one two-valued choice. That is not what A1's guard sentence describes.
- **Leftovers.** About ten stale or wrong comments, two of them orphaned javadoc blocks.

---

## HIGH

### H1. Generated and measured files not regenerated (build will be red; not an answer change). Sure.
- `core/src/main/resources/com/legend/builtin/native-claims.tsv` is a committed generator output.
  - `core/BUILD.bazel:3426` lists it in `_GENERATED`: "`bazel test` fails when a committed copy differs".
  - It has one row per Pure.java overload, plus an `also` column measured from which main files name each
    overload's constants.
  - Slice 7 adds 15 overloads, and none of their rows is in the file (`grep equalAsWritten` finds nothing).
  - The `also` cells of lite's comparisons also move: `builtin/Comparisons` now names `Pure.EQUAL__ANY_MANY__ANY_MANY`
    and `Pure.LESS_THAN__DATE_0_1__DATE_0_1`, and `UpstreamTies` no longer names the comparison groups. Today's
    rows list `UpstreamTies` (lines 189 and 223 to 238).
- `spec/src/test/resources/com/legend/generators/ratchets.tsv`:
  - `implementation.kinds.Intrinsic 739` is read by `ImplementationTableTest` (`SpecRatchets.measuredWithPrefix`).
    Fifteen new natives with a scalar rule move it, as earlier native changes did (commit `409686f40`: "implementation
    kinds 742 to 738").
  - `engine.handlers.undeclared` may move too. I did not verify that one.
- Plan 10.4 says "`native-claims.tsv` and the spec's ratchets regenerated". The commits say "Not run under Bazel
  yet".
- Fix: `bazel run //core:update_generated` and `//spec:update_ratchets`, then read the diff.

### H2. The ledger's own rule is bypassed in T3. Sure about the numbers; the ruling is a judgement.
Line counts with `wc -l` (via `git show <c>:<file>`):

| Commit | 16 files | builtin/Comparisons | Ledger total | Pin |
|---|---:|---:|---:|---:|
| `568d2a668~1` | 13,470 | — | 13,470 | 13,470 |
| T1 `568d2a668` | 13,470 | 47 | 13,517 | 13,517 |
| T2 `c01eaa278` / `6e1f12cb0` | 13,470 | 152 | 13,622 | 13,622 |
| T3 `d18c75c54` / `f622120de` | **13,463** | 152 | 13,615 | 13,615 |

- **The 16 files shrank by 7 lines, not 8.** The pin's note (`OneEqualityLedgerTest.java:64`) says "the 16 files
  are 13,463 lines, 8 fewer". 13,470 − 13,463 = 7.
- **Comparison logic moved to uncounted files in T3:**
  - **`lowering/Scalars`: +31 lines** (4,314 → 4,345). This is:
    - `Scalars.equalAsWritten`, the doors' whole equality: 28 lines with javadoc (3952–3979), 24 of them code. The
      note says 27.
    - The `Reading` interface and `asGiven`: 12 lines (3584–3595).
    - Less the deleted flag branches.
    - A1 put this second entry in `lowering/Equalities` ("a second entry, the rule of three number types"), which
      is counted. The note admits the placement ("a file this ledger never counted").
  - **`lowering/KindFamilies`: a new file of 37 lines, not added to `COMPARISON_CODE`.**
    - Its javadoc: "WHAT A VALUE'S KIND IS COMPARED AS ... Whether a value of kind a can equal one of kind b".
    - The ledger's own rule (`OneEqualityLedgerTest.java:40-43`): "A new file that compares is added here in the
      change that adds it".
    - Counted, T3 reads 13,652, which is over the T2 pin of 13,622, so T3 would fail the guard.
    - Counter-argument: it replaces `NumberFamilies` (30 lines), which was never counted.
- **Net effect of T3 across every file involved:** −7 (counted) + 31 (Scalars) + 37 (KindFamilies) − 30
  (NumberFamilies) = **about +31 lines**.
  - On a like-for-like basis (both kinds-relation files counted at base and at HEAD) T3 is **0**, not −7.
  - The "deletion" is a reshuffle: the doors' branches left `Equalities.equal` and reappeared, whole, in
    `Scalars.equalAsWritten` plus `Scalars.Reading`.
- **Whole slice:** the ledger total went up by +145. All of that is the registry, which the user approved ("Bump the
  pin for registry"). The 16 files went −7.

---

## MEDIUM

### M1. `Scalars.Reading` is the old flag's branch as a strategy (rule iii). Judgement.
- `Scalars.java:3584-3595`, and the registrations at 1936, 2261, 2263 and 3936–3946.
- `containsRule`, `inRule` and `indexOfRule` now take `Reading`. It has exactly two implementations:
  - `Equalities::member`, which was the old `numbers == TWO_FAMILIES` branch;
  - `asGiven`, which returns `new Member(null, list, sought)`: the old else-branch.
- `containsRule` and `inRule` also take `KindFamilies`. The two parameters are only ever passed together:
  - lite's rules get `(EXACT_TOGETHER, member)`;
  - the doors' rules get `(EACH_TYPE, asGiven)`;
  - no rule mixes them.
- So it is one two-valued choice threaded as two arguments. No code tests which reading it was handed. `inRule`'s
  `member.list() != args.get(1) || member.needle() != raw` is an identity test that `asGiven` never trips, and it
  predates the slice.
- A1's guard sentence says "the only new parameter is the kinds relation in TaggedLists", and A1 asked for two
  rules each, not one parameterized rule.
- `KindFamilies` itself is principled: it is used only through `of`/`canEqual`, and the new ratchet bans
  `== KindFamilies.X`.
- Recommendation: the user should accept `Reading` explicitly, or the rules should be split as A1 says.

### M2. Type under one setting, plan in another's style: now silent in more places. Sure about the mechanism;
the plan knows the class (1.6 item 1, 8.1 q4).
- Before, the lowering's checks keyed on the planning style. Five places tested `doorsRule(call) == null`:
  - `Lowerer.written` (the "same values" instruction and a membership's bound rows), `wholeSides` and
    `wholeAnswer`;
  - and `emptySideIsFalse` in `Lowerer.written`.
- Now they key on the function the type-checker chose. For a query typed under lite's setting and planned in
  `PureText.UPSTREAM`, `PURE_V1` or `ENGINE_*` style:
  - lite's whole-side planner statement now runs (`wholeAnswer`, `Lowerer.java:539-551`);
  - lite's `HeldKinds` refusal now runs;
  - the empty side follows lite.
- The reverse also holds: typed under legend-engine's setting and planned under legend-pure's, the empty side is
  now by place.
- Known harnesses (plan 1.6): `BodyRouterParityTest`, `PureOnlyTextTest`, `DecimalKindsTest#floatEqualityIsExactOnEveryRoute`.
- New one I found: `pct/.../PctPlanRoute.onePlan` (lines 234-245, report-only, G3 of the presentation program).
  It plans the same typed query under UPSTREAM and under PRODUCT and diffs the two. Both now lower with the typed
  function, so it reports IDENTICAL where it used to show the door's rule against lite's. It measures, it does not
  judge.
- Every real door I traced pairs setting and style:
  - `PureV1Routes` / `EdgeServer` with `EngineComparisons` and `PURE_V1`;
  - `UpstreamTestBodies.admittedForPure` and `admitted`;
  - `PctPlanRoute.Audience`.
- Nothing refuses a mismatch.

### M3. Store-resolver comparisons at legend-engine's door: the comment now over-claims. Sure; behaviour is
plan-acknowledged (10.5).
- `Equalities.java:61` (f622120de) says "legend-engine's equality inside a store query never reaches here,
  Lowerer.written".
- But the resolver's own `equal` is lite's function at every door. Plan 10.5 lists the sites:
  - `Substitution.rewriteMembershipExists`, `rewriteCallArms`, `rewriteTdsContains`;
  - `TemporalFrame.cmpCall`, `ElementReferences`, `AssociationJoins`, …
- Inside a store at legend-engine's door, those comparisons now do reach `emptySidesAsPure`. Before, they were a
  plain `=`.
- Lite's whole rule also replaces the three-types rule for them. That covers `asSameValues`, lite's `in` reading via
  `Equalities.member`, the year-list arm and the list-instant arms.
- I checked that these derived calls are built without a source position (`Substitution.java:596, 1110, 1830,
  2865`, the 3-argument constructor). So `HeldKinds` and `heldApart` still stand aside for them, as the plan
  assumes.
- The SQL can differ for a derived equality whose sides are not two plain columns. No run has produced one.

---

## LOW

- **L1. Error text at a door now names the compiler's internal function.**
  - `Lowerer.java:4734` builds "`n.callee().qualifiedName()` + over objects of …", which now prints
    `meta::legend::lite::equalAsWritten over objects of …` at the doors. Before, it printed `meta::pure::functions::boolean::equal`.
  - The same risk exists in other refusals that print the callee (`Substitution.java:3372`, `NoRule.explain`).
  - The user cannot call that function. `PurePrint` was fixed for this, but the refusals were not.
- **L2. Dead check in `Lowerer.wholeSides`** (`Lowerer.java:520-528`). `Comparisons.aDoors(...)` can never be true
  there: the only callers (4712, 4722) already filter to `hasSameElements` and lite's `==`. The comment about the
  spike's first cut is history, not a live guard.
- **L3. Lite-only steps still say "is lite's ==", not "not a door's function".**
  - `Lowerer.java:442` (`asSameValues`), the membership-list check, and `wholeAnswer` 547.
  - They are behaviour-equivalent to the old code, which already required lite's `==` family. They do not follow the
    plan's TRAP wording (10.4).
- **L4. Stale javadoc and comments** (all read at HEAD):
  - `edge/EngineTable.java:260-265`: the deleted `emptySideIsFalse`'s javadoc is left behind and now documents
    `private rows(...)`.
  - `compiler/spec/SpecCompiler.java:325-341`: the new `asThisQueryCompares` javadoc was inserted between
    `comparedAsInAQuery`'s javadoc and its method. The old block is orphaned, and javadoc attaches the wrong text to
    the new method.
  - `lowering/Lowerer.java:487-488` (`withWholeComparisons`): "The planner is asked only for a comparison the door's
    table named no rule for ({@link Scalars#doorsRule})". That is no longer how it works.
  - `lowering/Lowerer.java:518`: "null where the door named a rule for the call".
  - `lowering/WholeComparisons.java:17`: "The LOWERING decides, at the call, by the one lookup it has
    (Scalars#doorsRule, the door's table)".
  - `lowering/Scalars.java:2332`: the `doorsRule` javadoc still says it is asked by the Lowerer "for a comparison of
    two whole sides".
  - `lowering/Scalars.java:3949, 4075` messages: "an edition's row named one". No edition row names the three-types
    rule now.
  - `ComparisonDoorReadsRatchetTest.java:24-25` class javadoc still describes the flag and `emptySideIsFalse` in the
    present tense.
  - `OneEqualityLedgerTest.java:64` says "8 fewer" (it is 7) and "27 lines" (28 with javadoc).
  - `Scalars.equalAsWritten`'s javadoc lists what is "the product's alone" but leaves out the year-list arm.
- **L5. Naming collision.** `CrossTypeRule.AS_WRITTEN` is the setting that checks nothing, and its `comparing()` is
  LITES. `CrossTypeRule.Comparing.AS_WRITTEN` is legend-pure's meaning. Same name, opposite comparisons.
- **L6. The id guard only checks names.** `InternalNativeCallTest.everyCompilerOwnNativeIsRefusedByItsOverloadsIds`
  compares the set of NAMES in `COMPILER_OWN_IDS` with `COMPILER_OWN`.
  - With multi-overload door functions (`containsAsWritten` ×2, `inAsWritten` ×2, `removeDuplicatesAsWritten` ×3),
    a missing overload id would not be caught.
  - Today all 15 are present (`Pure.java:1079-1098`; checked).
- **L7. A brittle startup check.** `Comparisons.ordering` throws in its static initializer unless the generated
  group's first overload is `…DATE_0_1__DATE_0_1`. It fails loudly, not silently, but it ties the registry to the
  declaration order.

---

## What I verified by reading both versions (no finding)

**T3, `Equalities.equal` (old 3-argument with the flag, against the new 2-argument rule plus
`Scalars.equalAsWritten`).**

Lite's path (old `TWO_FAMILIES`), step by step:
- `writtenEmpty` keeps its cast arm. The Nil-list arm is the same.
- The empty-side arm is the same: TaggedList gives `emptiness`, a list gives `holdsNothing`, anything else gives
  IS NULL.
- `taggedEquality` with `EXACT_TOGETHER`, which is the same relation as `TWO_FAMILIES.canEqual`:
  - `MixedEncoding.family` returns `"DateTime"` or the kind itself, so it can never equal the literal key
    `"exact number"`;
  - `oneChannelPerFamily`'s key is byte-identical.
- The year-list arm, moved in front of `partialDates`:
  - old reached it only when at least one precision was set, the two differed, and one was null. That is exactly
    the new XOR.
  - The `carriedAs(TEMPORAL_TEXT)` arm that came before it is mutually exclusive with `listOf(TEMPORAL_TEXT)`, so
    the reordering cannot change the answer.
- `partialDates` is the old ladder without the year-list arm.
- `asInstants` matches the old `asInstants(lists=true)` branch for branch:
  - the old two-pass `t` loop equals the new "list-of-TIMESTAMP arm, then `textAgainstHeld`";
  - when the left side is the text, the second pass of the old loop could never fire.
- The shared tail is in the same order: `wired` (`comparisonWireOperand` ×2 then `alignLiteralToJson`), then
  `decodeInvert` on the wired sides, then `oneValueAsItsList`, then `heldApart`, then `nullArms`.
- `asSameElements` uses `asInstants(n, sides)`, which equals the old `(…, true)`.

The doors' path (old `THREE_TYPES` = `equalAsWritten`):
- `upstreamsPartialDateTime` comes first.
- `writtenEmpty` is TypedCollection-only.
- No Nil-list arm.
- The empty-side arm is the door's (TaggedList or list gives `emptiness`, anything else gives IS NULL).
- `taggedEquality` with `EACH_TYPE`, which equals `THREE_TYPES.canEqual`.
- `partialDates` without the year-list arm.
- `asInstants(lists=false)` equals `textAgainstHeld`.
- The tail: `wired`, `decodeInvert`, `oneValueAsItsList`, `nullArms`, with no `heldApart`.
- The old 3-argument `equal` had no other callers.

**T3, the membership rules.**
- `containsRule`: replacing `args` with two elements after the reading is harmless, because only indices 0 and 1
  are read afterwards.
- `inRule`: `asGiven` returns the same references, so the "changed" arm never fires.
- `indexOfRule`: old else-branch equals `asGiven`.
- `inOfOptionalRule(Rule)`: same composition as before.
- `removeDuplicatesRule`: families only.

**T2, the lowering of a door's function in `Scalars.lower`.**
- The table has no row for it.
- `HeldKinds` (lite ids only, and it needs a position) misses it.
- No feature rule.
- The `ORDERINGS` comparables step is skipped because the door's id is not in the set. That is the old named-rule
  path.
- `ownRule` uses `Comparisons.lites`. The single Any-typed ordering maps to the Date overload, and every ordering
  overload has the same rule: the closure reads the operand types, not the callee's (`NullSemantics.optionalOperandGuards`
  reads `n.args()` multiplicities).
- I checked the readers of `callee().parameters()` after typing: only contains and indexOf read it, and their door
  functions have the same signatures.

**T2, the swap.**
- `Typer.compared` swaps before the UNREAD check and before any wrap, keeping `info`, `pos` and `outsideStore`.
- `ruleFor(chosen)` keeps `hasSameElements` lite's.
- `classReference` and `VerdictQueries` 482/490 go through `asThisQueryCompares`. 516/530/557 go through
  `comparedAsInAQuery`.
- `Overloads.applyGeneric` is the only general mint with the hook. Islands, mapping code and the planner's own
  typing go through it in the UNREAD state.
- There is no static cache of typed bodies (`SpecCompiler.memo` is per compiler, and so per setting).
- The door tables matched the comparisons unconditionally (old `EngineTable.lowersAs` asked `UpstreamTies` before
  any stamp or database), so a function chosen at typing loses nothing. `EngineTable.rows` keys no comparison.

**Recognisers.** Every remaining use of lite's id lists in main is one of three kinds:
- a registry (`Scalars` RULES and `ORDERINGS`, `HeldKinds.READ`, `EqualityClasses.COMPARISONS`, read through
  `lites`);
- a lite-only step (Lowerer 442/547/4722, `Equalities.membershipList`, `RootComparison.plan` 67, reachable only
  through those Lowerer gates);
- the doors' own dispatch inside `threeNumberTypesAndWrittenDatePrecision`.

Every name-based recogniser between the type-checker and SQL now wraps the name in `Comparisons.name`:
- `InstanceEquality` claims and lower, `Dedup`, `ValueCollectionOps`, `Pipelines`, `CorrelatedSubselects` ×3,
  `LiteralFolds`, `NormalizeFolds`, `VerdictQueries.distinctTrueWrapper`;
- `AssertVerdicts`, `AggAwareActivities`, `EnginePlans`, `SqlTextVerdicts`, `PurePrint`, `UserCallInliner.redispatch`.

`OrderView` names no comparison. `StoreResolver.EQUAL_FQN/EQ_FQN` are unused, and were before the slice.
`StaticFold`, `JsonChecker` and `MappingNormalizer` run before the choice.

**Names (rule i).**
- `Comparisons` reads every name off a declaration (`qualifiedName()`).
- `Typer.doorsOwn` looks the function up by id.
- `DOORS_COMPARISONS` spells the 11 names as `Pure.Lite` constants, and `NativeCatalogGovernanceTest` holds them
  equal to the registry's ids.

**Un-callable by a user (rule v).**
- All 11 names are in `COMPILER_OWN`, and all 15 overload ids are in `COMPILER_OWN_IDS`.
- `NameResolver` refuses both a call and a reference (`refuseCompilersOwn`, lines 1904 and 1923).
- Bare names are excluded by `USER_RESOLVABLE_FQNS` (the lite package, not on `LITE_SURFACE`).

**Static initialisation (rule vi): no hazard.**
- `Pure` does not touch `Comparisons` while it initialises.
- In `Pure`, `DOORS_COMPARISONS` (line 685, compile-time String constants) comes before `COMPILER_OWN` (697).
- The 15 signatures (1060–1072) come before `COMPILER_OWN_IDS` (1079). `signature()` does not read either.
- In `Comparisons`, the families come before the maps, then `EQUAL_IN_PLACE`, then the static block.
- `Scalars` and `LambdaBinding` read `Comparisons` from their own initialisers, with no cycle back.

**The generated overload groups in `Pure.java`** match `NativesGenerator.withOverloadGroups`: sorted by FQN, in
declaration order.

**Guard pins (rule iv).**
- `ComparisonDoorReadsRatchetTest`: 6→2, 1→0, 22→0, plus the new `==KindFamilies` ban. Each is dated and true.
  `doorsRule(` counts 2 (the declaration and `Scalars.lower`).
- `ArchitectureTest.PLANNER_ENTRIES`: the named rule's entry was removed, with a note.
- `UpstreamTiesTest`: rewritten as a structural check of the registry, and stricter, because it also requires that
  no table row exists for the door's function.
- `LiteralUnrollLedgerTest`: the regex was widened and the names are mapped back to lite's, so the pinned set is
  unchanged.
- `NativeCatalogGovernanceTest`: a new set with a ceiling of 11, and a registry-against-catalogue test.
- `InternalNativeCallTest`: 4 calls added.
- `CatalogUpstreamDiffTest`: 77→92, 15 overloads, which is correct.
- None was weakened in what it checks, apart from L6, which predates the slice.
- `OneEqualityLedgerTest`: see H2.

## What I did not verify
- I ran nothing: no Bazel, no corpus, PCT or digests.
- Whether `FunctionId.qualified()` and `SignatureMangle.mangle` print the same format (the new governance test
  depends on it).
- `engine.handlers.undeclared` and `engine-handlers.tsv`.
- Whether `emptySidesAsPure` or `asSameValues` ever changes a resolver-built comparison's SQL in a real run (M3).
- The other harness tests that may mix setting and style (M2).
