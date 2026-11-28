# Slice 7: the first independent audit, of the function spike's code (2026-11-28)

*A subagent's read-only review of `git diff 4be6626b 7a7934c4`; the plan's section 9.9 is its table.*

AUDIT of `git diff 4be6626b 7a7934c4` in /home/user/ll-e3. This was a read-only review: nothing was built or run, and no file was edited.

## Findings, most serious first

**1. Calls built after the type-checker still use lite's function, so at a compatibility door they lose the door's treatment.**
Confidence: high that they are treated differently; medium that the SQL changes on real queries.

Before the change, the door's table matched every lite comparison by id, whatever built it. Now only calls that pass `Typer.doorsOwn` become the door's function. Every call built after typing with lite's id, at a door, now changes in three ways:
- It gets lite's rule (`Equalities::equal`, TWO_FAMILIES) instead of `threeNumberTypesAndWrittenDatePrecision`.
- It becomes eligible for steps meant for lite alone: `Lowerer.written` "same values" (`asSameValues`) and "among rows", `wholeSides`, and `RootComparison`.
- At legend-engine's doors (`EngineTable` DOOR/TESTS/PCT) its empty side was `call.outsideStore()` (false inside a store). It is now always Pure's, because `Comparisons.emptySideByPlace` is false for lite's id.

The sites that build these calls:
- `resolver/Substitution.java` ~1109: membership as an in-query EXISTS, `eq = new TypedNativeCall(eqCallee(), …)`. It is built from a `contains`/`in` the program wrote, which is now the door's function and is recognised by `Comparisons.IN/CONTAINS`, then rebuilt with lite's `equal`.
- The same file: ~2864 `rewriteMembershipExists`, ~1810 and ~1829 `pkMembership` (lite's `in`/`equal` via `inCallee`/`eqCallee`), ~595 the tdsContains `eqT`.
- Other resolver sites: `CastReRoot.java:110`, `ClassWrites.java:217`, `ElementReferences.java:113`, `ClassSources.java:1107`, `AssociationJoins.pkEqualityCond` (2096), `SyntheticHeads.java:177`, `TemporalFrame` `cmpCall`/`dateCmpCall` (870–1980).
- `ChainNormalizer.identityCondition` (194), used by `DatabaseJudge:1018` and `HostJudge:191`.
- `compiler/spec/VerdictQueries.assertAsPredicate`/`native2` (482 `equal`, 489 `lessThanEqual`): these do not go through `comparedAsInAQuery`. They are used by `AssertVerdicts:1299` for the quantified (vector) asserts of PCT and corpus bodies.
- `EvalChecker.referenceEval` fallback mint (line ~100).

A concrete change: at legend-engine's door, `Substitution`'s in-query membership puts `equal(_iq.col, needle)` in a `TypedFilter` stamped NONE. That is not verbatim; it is a positive condition. When both sides may be empty (relation column `[0..1]`, needle `[0..1]`), `emptySidesAsPure` now writes NULL_SAFE_EQUAL where it used to write a plain `=`. The answer changes too: a NULL needle now matches a NULL row. `rewriteMembershipExists` has the same shape (leaf binding against the needle).

For vector asserts with list-valued sides, `asSameValues` and `wholeSides` can now fire at the doors. For mixed lists, TWO_FAMILIES and THREE_TYPES answer differently: Integer vs Decimal is one element under lite's rule and two under the door's.

**2. A query typed under one setting but planned under another style now gets the other rules.**
Confidence: high.

- **Lite-typed, compatibility style.** Some paths type a query with lite's setting (`Compiler.query` without `.comparing`) and plan it in UPSTREAM or PURE_V1. Before, the door's table gave them the door's rule. Now they get lite's rule, the lite-only steps, and (under PURE_V1) the empty-side guard even inside a store query. In main sources I found no production door that does this: PureV1Routes, HostAnswers, TestDataRoutes, the seed path, PCT's `PctPlanRoute` and the corpus all type through `EngineComparisons`/`PureComparisons`. Test harnesses do it:
  - `Lean.runInStyle(…, UPSTREAM)`
  - `EdgeProgram`
  - `EdgeCasesGoldenTest` (both its "upstream" and "pure_v1" styles)
  - `TypeInferenceIntegrationTest:175,1156`
  - `AggOrderNullPlacementTest`, `OptionalCollectionNullDropTest`, `ReadThroughExecuteValuesTest`, `BodyRouterParityTest`, `GeneratedTestDataProgramTest`, and others listed by `git grep PureText.UPSTREAM core/src/test`.

  Example: `[1, 1D]->removeDuplicates()` in UPSTREAM style gave two elements and now gives one. A `==` of two computed lists is now planned by `RootComparison`.
- **Door-typed, product style.** `PctPlanRoute.onePlan` replans a door-typed query under `PlanStyle.PRODUCT` and UPSTREAM. Its "product" plan now carries the door's rule. For an engine-typed query it also loses the empty-side guard, because `outsideStore` is false there and the product's default answered true. This changes the report-only file written under `-Dlegend.edge.oneplan`.
- `EngineTablePlacementTest.AS_WRITTEN` and `UpstreamTiesTest.withNoRow` ("the door's plan with no row") no longer mean "every call by its own rule" for comparisons. A door-typed comparison keeps the door's rule and its empty side by place there.

**3. The new natives are user-callable by full name at every door, including lite's.**
Confidence: medium-high.

- **Not refused.** They are not in `COMPILER_OWN`, `INTERNAL_DESUGAR`, `ENGINE_VOCAB_SHIMS` or `LITE_SURFACE`. Bare names are filtered out (`BareNames:78`), but `NameResolver.refuseCompilersOwn` refuses only `COMPILER_OWN`.
- **A mode in user code.** At lite's door, `meta::legend::lite::removeDuplicatesAsWritten([1, 1D])` is lowered by THREE_TYPES. That is a door's meaning reachable from user code, against tenet 6.
- **A crash.** `meta::legend::lite::lessThanAsWritten(1, 1.5)` at lite's door takes `LiteCrossTypeRule.byValueThenType` (line 243). The ordering fallback builds the name `…lessThanAsWrittenEqual` (or `…lessThanEqualAsWrittenEqual`), finds nothing, and throws an `IllegalStateException`, not a user error.
- **A clash.** A model that declares a function with one of the new ids makes `ctx.findFunctionById` return two, and `Typer.doorsOwn` throws "declared 2 times" for every comparison at that door.

**4. The overload groups were hand-written inside the generator-owned block of `Pure.java`.**
Confidence: high.

`NativesGenerator.withOverloadGroups` deletes every `AT_…` group line, regenerates one per FQN with `groupName(fqn)`, and inserts them after the last constant. That gives `AT_LEGEND_LITE_EQUAL_AS_WRITTEN`, `AT_LEGEND_LITE_LESS_THAN_AS_WRITTEN`, … — not `AT_BOOLEAN_EQUAL_AS_WRITTEN`. So:
- the `write_source_files` diff of `Pure.java` against `//spec:gen_natives` (`core/BUILD.bazel:3423`) fails;
- running the update target renames the groups that `Comparisons.java` and `Scalars.java` reference, which breaks the build.

**5. A callee's name is printed in a few places.**
Confidence: medium.
- `edge/PurePrint.simpleName`, reached from `EngineAllocations.java:131`, writes the Pure source of a non-relational let into legend-engine's plan text (PureExp node). A let holding a comparison would now print `$a -> equalAsWrittenEmptyByPlace($b)` or `-> containsAsWritten(…)` where it printed `equal`/`contains`.
- `Lowerer.java:4730`: the refusal "`<callee> over objects of …`" now names `meta::legend::lite::…AsWritten` at a door.
- `Lowerer.java:1599` default-arm message, `StampCensus`, and `DecisionProbe` (under `LL_SHADOW`) also print it.

**6. `UserCallInliner.redispatch` (~1004) depends on the callee's first parameter and simple name.**
Confidence: low.

Lite's `equal`, `eq` and `in` have an `Any` first parameter. Where the receiver's class declares a qualified property named `equal`, `eq` or `in`, lite's call redispatches to that body. The door's `equalAsWritten`/`eqAsWritten`/`inAsWritten` call does not, because no class has a property of that name. The Any-typed orderings now pass the `Any` test but never match a property, so they cost a lookup and change nothing.

**7. Ordering minted from a vector assert, `assertEqWithinTolerance → lessThanEqual` (`VerdictQueries:489`).**
Confidence: low.

Before, the named-rule path skipped the `ORDERINGS`/`Tagged` comparables step. Lite's id is in `ORDERINGS`, so a door now applies `MixedEncoding.comparables` when an argument is Tagged. The door's own functions are not in `ORDERINGS`, which matches the old behaviour.

## Guards and tests that will fail or need a dated change (reasons only)

- **`ComparisonDoorReadsRatchetTest`** — `doorsRule\(` falls from 6 to 2 and `\.emptySideIsFalse\(` from 1 to 0. The test asserts the counts are equal to the pins.
- **`ArchitectureTest.thePlannerEntriesAreTheMeasuredOnesExactly`** — `PLANNER_ENTRIES` still lists `"lowering.NamedRule#THREE_NUMBER_TYPES_AND_WRITTEN_DATE_PRECISION", "com.legend.edge.UpstreamTies"` (line 1448). Nothing reaches it now, and the list must match exactly.
- **`UpstreamTiesTest.everyFunctionTheProductsRefusalReadsHasARowAtTheDoors`** — every id in `HeldKinds.READ` must have an `UpstreamTies.rule`; the comparison rows were deleted.
- **`NativeCatalogGovernanceTest.everyLiteInternalNativeIsNamedAndVerified`** — 15 new `meta::legend::lite::` natives are in none of the verified sets.
- **`spec CatalogUpstreamDiffTest`** — `NOT_UPSTREAM_MAX = 77`; the count grows by 15.
- **`PlatformNamesGuardrailTest.functionFqnLiteralsOutsideTheCatalogsOnlyShrink`** — `builtin/Comparisons.java` is not in `CATALOG_FILES` and adds 11 `"meta::…::lowerCamel"` literals: 10 in `ownNames` plus one at line 100. The ceiling is 347; this fails unless the base has at least 11 headroom.
- **Generated or measured files:**
  - `Pure.java` drift (item 4);
  - `native-claims.tsv` drift (`//spec:gen_claims`): 15 new SCALAR_RULE rows;
  - spec `ratchets.tsv` `implementation.kinds.*` (`ImplementationTableTest`);
  - possibly `implementation.unrowed` / `UNROWED_MAX = 109`, which is an exact equality — not verified.
- **Likely to move:**
  - the core tests in item 2 (`EdgeCasesGoldenTest` output, `EngineTablePlacementTest`'s `AS_WRITTEN` comparisons);
  - the `lean-sql` jsonl goldens, if any listed case uses the item-1 paths.

## Checked and found fine

- **Typer swap.** `Typer.compared` swaps before every wrap and keep: `TypedCrossTypeComparison`, `TypedRunTimeComparison`, `notTheQuerys`, the `UNREAD` path. `chosen` stays lite's for `EqualityClasses.crossing`, `atRunTime` and `ruleFor`.
- **`EqualityClasses` lookups** all go through `lites()`. `PureComparisons.atTheCall` → `heldCrossing(door's callee)` works.
- **`comparedAsInAQuery` callers** (`VerdictQueries.sameValue`/`sameSides`/`containsOf`) are swapped.
- **Function references.** `classReference` eta-expansion is swapped.
- **Rebuilt calls keep their callee:** the inliner, NavigateChecker, LiteralUnroll and NumberLiterals keep the callee; TdsDesugars, MatchChecker and the other checkers build no comparison.
- **The 5 `SpecCompiler` construction sites.** Production doors type through `EngineComparisons`/`PureComparisons`. No typed body is cached across doors (the memo is per SpecCompiler; ModelContext caches signatures only).
- **`Scalars.lower` for a door's function** is equivalent to the old `NamedRules` path:
  - `HeldKinds.READ` misses the door's id;
  - `FeatureRules` has no key for it;
  - the `ORDERINGS` comparables step is skipped, as before;
  - the `Rule.apply(c, a, styled)` default reaches the same method.
- **The rule bodies** (`threeNumberTypes…`, `ownRule`, `containsRule`, `indexOfRule`, `inRule`, `inOfOptionalRule`, `removeDuplicatesRule`):
  - door overload lists line up positionally with lite's;
  - the ordering rule closures are the same for every overload, so the many-to-one `lites()` is safe;
  - the callee's declared multiplicities that `contains` and `indexOf` read are the same;
  - `Equalities` checks no callee except `membershipList` (lite's alone, correct).
- **`Lowerer.written` empty side** matches the old answer for every door when the typing door and the planning door are the same: lite/product, legend-pure, and legend-engine DOOR, TESTS and PCT.
- **The four removed `doorsRule == null` gates** are reproduced by naming lite's ids.
- **Recognisers switched to the family look structural and right:** InstanceEquality, LambdaBinding, LiteralUnroll folds, OrderedAsserts, HeldValues, InnerDemand, Substitution, ChainNormalizer, ForeignKeyIdentity, ClassWrites, CorrelatedSubselects, Pipelines, ValueCollectionOps, Dedup, AggAwareActivities, EnginePlans, SqlTextVerdicts, AssertVerdicts, `isEqualityComparator`.
- **Recognisers left unchanged are correctly lite-only:** Lowerer 442/520/543/4718, `RootComparison:67`, `Equalities.membershipList`, `HeldKinds`, Scalars registrations, `ORDERINGS`.
- **No missed name recogniser:** OrderView names no comparison; StaticFold, MappingNormalizer and ScanRelations run on untyped protocol; NativeFn and CoreFn hold none of the ten.

## Not checked

- Nothing compiled or run, so test outcomes are inferred from the source.
- Whether `model.findFunctionById` can also return Pure natives (which would make `doorsOwn` find two).
- The exact headroom of the ratchets and the contents of `ratchets.tsv` and `native-claims.tsv`.
- Every call shape in `TemporalFrame` and `AssociationJoins` (whether each is lowered verbatim).
- The pct/spec harness beyond grep, the `lean-sql` goldens, and docs/registers.
- The measurement-tool commit 2d596fe6 was ignored, as asked.
