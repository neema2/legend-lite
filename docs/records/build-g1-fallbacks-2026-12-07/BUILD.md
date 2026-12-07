# Goal 1's fallbacks: F10a and F11 refused by name, F3 and F10b measured (2026-12-07)

The user's goal 1 (2026-12-07): "I want the tests to actually test the product, that means comparisons, that means no
fallbacks, no duplication of logic etc". The rule this build serves: no fallbacks; each is refused by name (AGENTS.md
invariant 4). The rows are the census's section 3 (`docs/records/test-vs-product-census-2026-12-06/CENSUS.md`, brought
onto this branch with its four rows updated).

## The numbers first

- **F10a: built.** The catalog lists every class by its declaration. In the corpus's model, 374 classes that did not
  compile were LEFT OUT (1,241 stored properties); they are listed now. Both corpus lanes' rosters are unchanged.
- **F11: built.** Both sites refuse by name in the inliner's own words. Both corpus lanes' rosters and compatibility's
  tests are unchanged.
- **F3: measured, not built.** Refusing it moves 12 test methods (§3), all lite's own. For the user.
- **F10b: measured.** Refused by name, it fired zero times in every suite run here (§4). It moves nothing measured.
- OneSeamScoreboardTest: unchanged (§5). No pin, ceiling or ledger moved; no hook, flag or call site added.
- Main code: +53, -47 lines, three files (`OpSeeds`, `MetamodelSeeds`, `UpstreamPrints`).

## 1. F10a: the catalog lists a class that did not compile

**The ruling** (the user, 2026-12-07 ~01:20Z: "Agree, we should add to the catalog"): a class that does not compile in a
tolerant model is LISTED in the catalog; a query that reads what did not compile is refused by name, never left out.

**Was:** `OpSeeds.classOrNull` compiled each class (`ModelContext.findClass`) and answered null on a
`LegendCompileException`. Two seeds read it: `MetamodelSeeds.properties` (the class's stored properties: no rows) and
`OpSeeds.propertyOwner` (the walk up a mapped class's hierarchy to the class declaring a property: the class skipped).

**Now:** both read the class's DECLARATION (`ModelContext.findClassDefinition`): its stored properties' names
(`ClassDefinition.properties()`) and its declared superclasses. `classOrNull` is deleted.

**Why this is the ruling, and not a second road:**
- The catalog's class facts ARE declaration facts. `ClassCompiler.compile` makes one `Property.Stored` per declared
  property, by its name and in its order, and one superclass per declared head (`TypeClassifier.headFqn`). So a class
  that compiles has exactly the rows it had. Reading the declaration for every class is one road.
- The catalog holds no fact that needed compiling: a `properties` row is (owner, name), with no type. What did not
  compile is a property's TYPE. A query that reads it compiles the class (`findClass`), and the compiler refuses it there
  by name (`LegendCompileException`). The catalog no longer leaves out a class to hide that.
- This is the model loader's own rule, "poison, don't drop" (`Compiler.buildModule`), and `ModelContext`'s precedent for a
  scan over every class (`isDeclaredSubtype`: "a scan over every model class must not compile a poisoned one").
- It answers A1's measured objection (`docs/records/build-both-judges-2026-12-06/BUILD.md` §2). Refusing at the seed
  failed the corpus's whole preload on `SqlPlanningModuleExtension`. Here nothing is refused at the seed, and the class
  is listed.

**Measured** with a temporary probe, deleted before the commit, that compiled each class the seed lists. In the corpus's
model, 374 classes do not compile; 1,241 stored properties are now listed that were not. They are almost all
legend-engine's protocol classes (`meta::protocols::pure::v1_*::...`), plus
`meta::external::store::relational::sqlPlanning::SqlPlanningModuleExtension`: engine source naming types the corpus does
not carry. Both lanes' rosters are unchanged.

## 2. F11: the print door refuses an inlining that is refused

**Was:** `UpstreamPrints` caught the inliner's `LegendCompileException` or `NotImplementedException` at two sites:
- `holdsAPrintAsPlanned`: answered "no print", so the statement was planned as written.
- `throughHelpers`: left the statement as written, so its print was not stripped. The print rule says "however the test
  wrote it".

**Now:** neither site catches. The refusal propagates by name, in the inliner's words. At the first site, these are the
words the planner gives when it inlines the same form. At the second, a statement that holds a print as the planner
reads it is refused rather than planned with its print left on as lite's own text.

**Measured:** both corpus lanes' rosters are unchanged. `toPostgresModel::tests::testConvertSubqueryPredicates`, the
census's named reach, PASSES on DuckDB (both asserts, in the run's ledger) and is in H2's fail roster, as before.
Compatibility's tests (`//compatibility/test-runner:tests`, `:tests_as_legend_engine`) moved nothing from F11.

## 3. F3: both judges for an assert-less body (measured, not built)

**The site:** `TestPlanner.planIsolated`. Under BOTH, a body with no verdicts returns the host's plan without planning
the database judge.

**What it hides, read from the code:**
- For a body whose class plans no assert (an assert-less query, or a body whose only asserts raise in the product's own
  statements), neither judge's planner runs. `TestDoor.Asserts.NONE`'s judge is HOST by default, so the "host's plan" is
  the one plan the product makes, under any judge. **Not a fallback.**
- For an assert-less FRAME program (`let r = execute(...); $r.values`), the HOST judge's planner (`HostAsserts`)
  composes the frames into the answer. The database judge refuses that body by name (F2, A1). **This is the fallback.**

**Tried:** planning the database judge for every body under BOTH, so that the database judge's F2 refusal propagates.
It refused these 12 test methods by F2's words ("a frame program with no assert under the database judge alone ..."):
- `//test-runner:runner_tests_exec`: `ExecuteFrameTest` `envelopeAliasSize`, `letBoundQueryLambda`,
  `relationRootAtZeroCollapses`, `executeInResultPosition`, `relationRootValues`, `relationRootComposes`,
  `relationRootOpsOverAtZero`; `TaggedListProgramTest#aTypedRelationsCellsKeepTheRelationsOrder`.
- `//test-runner:runner_tests_resolver`: `ResolveDeepEmptinessProbeProgramTest#classRootedFrameRead`.
- `//compatibility/test-runner:tests` (and `:tests_as_legend_engine`): `AssertVerdictSpliceTest#theProductsActivitySqlIsLitesOwn`;
  `BodyRouterParityTest#aRunsExecutesShareItsId_aSecondRunHasAnotherAndTheSamePlan` on two backends (its BOTH run
  answered no execution).

Reverted: `TestPlanner` is as on main.

**Recommendation, for the user.** Don't refuse: these are lite's own tests of product behaviour (`execute(...)` in a
program, answered), and they would stop testing it. The fallback is that a JUDGE's planner plans a body that judges
nothing. The honest fix (M) is for the product's planner to splice a frame into an answer for a body with no assert, the
way it plans any query, so that no judge plans it and every mode runs the same plan. Then F2 and F3 both go. Until then,
the open question is the user's: which of three rules holds for an assert-less frame program under BOTH?
- (a) It is the one plan, as today (the host judge's planner standing in).
- (b) It is refused by name: the 12 tests above move.
- (c) The fix above.

## 4. F10b: an activity's SQL that the dialect cannot write (measured)

**The site:** `PlanAllocations.activityOrNone`. A `DialectCapability` raised while rendering an `execute()`'s activity
SQL answers null ("no SQL"). A later read of that activity's SQL is loud; a body that never reads it passes.

**Measured:** a temporary change made it refuse by name with a marked message (deleted before the commit). It fired
**zero times** in:
- both corpus lanes (rosters unchanged; no marked message in either pass log or assert ledger);
- `//core:core_tests`, `//core:edge_tests` and `//test-runner:runner_tests`;
- `//compatibility/test-runner:tests` and `:tests_as_legend_engine`.

PCT was not run: its bodies do not read an `execute()`'s activity.

**What refusing it would move:** nothing measured. The site is unreached by every suite here, so it can be refused by
name (S) with no answer moving. It was not built, as asked.

## 5. Checks run (this container)

The final commit's round, one Bazel invocation:
- `//spec:corpus_duckdb` and `//spec:corpus_h2`, each with its `update_rcorpus_*` diff tests;
- `//core:core_tests`, `//core:edge_tests` and `//test-runner:runner_tests`;
- `//compatibility/test-runner:tests` and `:tests_as_legend_engine`;
- `//core:guardrails` and `//compatibility/test-runner:guardrails`.

**49 of 49 pass** on the final commit. Both corpus passes re-ran on this tree (`CorpusHostPass` for each lane, no probe
output in either pass log). Their measured rosters equal the committed ones: the `update_rcorpus_*` diff tests pass, and
read cached because the measured files are byte-identical. The same rosters held in the measuring round, which ran with
F10b refusing.

OneSeamScoreboardTest (in `//compatibility/test-runner:guardrails`, exact pins; green on main and here, so before =
after):
- calls from outside a hook's place: (iv) the ruled seams alone, method level, 166; (i) raw 320; (ii) method level 317;
  (iii) under the proposal 23;
- flags: 4 (method level 3);
- hook types: 22 (13 PLACE, 7 LAYER, 0 TO_GO, 2 OPEN).

## Follow-ups

- F3, for the user's word (§3).
- F10b can be refused by name with nothing measured moving (§4); not built, as scoped.
- F9a and F9b wait on the spike that decides whether a function reads a store after inlining and store resolution (out
  of scope).
