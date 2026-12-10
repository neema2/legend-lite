# Goal 1's fallbacks: F10a and F10b refused by name, F11 half done, F3 measured (2026-12-07)

The user's goal 1 (2026-12-07): "I want the tests to actually test the product, that means comparisons, that means no
fallbacks, no duplication of logic etc". The rule this build serves: no fallbacks; each is refused by name (AGENTS.md
invariant 4). The rows are the census's section 3 (`docs/records/test-vs-product-census-2026-12-06/CENSUS.md`, brought
onto this branch with its four rows updated).

## The numbers first

- **F10a: built.** The catalog lists every class by its declaration. In the corpus's model, 374 classes that did not
  compile were LEFT OUT (1,241 stored properties); they are listed now. A read of what did not compile is refused by
  name by the existing refusal (the compiler's). Both corpus lanes' rosters are unchanged.
- **F10b: built** (the orchestrator's go after the measurement, 2026-12-07). An activity's SQL the dialect cannot write
  is refused by name, still a `DialectCapability`, the dialect's own as its cause. Measured first: it fired zero times
  in every suite (§4).
- **F11: half done.** Both sites keep main's code (§2):
  - the second site (the planner's form) is shown to be no fallback: where the body is planned, the planner refuses the
    same helper by name (a test plans it through the test door);
  - the first site (the statement read alone) is the half left, follow-up M.
- **F3: measured, not built.** Refusing it moves 12 test methods (§3), all lite's own. For the user.
- Each built row is pinned by a test that goes red if it is reverted: `CatalogListsUncompiledClassTest`,
  `ActivityRefusalTest`. F11's two cases in `UpstreamPrintsTest` pin main's behaviour at both sites and the planner's
  refusal by name.
- PCT on DuckDB, channel A (`//pct:pct_duckdb`) and channel B (`//pct:pct_channel_b`, lite's door's lanes included),
  against main's own run: 0 of 1,199 testcases moved (§5).
- OneSeamScoreboardTest: unchanged (§5). No pin, ceiling or ledger moved; no hook, flag or call site added.
- Main code, the branch against main: +71, -56 lines in five files (`OpSeeds`, `MetamodelSeeds`, `PlanAllocations`,
  `UpstreamPrints`, `KnowledgeLayer`).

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

**Since the audits of e9ab062c and 9469f085:**
- The superclass walk reads `KnowledgeLayer.superClassFqns`, the existing reader, made `static` (it reads no instance
  state; the planner already depends on the compiler), instead of a copy of it.
- The skip's comment names the mapped class itself too: it is the first class the walk visits.
- A class of the extent with no declaration throws, naming it; it was an unreachable `continue`.
- The walk's skip of a superclass with no declaration says why it is right: the catalog lists a Property row only for
  a declared class, so an owner named there would join no row.

**Pinned:** `core/.../planner/CatalogListsUncompiledClassTest`, on a tolerant model (`Compiler.buildModule`) of
`class B { x: t::Unknown[1]; y: String[1]; }`, `class A extends B`, and a relational mapping of `A.y`:
- `B` does not compile; the compiler refuses it naming `t::Unknown`;
- `properties` holds (B, x) and (B, y), and the `property_mappings` row for `y` has owner `B`;
- a query reading `$a.x` is refused naming `t::Unknown` when it is typed (`TypedQuery.resultType`);
- for the same model with `x: Integer[1]`, the rows equal the compiled classes' stored properties.

**Measured** with a temporary probe, deleted before the commit, that compiled each class the seed lists. In the corpus's
model, 374 classes do not compile; 1,241 stored properties are now listed that were not. They are almost all
legend-engine's protocol classes (`meta::protocols::pure::v1_*::...`), plus
`meta::external::store::relational::sqlPlanning::SqlPlanningModuleExtension`: engine source naming types the corpus does
not carry. Both lanes' rosters are unchanged.

## 2. F11: the print door and an inlining that is refused (half done)

**Was:** `UpstreamPrints` caught the inliner's `LegendCompileException` or `NotImplementedException` at two sites:
- `holdsAPrintAsPlanned` (the statement in the planner's form, its lets bound): answered "no print", so the statement was
  planned as written.
- `throughHelpers` (the statement read alone): left the statement as written, so its print was not stripped. The print
  rule says "however the test wrote it".

**The second site: main's code, shown to be no fallback** (the audit of 9469f085, should-fix 1). This build first made it
refuse by name (9469f085). That was wrong in general:
- The door inlines with a plain `UserCallInliner`; the planner's inliner carries the splice hook and the stamp, which
  can take a user call off before it is reduced.
- In the corpus, the SQL-text door runs after the print door (`Harness`: `SqlTextAtTheDoor.marked(UpstreamPrints.marked(q))`)
  and replaces or rewrites the statement. So the planner may never inline that helper.
- So the door's refusal was a no-op where the planner refuses the same body by name, and a false refusal where it does
  not plan it.

Now, as on main, the door answers "no print". The comment says why that is no fallback. Pinned by
`UpstreamPrintsTest#aHelperTheInlinerRefusesIsRefusedByThePlanner`: for `|t::bad(1);`, whose helper the type-checker
refuses, the door marks nothing and refuses nothing. Planned through the test door (`TestExecution.planBody`), the
planner refuses it by name (the inliner's class, "in function 't::bad'"). Measured unreached in every run of this
build, so nothing moved (§5).

**The first site keeps main's behaviour** (the audit of e9ab062c, should-fix 2):
- Read alone, the statement's arguments are free, and every branch is inlined. So the inliner can refuse a function the
  planner's form never reaches.
- Reproduced (`UpstreamPrintsTest#aHelperRefusedOnlyReadAloneIsNotRefusedAtTheDoor`): `let v = 1.5; t::check($v)`,
  where `check` branches on `instanceOf(Float)` and its other branch calls a helper the type-checker refuses. The
  planner's form inlines; read alone, the inlining is refused naming `t::bad`; the door refuses nothing.
- Refusing at the first site would word a refusal for a function the body never reaches.
- The honest fix is to inline the first site in the planner's form, its lets bound. It is not done here: that form
  substitutes the lets into the statement and leaves them unread, and an unread let becomes a statement of its own
  (for example, an `execute(...)` run a second time). For the user, or a later build.

**What stays:** a statement whose print is marked in the planner's form, but whose inlining is refused read alone, is
left as written. Its print is then lite's own text. No corpus or compatibility test reached it in this build's runs.

**Measured** (the first build, with both sites refusing): both corpus lanes' rosters unchanged; compatibility's tests
unchanged. `toPostgresModel::tests::testConvertSubqueryPredicates`, the census's named reach, PASSES on DuckDB and is in
H2's fail roster, as before.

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

## 4. F10b: an activity's SQL that the dialect cannot write (built)

**The site:** `PlanAllocations.activityOrNone`. A `DialectCapability` raised while rendering an `execute()`'s activity
SQL answered null ("no SQL"). A later read of that activity's SQL was loud; a body that never read it passed.

**Measured first:** a temporary change made it refuse by name with a marked message. It fired **zero times** in:
- both corpus lanes (rosters unchanged; no marked message in either pass log or assert ledger);
- `//core:core_tests`, `//core:edge_tests` and `//test-runner:runner_tests`;
- `//compatibility/test-runner:tests` and `:tests_as_legend_engine`;
- PCT on DuckDB, channels A and B (§5).

**Now** (the orchestrator's go, 2026-12-07): `activityOrRefused` refuses by name:
`an execute()'s activity SQL the dialect cannot write, refused by name: <the dialect's words>`. Since the audit of
9469f085, the refusal is still a `DialectCapability`, with the dialect's own as its cause: the readers keyed on that
class (the F8 splitters, the sweep's UNSUPPORTED class) still see it, and the stack trace is kept. Any other failure
keeps its own name, as before. The env-gated debug print is gone. Pinned by `core/.../planner/ActivityRefusalTest`
(the words, the class, the cause).

## 5. Checks run (this container)

**The final commit's round** (after the audit's fixes and F10b), one Bazel invocation, `--cache_test_results=no`:
- `//spec:corpus_duckdb` and `//spec:corpus_h2`, each with its `update_rcorpus_*` diff tests;
- `//pct:pct_duckdb` (channel A) and `//pct:pct_channel_b` (DuckDB's channel B: the legend-pure door's suites and lite's
  door's `pct_channel_b_lite_*`; the repository has no `pct_channel_b_duckdb` target);
- `//core:core_tests`, `//core:edge_tests` and `//test-runner:runner_tests`;
- `//compatibility/test-runner:tests` and `:tests_as_legend_engine`;
- `//core:guardrails` and `//compatibility/test-runner:guardrails`.

**69 of 69 pass**, after one pin was moved down for a shrink. `SystemOneEditionFinishLineTest`'s `LL_TMP_DEBUG` went
4 -> 3: F10b's env-gated debug print went with its "no SQL". The guard target re-ran green with the pin moved.
- Corpus: both passes re-ran on this tree; their measured rosters equal the committed ones.
- **PCT against main's own run** (main `3b336f7cdf`, the same two targets, `--cache_test_results=no`, every testcase's
  status read from its JUnit report): main 1,199 testcases, all pass; this head 1,199, all pass; **0 moved**. Channel B's
  `ledger.tsv` pins every expected failure's text, so a changed message would fail its test. The same held on the
  intermediate head with both F11 sites refusing.

The first build's round (e9ab062c): 49 of 49, both rosters unchanged.

OneSeamScoreboardTest (in `//compatibility/test-runner:guardrails`, exact pins; green on main and here, so before =
after):
- calls from outside a hook's place: (iv) the ruled seams alone, method level, 166; (i) raw 320; (ii) method level 317;
  (iii) under the proposal 23;
- flags: 4 (method level 3);
- hook types: 22 (13 PLACE, 7 LAYER, 0 TO_GO, 2 OPEN).

**The round after the audit of 9469f085** (F11's second site back to main's code, F10b's class and cause, the
comments, `KnowledgeLayer.superClassFqns`), one Bazel invocation, `--cache_test_results=no`:
- `//spec:corpus_duckdb` and `//spec:corpus_h2` with their `update_rcorpus_*` diff tests: both passes re-ran, and the
  rosters are unchanged;
- `//compatibility/test-runner:tests` and `:tests_as_legend_engine` (`UpstreamPrintsTest` included);
- `//core:core_tests` (`ActivityRefusalTest` and `CatalogListsUncompiledClassTest` included);
- `//core:guardrails` and `//compatibility/test-runner:guardrails`.

**37 of 37 pass.** The scoreboard is unchanged. Nothing moved, as predicted: the second site was measured unreached, and
F10b's refusal was never reached.

**CI's per-push lanes not covered above** (the orchestrator's ask, after CI found `//parser-equivalence:parser_parity`
red on 2b155a90): `//gates:core`, `//gates:parser_equivalence` and `//:generated`, one invocation.
- **`parser_parity`:** `own_corpus.matched` 3456 -> 3462. A temporary print of every matched element (removed) showed
  the six new ones, all this build's new tests' models, and 3462 = 3456 + 6, so nothing stopped matching:
  - `CatalogListsUncompiledClassTest` snippet 0 (`t::Db`, `t::M`);
  - `CatalogListsUncompiledClassTest` snippet 1 (`t::B`, `t::A`);
  - `UpstreamPrintsTest` snippet 269 (`REFUSED_HELPER_MODEL`: `t::bad`, `t::check`).
  The ratchet was regenerated by `//parser-equivalence:update_ratchets`, its dated note in `PeRatchets` (a floor
  rising).
- **Everything else is green:** 148 of 162 passed at first. The 13 Postgres-backed targets failed only because the
  container runs as root (AGENTS.md's trap). Rerun as an unprivileged user (`tools/postgres/as_unprivileged.sh`), all 13
  pass. `update_ratchets_test` failed only because the note was first written by hand into the generated file; after
  the move, `//gates:parser_equivalence` and `//:generated` are 76 of 76.

## Follow-ups

- F3, for the user's word (§3).
- F11's first site: inline in the planner's form without leaving the lets unread (§2).
- F9a and F9b wait on the spike that decides whether a function reads a store after inlining and store resolution (out
  of scope).
