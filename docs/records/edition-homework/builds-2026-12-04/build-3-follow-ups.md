# Build 3 of the one-edition program: what is not done, and why (2026-12-04)

Build 3 (branch `claude/build-noplantext-f4703r`) deleted legend-engine's plan and SQL texts for tests (commit X, the
user's ruling "Okay we can delete the second PlanGen"), the planner's step after inlining (commit Z), and, by its
audit's fix F1, the test door's check of a body. Commit Y (lite's edition refuses
`executionPlan` where it is typed) is PENDING THE USER'S WORD; a "no" is one prepared commit (section 7). This page lists what the
build did NOT do, each with its reason and its measures, so the user hears it as "not done, and why".

## 1. KNOWN REMAINDER: legend-engine's seed SQL text where a test asserts on it (the orchestrator's call, 2026-12-04: F1b dropped)

**What it answers.** legend-engine's `setUpDataSQLs` turns a seed's data (a CSV, or records) into the SQL that sets the
data up on its test database: the DDL and the inserts. Lite answers that text only where a test reads it as TEXT (its
assert surface: compared or printed), and only for legend-engine's and legend-pure's own tests. It is answered through one
hook the harness's doors install, `testplan.UpstreamPlans`, reached in one place, `testplan.SeedSqlForms.assertForm`
(two call sites, the CSV form and the records form). The text itself is the edge's (`compat.EnginePlanTexts` forwarding
to `edge.EnginePlans.engineSeedSql`). Lite's own door answers it with the product's refusal, `testplan.NoUpstreamPlans`,
by register S427's sentence. Where the texts are sent to a database (a map over `executeInDb`, the execution surface),
lite writes its own CSV forms (`testplan.Seeds.seedForm`) and never asks the hook.

**Why a rewrite at the door cannot replace it.** A compatibility door rewrites a body before it is planned, as it now
does for legend-engine's deprecated toDDL texts (`compat.UpstreamDdlTexts`). But the seed's data is often the test-data
generator's output (`$testData.dataCsvString`), and that exists only after the test planner's generator step
(`testplan.GeneratedTestData`, which plans the generator a body binds first). At the door's input it cannot be read.

**What was tried and measured (F1b, 2026-12-04; the commit kept outside the branch).** The door rewrote every
`setUpDataSQLs` call on the assert surface whose data and database it could read. It drew the line between the two
surfaces by the test planner's own predicates (a STATEMENT that is a map over one database effect, its source through the
let that binds it: `TestKinds` 470-471, `BodyClass.seedFormEffectMap` 1265, read at 1208). The three types went whole.
- The corpus's three testDDL.pure tests answered as before on both lanes, and the execution surface was untouched (the
  corpus's `seed` statement origins: 3,701 DuckDB and 3,703 H2, before and after).
- But five of compatibility's `GeneratedTestDataProgramTest` tests, which pass with the hook, failed on every lane. In
  three, the generator's CSV was unreadable at the door. In two, the door wrote the slice's text at admission, where the
  edge's text writer refuses a cell it cannot write, before the side the test compares.
- With a refusal by name at the door for a call it cannot read, 35 corpus bodies a lane also moved from their own earlier
  failure to the door's refusal: 33 of legend-engine's test-data-generation tests (accepted divergences, their data the
  generator's output: verdicts 2,282 -> 2,270 DuckDB, 2,153 -> 2,141 H2) and two whose database is computed (a message
  move).

**The three ways, none taken:**
- (a) keep the hook as it is (chosen);
- (b) split it: the door writes what it can read, and the hook stays for the generator's output (the three types stay);
- (c) move the rewrite after the generator step: the test planner would call compatibility, a hook in another place,
  which the one-seam goal forbids.

## 2. W, the system store's plan tables: NOT DONE (the orchestrator's call, 2026-12-04: "(d), LEAVE W")

**What it would delete.** `builtin.SystemMetamodel`'s plan part (+11 -226 lines): the seven plan tables, their ten
joins, `PLAN_NODE_KINDS`, `CONNECTION_KINDS`, `DATASOURCE_KINDS`, `planNodeRoutes`, the plan sets, the
`PlanNodeSubtrees` and `PlanNodeClosureNodes` association mappings, the `PlanNodeClosure` classes and
`function meta::pure::executionPlan::allNodes(node, extensions)`; `planner.MetamodelSeeds`' seven names.

**What the generated prelude loses** (-59 lines, 485 -> 478 classes), declarations from legend-engine's
`executionPlan.pure` that the plan tables named: `meta::pure::executionPlan::SequenceExecutionNode`,
`FunctionParametersValidationNode`, `ParameterValidationContext`, `meta::relational::mapping::SQLExecutionNode`,
`SQLResultColumn`, `QueryMetadata`, `RelationalInstantiationExecutionNode`. `ExecutionPlan` and `ExecutionNode` stay.

**Who resolves them.**
1. `BodyRouterParityTest` (build 1's door): bodies that navigate
   `$p.rootExecutionNode.executionNodes->at(0)->cast(@meta::relational::mapping::SQLExecutionNode).sqlQuery` (the
   door's claimed nav shape) and the look-alike `$p.rootExecutionNode.executionNodes->size()`. They no longer type.
2. The H2 corpus: nine failing bodies change their failure message to "unknown function
   'meta::pure::executionPlan::allNodes'" (from S427's sentence or "no class admits the body"):
   `testPureExecutionStrategyForCreateAndPopulateTempTableExecutionNode`,
   `testPureExecutionStrategyForRelationalInstantiationExecutionNode`, `testSQLCommentsInPlan` and the six
   `testSupportStreamFlag*`. No verdict moves (H2 2,153/412/5); DuckDB moves nothing.
3. A legend-engine project's own model can name any of the seven classes: they are platform declarations.

**The three ways it could be done, none chosen:**
- (a) Keep the seven classes and `allNodes` as declarations with no table behind them: the generator or the system
  metamodel declares them directly. These are added declarations.
- (b) Stop at the tables and their sets, keeping the classes the tables pulled in. In the generator this is (a), since
  the tables are what name them today.
- (c) Re-point `BodyRouterParityTest`'s navigation bodies and let the nine H2 messages move to "unknown function".

**Its measures:**
- PCT channel B's `grammar.judge.plan` SQL size 7,413,842 -> 7,371,422 (the saving is 21 DDL statements in the system
  store's one load);
- spec ratchet `PlatformPure` 35 -> 34;
- corpus DuckDB 2,282/277/5 and H2 2,153/412/5, no verdict moved.

The working patch is kept outside the repository; nothing of W is committed.

## 3. The generator's flavour, a typed variant: NOT ON THIS BRANCH, OFFERED ON A SECOND ONE FOR THE USER'S WORD

`TypedTestDataGen.flavor` is a String taking three values, written in one place, the type-checker's
`GenerateTestDataChecker`, one per native:
- `"generate"` (`generateTestData`);
- `"plan"` (`planTestDataGeneration`);
- `"seedString"` (`generateSeedDataString`).

It is read in five places: core's `StepAfterInlining` ("plan") and `GeneratorSplice` ("generate", twice); the test
runner's `BodyClass` (not "plan") and `GeneratedTestData` ("seedString").

The second audit's follow-ups built it as an enum, `TypedTestDataGen.Flavor`, written by the checker and compared by
identity (`d1057719`, item 8). It moved `CoreContractLedgerTest`'s count 9 from 1,368 to 1,370, marked pending. The audit
of the follow-ups (its F-1, MUST-FIX) refused that: the pin moves up on the user's word alone, and no pending state stays.
So item 8 left this branch whole (`1e0d01de`): its seven files are as they were at `bb6eb29c`, and the pin is 1,368.

No form that keeps the count was found without a contortion. The test runner makes two distinctions on the node, and
before item 8 it made both with ONE core member, the accessor `flavor()`, comparing its text with literals the ledger
does not count. A typed form costs a member per distinction it reads:
- the enum's constants: +2 (item 8);
- predicates on the node or in `GeneratorSplice`: at least +1 on count 9, and +1 on count 5's test-only doors (pinned at
  253) for each one the core does not call itself.
The forms that cost nothing are each a contortion: the flavour inferred from the node's result type; the enum's `name()`
compared with text, which is item 8's fault back again; a node wrapped in a list for `GeneratorSplice.holdsAGenerator`;
the seed-string branch moved into the core only to move the count.

Item 8 is one commit on `claude/build3-flavour-f4703r`, made on this branch's head. What its +2 buys:
- the last String label compared with a literal in the core's planner (`StepAfterInlining.noValueOfTheCores`'s "plan", the
  first audit's F3) and in `GeneratorSplice` (twice) becomes a typed variant;
- a misspelt flavour becomes a compile error, not a silent "no";
- the test runner's two reads name the variants (`Flavor.PLAN`, `Flavor.SEED_STRING`) instead of repeating the strings.

The question for the user: may count 9 go up by 2 for that?

## 4. Proposed wordings, PENDING THE USER'S WORD (nothing changed)

- `NativeFn.NOT_A_USERS_TO_CALL` ends "... legend-engine refuses a query or a model that calls one when it compiles it
  ("Function does not exist"), and so does this door". "This door" is every door since build 3, and lite refuses when
  it plans (its compile route accepts a model whose function calls one, S427's STILL DIFFERENT). Proposed: "...; lite
  refuses a call of one when it plans the query". It would move every failure message that carries the sentence; the
  rosters' witness "are not a user's to call" holds.
- Register row S467, "not offered" (legend-engine's plan and SQL texts inside a test body), with a roster row each:
  - the five that passed until build 3: `testSQLCommentsInPlan`, `testDatabaseConnectionSQLPopulation` and its
    `Legacy` twin, `testPersonToFirmUsingFromProject`, `testToSqlGenerationMonth`;
  - the accepted divergence, `testToSqlGenerationFirstDayOfWeek` (its accepted row the user re-words);
  - the two skipped, `twoDBRenameColumns` and `testPersonToFirmUsingProject`.
  All eight fail with S427's sentence on both lanes. Two of them (`testToSqlGenerationMonth` and `FirstDayOfWeek`) fail
  because a body is planned whole before it runs, the caller's message included (`testplan.HostJudge.messaged`, called
  by `testplan.EdgeJudgedPlans.plan`), and that message prints a `toSQLString` text.

## 5. AGENTS.md sentences build 3 makes false (NOT edited: the user's word)

1. Line 214, the one-seam table's fifth row ("The planner after inlining ... `planner.AfterInlining` ...
   `planner.StepAfterInlining`"): commit Z deleted the step. There is no hook and no call;
   `StepAfterInlining` is the planner's refusal alone and no seam.
2. Lines 219-220: "A product 'does nothing' object (`NoEdgeRun.NONE`, `NoUpstreamPlans.NONE`,
   `StepAfterInlining.REFUSING`) is a hook implementation". `StepAfterInlining.REFUSING` went with commit Z
   (`NoUpstreamPlans.NONE` stays: the known remainder above).
3. Line 241, amendment 1: "The fifth place is the planner's one step after inlining". No such place now.
4. Line 253: "every hook type belongs to exactly ONE of the five places". There are four places with Z.

## 6. Measured, not committed: lite's test-body door without Y

On d0dd56e with the audit's fix F1 (a scratch tree), the four plan-handle shapes on lite's TEST-BODY door are all
refused by the test planner's body-class rule, before the planner's sentence is reached: "the program road does not
plan this body: no class admits the body [declares-test-data,last-query]". The four shapes are an executed plan's
values, an executed plan whole, a handle, and a navigated handle.

With the check F1 deleted, they were refused by S427's sentence. The product's door answers the values with the
query's rows without Y, and refuses the three others by the planner's sentence: S427's until the audit of the
follow-ups, the plan's own since its F-3 (`NativeFn.PLAN_NOT_A_VALUE`). With Y, both doors refuse all four at TYPE
(S427), which the branch's tests pin.

## 7. What a "no" to commit Y takes (one mechanical change)

Y (`a5406b38`, lite's edition refuses `executionPlan` where it is typed) is one commit, but later commits pin it, so a
`git revert a5406b38` alone does not build green. A "no" from the user is this change, in one commit:

1. `git revert a5406b38`. It deletes `compiler.spec.edition.PlanHandles`, its call in `Typer`, `PlanHandleEditionTest` and
   its line in `core/edge_tests.bzl`. It returns BodyRouterParityTest's two classification checks, DatabaseHalfDe5Test's
   refusal and ElementConsumptionTest's plan-handle checks to lite's edition, where `executionPlan` types again without Y.
   The file below conflicts and takes the hand-edit given.
2. `core/src/test/java/com/legend/integration/PlanHandleOnLitesDoorTest.java` (pinned by F6, `65abd8dc`): the helper
   `refusedByName` pins the PLANNER's refusal, `NotImplementedException`, its exact class and
   `NativeFn.NOT_A_USERS_TO_CALL`, with no phase. The values test becomes `theValuesOfAnExecutedPlanAreItsQuerysRows`: the
   rows `Ann` and `Bob` as a set, X's version.
3. `test-runner/src/test/java/com/legend/integration/PlanHandleOnLitesTestDoorTest.java` (F1, `176f8d05`): all four tests
   pin the body-class rule's refusal, a `NotImplementedException` whose message begins "the program road does not plan
   this body: no class admits the body [declares-test-data,last-query]". That is the measured answer without Y; its
   javadoc says so.
4. The parser-equivalence floor (`d10f2094` and `1b5a7116`), in
   `parser-equivalence/src/test/resources/com/legend/equivalence/ratchets.tsv` and `PeRatchets.java`'s HISTORY:
   - `own_corpus.matched` 3411 -> 3405;
   - delete the history line "3396 -> 3402" (Y's test model);
   - re-read the line "3402 -> 3405" as "3396 -> 3399" (the audit fixes' models), and the line "3405 -> 3411" as
     "3399 -> 3405" (the second audit's follow-ups' models);
   - then `bazel run //parser-equivalence:update_ratchets`.
5. Text:
   - S427's lite cell in `docs/SEMANTICS_REGISTER.md` loses its paragraph "PENDING THE USER'S WORD (build 3's commit Y
     ...)";
   - `NativeFn.NOT_A_USERS_TO_CALL`'s javadoc loses its clause on `PlanHandles`;
   - this record's sections 5 and 6 lose their Y clauses.

Nothing else pins Y. Without it, these stay as they are: the corpus (no verdict and no message moved by Y on either lane),
the guards (no row moved by Y), compatibility's `PlanHandleAtACompatibilityDoorTest` and `ElementConsumptionEditionTest`
(both legend-pure's edition, which admits the handle either way), and the new sentence for a plan executed with values.

## 8. Corrections to build 3's commit messages (they cannot be edited)

- `d10f2094` attributes the spec ratchet's `implementation.kinds.Intrinsic` 841 -> 843 to "between a5542f5b and d0dd56e:
  X, Z and the two merges". That is wrong. The two natives come from `0784e1c7` (C10 and C11: `dateTimeTextAsPure`,
  `formatAsPure`), an ancestor of `a5542f5b`. The count was stale before build 3 began; build 3 only regenerated it (the
  second audit of its fixes, 2026-12-04).
- `9bb12d0f`'s note on the door's pin said "not yet measured by the guard here". The guard measured 864 on the merged head
  (`0beacdea`), and the note now says so.
- `eb068a9a`'s message gives the parser-equivalence floor after a revert of Y as 3405 -> 3399. Those were the numbers
  before the second audit's follow-ups (`d1057719`) raised the floor to 3411 with their models. The right numbers are
  3411 -> 3405, as section 7 says (the audit of the follow-ups, its F-6).
- `eb068a9a`'s section 7, as it was written, said `PlanHandleOnLitesDoorTest` conflicts in a revert of Y. It does not: a
  revert of `a5406b38` on this branch auto-merges it, and its one conflict is in `ElementConsumptionTest`, whose javadoc
  `eb068a9a` edited over Y's lines (the audit's F-5). Section 7 now says what a revert takes, measured.

## 9. Pending the user's word, added by the second audit of the fixes (2026-12-04)

- The toDDL narrowing (commit Z). A toDDL call whose arguments come through a `let` or a helper was answered at a
  compatibility door after inlining until Z; it is refused by name there now. That is a narrowing at legend-engine's own
  door that no row rules, marked pending in S427's cell.
- The generator's flavour as a typed variant: off this branch since the audit of the follow-ups (F-1), one commit on
  `claude/build3-flavour-f4703r` with its +2 on count 9 (section 3). This branch's count 9 is 1,368.
- A plan executed with parameter values now has a sentence of its own (`StepAfterInlining.PLAN_VALUES_NOT_BOUND`). It is
  lite's gap, not a ruled refusal; no corpus test reaches it.
