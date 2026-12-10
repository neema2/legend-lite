# Independent audit of batch A (2026-12-03)

*An independent audit of `git diff 0784e1c79 5cc7c34f6` (batch A: the scratch branch `claude/c07-wip-z7trsb`), by a
subagent (Opus, high effort) given the one-seam goal and the diff and none of the author's conclusions; read only, no
build. Asked for by the user ("Run an independent audit of batch A ... Give it the one-seam goal and the diff, never
your own conclusions. Fix what it finds."). Its report is below as returned; this head says what the working session
measured beside it and what was done about each finding.*

## What the guard measured, beside the auditor's grep

The auditor could not run the guard, so its "before" column is a grep estimate. The working session ran
`OneSeamLedgerTest` on the base (`0784e1c79` with the guard's files) and on batch A:

| | Base | Batch A |
|---|---|---|
| Hooks | 31 | 33 |
| Call sites | 315 | 297 |
| "What am I" methods | 22 | 21 |

Hook by hook, only these differ: `planner.UpstreamPlans` 15 -> deleted; `planner.AfterInlining` new, 6;
`testplan.UpstreamPlans` new, 7; `compiler.spec.NativeDispatch$Routine` new, 1; `database.PlanStyle` 34 -> 17. So the
plan-text decision went from 15 call sites to 14, and the other 17 that left were the same facet asks counted a second
time under `PlanStyle`. The audit's verdict stands on the measurement: **batch A moves the decision; it does not
consolidate it.** The one flag that left is `EditionRows#generatedTimestampsToTheSecond` (C13 as data).

## The decision this led to (the user and the working session, 2026-12-03)

Batch A is NOT landed as a milestone. It is the working base on its scratch branch, with the truth fixes below; nothing
goes to the step branch until a piece is in its final form -- proven by a spike, measured on the corpus, independently
audited (the user: "is landing A even the right thing to do? or should we take over and do everything properly").
Three reasons: it does not move the goal (above); part of it is scaffolding the real work deletes (the do-nothing
objects `NoEngineTestText.NONE` and `NoUpstreamPlans.NONE`, the harness's `Edge.NONE` and `Edge.COMPATIBILITY`
bundles); and it has only ever run the focused round, which has no corpus lane.

## What was done about each finding

| Finding | Done |
|---|---|
| 1. "Consolidated" claimed, not met | The claims are retracted (2, below) and the numbers above lead every report. The pieces are redone by spikes, not landed |
| 2. "No call site added" (plan 0a); "10 call sites to 1" (`EditionReadsLedgerTest`); C07a/b "gone" by a rename | Plan 0a corrected with the measured base. The ledger's comment now says "10 reads by this ledger's measure to 1 ... by the one-seam guard's measure 15 call sites to 14 -- moved, not consolidated". `OneEditionFinishLineTest` has a live row for what took the facet's place, `planner.AfterInlining`, kept (the fifth place) |
| 3. "The harness alone" installs the step; the refusal names test machinery to a product user | Every such statement now says who installs it: the two door definitions that run legend-engine's and legend-pure's own tests (`compat.HarnessDoor`, `compat.EngineProjectAudience`). The refusal sentence is restored to the wording ruled on 2026-11-26 ("... and so does this door"), so the pure/v1 golden (`pure_v1_sql_text.tsv`) is the base's again: no answer moved there |
| 4. Answers moved with no row | Owed to the user before anything lands: the test-data route's line order; H2's `JSON_ARRAYAGG` null order (F9), which also needs a test. `toSQLString` over a database type that cannot be read is already in register S427's row |
| 5. `EdgeOnlyMembersTest` grew by 9 entries | Not landed. Whether those reaches stay is decided by spike 4 (the step after inlining as one call with a narrow contract) |
| 6. `OneSeamLedgerTest`'s blind spots; its bite test | The guard's measure is replaced by the scoreboard spike (calls from outside a hook's place), which covers function-typed parts, install points and concrete superclasses, and whose bite test fails the pinned assertion |
| 7. Guards weakened | `allowEmptyShould(true)` on the facet rule narrowed to the one kind no class implements (`ArchitectureTest.LAMBDA_ONLY_FACETS`). The emptied `HookRulingTest` lists and the planner entry for `PlanEnv#planRows` are not landed; spike 4 decides them |
| 8. `TestDataRoutes.routesText` re-parses the product's text | Open: revisit with the route (typed rows, or at least a header check) |
| 9. `BodyRouterParityTest`'s golden comes from the harness under test | Open |
| 10. `JavaEvalLedgerTest` ceilings raised (AggAwareActivities +24, FramePlanner +6, EnginePlans +44) | Each carries its dated reason; listed here for the user. The first two repair pins that already-pushed C15 and C12d left red |
| 11. A `TestDoor.planned` overload for tests alone | Open; note that the contract count's 1366 does not depend on it (`testplan.NoUpstreamPlans` reaches `StepAfterInlining.REFUSING` too) |
| 12-14. Dead `LitePrinting` constants; `SeedSqlForms`' refusal order; the harness parts as function values | Open, small |

## The auditor's report, as returned

**The numbers:** hooks 33 (base est. ~32; target 4); call sites 297 (base never measured by the guard; target 4). Batch A does not move either number towards the target. The decision moved, it was not consolidated.

### 1. Hooks and call sites, before and after (grep-based; the guard was never run on the base)

| Hook | Before | After |
|---|---|---|
| Total hooks (guard's own count) | ~32 | 33 |
| planner.UpstreamPlans | ~11 (8 direct + 3 wrapper callers) | deleted |
| planner.AfterInlining (new) | - | 6 (1 direct in StepAfterInlining.handed + 5 callers of handed) |
| testplan.UpstreamPlans (new) | - | 7 (TestPlanner 2, SeedSqlForms 2, TestExecution 2 via static wrapper, BodyDriver 1) |
| NativeDispatch$Routine (new, edge lambdas) | - | 1 |
| Plan-text decision, total | ~11 | 14 |
| PlanStyle | ~30 | 17 (the lost ~13 were the facet asks, largely the same lines re-counted under the new hooks) |
| EngineTestText | ~15 | 15 (only null checks became NoEngineTestText.NONE) |
| Install sites of AfterInlining (PlanEnv.withAfterInlining) | n/a | 7, not counted |

### 2. Findings, most severe first

#### MUST-FIX before landing

1. **"Consolidated" is claimed but not met.** Hooks went from about 32 to 33 and plan-text call sites from about 11 to 14. Seven install sites and the function-typed fields that thread AfterInlining (PlanEnv, ProgramKinds#afterInlining default, ProgramFrames, ProgramState, TestKinds, TestDoor.planned, PlanningOptions) are hooks by AGENTS' definition and go uncounted. The do-nothing objects NoUpstreamPlans.NONE, NoEngineTestText.NONE and StepAfterInlining.REFUSING replace nulls, which AGENTS names "not consolidated". Rule: the one-seam goal. Fix: report the numbers honestly; do not call C07 done. (F-c, F-d, F-i, F-r)
2. **Unsupported claims in the docs.** Plan §0a's "No call site added" has no before-measure. EditionReadsLedgerTest's "10 call sites to 1" contradicts the guard's own 6 + 7. OneEditionFinishLineTest marks C07a/b gone because the anchor class was renamed (CORE_TO_GO 5->3), yet the mechanism lives on as planner.AfterInlining with no core row. Rule: proof is a number; guard files are load-bearing. Fix: anchor the C07 row on AfterInlining and retract the claims. (F-i, F-j, F-k)
3. **False "harness alone" statements, one of them user-facing.** compat/EngineProjectAudience.java:52 also installs EnginePlanTexts. These are wrong:
   - S427 (docs/SEMANTICS_REGISTER.md:287);
   - the AfterInlining javadoc at lines 15 and 27;
   - EnginePlans:223;
   - the refusal sentence at StepAfterInlining.java:65, which is pinned in pure_v1_sql_text.tsv and names test machinery to a product user.

   Fix: correct S427 and the javadoc, and reword the refusal without "the tests' harness". (F-u, F-g)
4. **Answers moved with no register row or posting:**
   - (a) The test-data route's line order now follows the product's row order and lite's column order (TestDataPlannerTest:190). Handoff §7 item 1 still lists it as pending.
   - (b) The H2 JSON_ARRAYAGG null order (H2.java:1242-1248, b9ca07a1), with no pinning test.
   - (c) toSQLString with an unreadable database type: it defaulted to H2 and is now refused.

   Rule: upstream-fidelity tenet ("a divergence that is not a row is a defect"). Fix: post (a) and (c) to the user, add rows, and add a test for (b). (F-f, F-h, F-v)
5. **Guard growth not ruled by the user.** EdgeOnlyMembersTest grew by 9 entries (net +8), and handoff §7 item 5 says they are not yet posted. Rule: guard files are load-bearing. Fix: post them, or remove the reaches. (F-n)

#### SHOULD-FIX

6. **OneSeamLedgerTest's blind spots.**
   - It discovers only hooks that edge or compat classes implement. ProgramKinds, which carries the harness step into core's planner, is invisible, and the AGENTS clause "every type a door installs" is not implemented.
   - Only abstract superclasses count, so HarnessText's subclassing of concrete dialects is not seen.
   - A call through the concrete implementing type is not seen.
   - The static-wrapper rule can be gamed both ways.
   - The bite test never fails the pinned assertion and never exercises the indy/lambda path.

   (F-a, F-b, F-s, F-t)
7. **Guards weakened.**
   - allowEmptyShould(true) and the PRODUCT_FACET_OBJECTS exemption in ArchitectureTest.facetImplementersAreTheEdges (:1833-1844); the rule can pass vacuously, and REFUSING is a method ref it cannot see.
   - HookRulingTest's RULED lists are now empty for the 4 hooks touched, so the check at :619 is vacuous.
   - theProductStyleRefusesEveryFacetAsk and two PlanStyleFacetsTest tests were deleted.
   - PLANNER_ENTRIES was widened to give the edge PlanEnv#planRows.

   (F-l, F-m, F-w, F-z)
8. **TestDataRoutes.routesText re-parses the product's text.** A hand-written CSV reader consumes the header unchecked, reorders cells and cuts timestamps by substring. Its empty-table test is `columns>1 && startsWith("\n")`, and a single-column "-----" cell misparses. The same legend-engine timestamp spelling is also written in SQL (DateFmt.SECONDS via EditionRows) on the test-runner path. That gives two mechanisms for one spelling and a re-parse of typed output (print rule / tenet 3). Fix: route from the typed rows, or at least check the header. (F-e)
9. **The BodyRouterParityTest golden is now produced by the harness under test.** It parses "actual:" from an assert failure, so the parity test is self-referential. (F-p)
10. **JavaEvalLedgerTest raised with no user word cited:** AggAwareActivities +24, FramePlanner +6, EnginePlans +44, BodyDriver and BodyPlanner went down. (F-o)
11. **The TestDoor.planned overload defaults to REFUSING for tests only.** It caused the CoreContractLedger bump to 1366. Fix: have the tests pass it. (F-q)

#### NOTE

12. **Dead code and a duplicate.** The LitePrinting.INSTANCE and TO_THE_SECOND constants are unused in main, and TestDataRoutes:349 re-spells ISO_NANO_Z. LitePrinting's STRFTIME expansion duplicates DateTimeText. (F-x)
13. **SeedSqlForms runs the CSV form before it refuses an unresolved database.** (F-y)
14. **Harness parts are behaviour-equivalent but are new function-typed hooks.** HarnessDoor.harnessStyle is still nullable. (F-aa)

### 3. Answers that moved

- **The test-data route's line order:** now the product row order (TestDataPlannerTest:190). Unregistered.
- **The H2 null order in JSON_ARRAYAGG:** NULLs move from first to last for an ascending key. Unregistered and untested.
- **toSQLString and the DDL texts at the query door, in UPSTREAM style:** now refused. They were a plan constant before (ProductStatementsTest, ProductStatementsEdgeTest).
- **toSQLString with an unreadable database type:** now refused; it defaulted to H2 before.
- **setUpDataSQLs with an unresolved database:** now refused; it fell back to CsvSeed.sqls before.
- **The pure/v1 plan.ddl error sentence** (pure_v1_sql_text.tsv:6) and the DatabaseHalfDe5Test message.

### 4. Claims the code does not support

- "No call site added" (plan §0a): there is no before-measure, and the grep shows about 11 -> 14.
- "10 call sites to 1" (EditionReadsLedgerTest).
- "C07a/C07b deleted" (OneEditionFinishLineTest): the class was renamed and moved.
- "The harness alone installs the step" (S427, the AfterInlining javadoc, EnginePlans, the user-facing refusal): EngineProjectAudience installs it too.
- "Finds every type a door installs" (AGENTS, about OneSeamLedgerTest): it finds only edge- and compat-implemented types.
- "Neutral step, statement -> statement": the step also writes into env.planRows().

### 5. What was not checked

- No build or test run (forbidden). The pins (297, 33, 21, ledger numbers) were checked by arithmetic, not by running them.
- ArchUnit's attribution of lambdas and the indy sites was not verified by execution.
- The base was never measured with OneSeamLedgerTest, so the "before" counts are grep estimates.
- The PCT and corpus effects of the new refusals (toSQLString default, setUpDataSQLs).
- compatibility/test-harness EdgeHearing and Appeals were not read line by line.
- docs/ map and audit-record files other than the handoff, the plan §0a and S427.

## The auditor's running findings (F-a to F-aa), as written while it read

F-a. OneSeamLedgerTest only discovers hooks implemented by classes in com.legend.edge./com.legend.compat. (OneSeamLedgerTest.java:49-85). AGENTS.md claims it finds "every type the edge, compatibility or the harness implements, and every type a door installs" -- the second half is not implemented. Hooks implemented only inside the test runner or core (ProgramKinds, implemented by testplan.TestKinds and carrying the harness's AfterInlining into core's planner via ProgramKinds#afterInlining) are invisible.

F-b. OneSeamLedgerTest counts any static method that contains a hook call as a "wrapper" (lines 107-109) -- so a large static planner method (e.g. TestPlanner's plan method holding options.upstreamPlans().check(typed)) makes all its callers "call sites"; and an instance wrapper hides callers. Count is gameable both ways (static->instance lowers it).

F-c. The function-typed fields/params that carry AfterInlining (PlanEnv.afterInlining, ProgramFrames.afterInlining, ProgramKinds#afterInlining default, TestKinds.afterInlining, TestDoor.planned param, Seeds.ddlTexts param, PlanningOptions.upstreamPlans) are "hooks" by AGENTS' definition ("function-typed field or parameter") but count as one interface in the guard; the install sites (PlanEnv.withAfterInlining: ProductStatements:142, Seeds:153, DatabaseAsserts:474, TestKinds:208/286/363, BodyDriver:81 = 7) are not counted.

F-d. NoEngineTestText.NONE / NoUpstreamPlans.NONE / StepAfterInlining.REFUSING: null-check -> do-nothing object. EngineTextGates still has the same 5 hook calls (isRoot, reachesUpstreamText, armFor, notAConstant, why) -- no call site removed. By AGENTS' own definition "a do-nothing object in place of a null is not consolidated".

F-e. TestDataRoutes.routesText now re-parses the product's CSV-like text with a hand-written RFC-4180 reader (TestDataRoutes.java record()/line()), re-orders cells and cuts timestamps by substring (toTheSecond: cell.substring(0,10)+" "+cell.substring(11,19)). Header line is consumed unchecked (line(text, at, null, t)), so a column-order drift between the product text and Planned.tables().columns() would silently mis-assign cells. Parallel to the test-runner path, where the same legend-engine timestamp spelling is written by the database (STRFTIME DateFmt.SECONDS via EditionRows.generatedTimestampText) -- two mechanisms for one spelling.

F-f. Answer moved: test-data route's line order within a table (now the product's row order by lite's column order). No register row in docs/SEMANTICS_REGISTER.md in the diff (only S427 changed). Handoff §7 item 1 lists it as pending user decision.

F-g. Answer moved: pure/v1 golden error message for plan.ddl (core/src/test/resources/edge/pure_v1_sql_text.tsv:6) now says "no door answers them ... the tests' harness alone answers its own tests' calls" -- a user-facing message that names test machinery. Register S427 updated.

F-h. EnginePlans.toSqlString: an unreadable database type was defaulted to H2 (ENGINE_TEST_DATABASE); now refused by name. Answer moved (tests that relied on the default would now fail); recorded only in plan text, handoff §7 item 5.

F-i. Docs claim "No call site added" (plan §0a step 2) but no before-reading of OneSeamLedgerTest exists (first reading taken on batch A). Unproven. My grep: direct calls into the plan-text hooks went 8 (planner.UpstreamPlans: BodyPlanner 2 ddlText, PlanAllocations planRows, PlanTextRoutines routineText, BodyDriver generatedTestDataPlan, SeedSqlForms 2, Seeds ddlText) -> 5 (AfterInlining.statement 1 in StepAfterInlining.handed; testplan.UpstreamPlans: TestPlanner check + afterInlining, SeedSqlForms 2); but StepAfterInlining.handed (a wrapper) is called from 5 places and PlanEnv.withAfterInlining installs the hook at 7 places (ProductStatements:142, Seeds:153, DatabaseAsserts:474, TestKinds:208/286/363, BodyDriver:81) plus ProgramKinds/ProgramFrames/ProgramState/TestDoor/TestKinds/PlanningOptions threading. Net: decision moved, not reduced.

F-j. EditionReadsLedgerTest comment "10 call sites to 1" (core/src/test/java/com/legend/EditionReadsLedgerTest.java, the C07 rows) contradicts OneSeamLedgerTest's own measure: AfterInlining 6 + testplan.UpstreamPlans 7.

F-k. Core census (OneEditionFinishLineTest) marks C07a/C07b gone (CORE_TO_GO 5->3) because the anchor class planner.UpstreamPlans was deleted; the mechanism lives on as planner.AfterInlining (a new core hook interface threaded through PlanEnv/ProgramKinds/ProgramFrames) plus testplan.UpstreamPlans. System census adds C07 as Fate.HARNESS_HOOK (not "leaves"), SYSTEM_TO_GO 5->3. Rename/relocation counted as deletion; core census has no row anchored on AfterInlining.

F-l. allowEmptyShould(true) added to ArchitectureTest.facetImplementersAreTheEdges (core/src/test/java/com/legend/ArchitectureTest.java:1844) for ALL kinds (AfterInlining, testplan.UpstreamPlans, EngineTestText): the rule passes vacuously if every implementer is deleted or is a lambda/method ref; the product's own StepAfterInlining.REFUSING is a method ref, invisible to it (HookLambdasTest covers lambdas in product classes). Also PRODUCT_FACET_OBJECTS exemption (NoUpstreamPlans, NoEngineTestText) widens the rule. Dated "INTERIM", but a weakening.

F-m. HookRulingTest: RULED entries for AfterInlining, testplan.UpstreamPlans, EngineTestText, TextCollector now List.of() (no product call checked); theProductStyleRefusesEveryFacetAsk and PlanStyleFacetsTest's two tests deleted. Replacement onlyTheHarnessesDoorInstallsThePlanTexts only checks HarnessDoor rows (EngineProjectAudience covered elsewhere by SystemArchitectureTest.aDoorsPartsAreInstalledByTheDoorsAlone).

F-n. EdgeOnlyMembersTest grew by 9 entries (net +8: withUpstreamPlans x2, NativeDispatch#stage, Routine#value, RoutineCall ctor/of x2, QueryParameters#of, Declared#type). Handoff §6 says these rising need the user's word; handoff §7 item 5 lists them as not yet posted. Unruled growth.

F-o. JavaEvalLedgerTest raises: AggAwareActivities 226->250, FramePlanner 166->172, EnginePlans 726->770 (two dated notes 726->763, 763->770); dated, but no user word cited (earlier raises cite one); they repair the step branch's already-red census.

F-p. BodyRouterParityTest.productText now derives the golden by running the harness itself (a failing assertEquals at the corpus door) and string-parsing "actual:" out of the failure text; previously the golden came from the product query door. The oracle is now the code under test -> the parity tests (4 call sites) became partly self-referential.

F-q. TestDoor.planned 10-arg overload defaults AfterInlining to StepAfterInlining.REFUSING (commit 3b207337) -- used only by tests (VerdictIdsTest via shorter overloads); the CoreContractLedger bump 1365->1366 exists only to expose REFUSING for this default.

F-r. New hook: NativeDispatch$Routine. EnginePlans (core/src/main/java/com/legend/edge/EnginePlans.java) now builds the plan-text routines as lambdas of NativeDispatch.Routine inside the edge. At base those routines were core's PlanTextRoutines. By the guard's own discovery (an indy type in an edge constant pool), Routine is now a hook with 1 call site. Batch A added a hook while claiming to remove one.

F-s. Blind spot in the guard: only ABSTRACT superclasses count as hooks (OneSeamLedgerTest hooks()). compat.HarnessText.DuckDb and Postgres subclass the concrete product dialects and override them per door, so the harness's dialect behaviour is a hook the guard cannot see. A call made through a concrete implementing type (owner = the implementation, not the interface) is also not counted.

F-t. Bite test gaps: theGuardSeesAPlantedHookItsCallsAndItsFlag checks only the counting helpers on planted classes. It never shows that the pinned assertion (HOOK_CALL_SITES / WHAT_AM_I) fails on a planted extra site, and it passes empty constant pools, so the lambda/indy discovery path (the one that finds AfterInlining's and Routine's lambdas) has no bite.

F-u. False "harness alone" claims. Code: compatibility/test-runner/src/main/java/com/legend/compat/EngineProjectAudience.java:52 installs .withUpstreamPlans(EnginePlanTexts.INSTANCE) for a legend-engine project's own tests (a door that is not the harness), as well as HarnessDoor.java:364. These texts say "the tests' harness alone" or "only the tests' harness's door installs one":
 - docs/SEMANTICS_REGISTER.md:287 (S427);
 - planner/AfterInlining.java:15,27;
 - edge/EnginePlans.java:223;
 - StepAfterInlining.java:65, a USER-FACING refusal sentence, which also names internal test machinery in a product error (pinned by core/src/test/resources/edge/pure_v1_sql_text.tsv).
EngineProjectAudience's install is unchanged in behaviour from base. The ruled claim is what is wrong.

F-v. Answer moved, with no register row and no test: H2's JSON_ARRAYAGG with ORDER BY (core/src/main/java/com/legend/sql/dialect/H2.java:1242-1248, commit b9ca07a1, "F9") now writes NULLS LAST / NULLS FIRST explicitly through sortKey. Before, the session decided, and lite's H2 sessions order NULL low. Lite's H2 answer for an ascending ordered list aggregate over NULLs moves (NULLs move from first to last). This is a consistency fix, matching AnsiSqlRenderer.sortKey, but no test pins it and nobody posted it as a moved answer.

F-w. The step mutates planner state. EnginePlans.answered, the AfterInlining step installed by the harness, registers plan-handle rows into env.planRows() (ArchitectureTest PLANNER_ENTRIES was widened to grant planner.PlanEnv#planRows() to the edge). The "neutral step after inlining" described in the docs (statement -> statement) also writes into the planner's environment, so its contract is wider than its signature. That is an edge -> planner-internal reach the guard list was widened to allow.

F-x. Dead code and duplication: LitePrinting.INSTANCE and LitePrinting.TO_THE_SECOND are referenced only in comments in main (PureText:137, TestDataRoutes:53, EnginePlans:215) and used only by tests. TestDataRoutes:349 hardcodes LitePrinting.of(DateFmt.ISO_NANO_Z), a second spelling of LitePrinting.INSTANCE. LitePrinting now always writes CASE IS NULL ... STRFTIME(x, ISO_NANO_Z), which duplicates DateTimeText's DATETIME_TO_TEXT expansion: two writers of lite's date-time text.

F-y. SeedSqlForms (F11): an unresolved database is now refused, not defaulted to CsvSeed.sqls (good: invariant 4). But in the records branch, an unresolved database still evaluates the CSV form before it refuses (work before the refusal; the order is wrong, not the answer).

F-z. HookRulingTest:619 iterates RULED. For AfterInlining, testplan.UpstreamPlans, EngineTestText and TextCollector the lists are now List.of(), so the "a product call is refused naming the compatibility edge" check runs zero times for exactly the hooks batch A touched.

F-aa. Harness parts (compat/Harness.java, HarnessDoor.java): I checked the replacement of the door booleans by parts (Sending, Function<HarnessDoor,PlanStyle>, the arm, the UnaryOperator marks) row by row; it is behaviour-equivalent. But each part is a new function-typed field: a hook by AGENTS' definition. HarnessDoor.Edge.NONE / COMPATIBILITY are bundles that act as mode labels, and harnessStyle is still nullable (LITE holds null and the throw happens at read time).

---
