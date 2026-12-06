// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * EVERY READ OF THE EDITION AFTER THE TYPE-CHECKER, OVER THE WHOLE SYSTEM (the one-edition program's E-1, 2026-12-01):
 * the core's {@link EditionReadsLedgerTest} reads the core's and its edge's jars; this subclass is run by
 * compatibility's guard target, whose jars are every module's, and adds the test runner's and compatibility's reads of
 * the edition's carriers. It inherits every check.
 */
class SystemEditionReadsLedgerTest extends EditionReadsLedgerTest {

    /** "reader -> Carrier.member" -> its call sites, measured 2026-12-01 on {@code main} at {@code ffe5acf73}: 25 kinds,
     *  28 call sites. 28 -> 25, E-2 (2026-12-01): the test planner's reading with no compile check takes
     *  SpecCompiler.unchecked, not CrossTypeRule.AS_WRITTEN (1), and the two calls of the door's helpers
     *  (PureComparisons.asPures, EngineComparisons.asTheDatabases) counted while those classes were settings (2). 22 -> 88
     *  kinds, 25 -> 102 call sites, L1 (2026-12-02): the carriers widened to the census's harness mechanisms, nothing
     *  moved but the count. L3 (2026-12-02, P7 reworked), 3 call sites and 2 kinds fewer: the host judge's equality
     *  is the function the body's plan names (testexec.HostEquality), so Equality's two reads of the forms' number
     *  rule (HostForms.exactNumbersByValue) went, and the run's forms are read once where the run builds its rules
     *  (BodyRun, 1 -> 2), not where the host judge judges (HostJudgments, 1 -> 0). L4 (2026-12-03), 1 call site fewer:
     *  the harness's text no longer delegates the style's facet(kind, refusal), deleted with census C08. B1a (2026-12-06):
     *  database.PlanStyle's rows counted until PlanStyle is deleted (the user's ruling that day, quoted beside them). */
    private static final Map<String, Integer> SYSTEM_READS = Map.ofEntries(
            // the test door and the test planner (the test runner's)
            // (testplan.BodyDriver -> database.PlanStyle.facet, 2, and -> planner.UpstreamPlans.generatedTestDataPlan, 1;
            // testplan.SeedSqlForms -> database.PlanStyle.facet, 2; testplan.Seeds -> database.PlanStyle.facet and
            // -> planner.UpstreamPlans.ddlText, 1 each: gone 2026-12-03, the one-edition program's L7, census C07a and C07b, the user's "Yes to the first two" -- the harness's plan
            // texts are its door's input, read from the run's options, below; 7 call sites to 3)
            // the harness's plan texts, its door's input (C07, 2026-12-03): the seeds' setup SQL in legend-engine's text
            // (re-keyed from planner.UpstreamPlans)
            Map.entry("testplan.SeedSqlForms -> testplan.UpstreamPlans.engineSeedSql", 1),
            Map.entry("testplan.SeedSqlForms -> testplan.UpstreamPlans.engineSeedSqlFromRecords", 1),
            // (testplan.TestPlanner -> testplan.UpstreamPlans.afterInlining, 1, the step after inlining the test planner
            // installed: gone 2026-12-04 with the step, build 3 of the one-edition program's commit Z; a down move)
            // (testplan.TestPlanner -> database.ConnectionData.DECLARED, 1: the judge's link to the audience, census C26,
            // deleted 2026-12-02 by L8 -- rule 4 held where the judge is chosen, the doors' one definition)
            // (testplan.TestPlanner -> database.PlanStyle.twoForm and -> testdatagen.LitePrinting.INSTANCE, 1 each: the
            // generator's printing asked of the style, deleted 2026-12-03 by C13 of the one-edition program -- a fact of
            // the generator's code's edition, its node's)
            // compatibility: the harness's styles and the test bodies' door
            // (compat.HarnessText -> database.PlanStyle.facet: 2 -> 1 (2026-12-03, L4, census C08), then 1 -> 0
            // (2026-12-03, the one-edition program's L7, census C07a and C07b, the user's "Yes to the first two"): the style's facet deleted, the harness's delegation with it)
            // (compat.HarnessText -> database.PlanStyle.graphKeyDate and graphKeyString, 1 each: the style's graph keys deleted 2026-12-03, the one-edition program's L7, census C06, the user's rulings of that day: a key with arguments is the property call as Pure writes it on every door, and legend-engine's presenter re-spells it, edge.Presenter#engineKeys; a down move)
            // + (2026-12-03, the one-edition program's L7, census C12d, the user's "Connection - okay": an object
            // reference's connection is the door's connection data, which the harness's style passes on from the edge's;
            // a two-form kind's form until then, read through twoForm, lowering.LoweringForms)
            // (compat.HarnessText -> database.PlanStyle.objectReferenceConnection, 1: build 4 of the one-edition program, 2026-12-04: the harness's style, HarnessText.Style, deleted -- the harness hands the edge's connection data its writers; a down move)
            // (compat.HarnessText -> database.PlanStyle.twoForm, 1: build 4 of the one-edition program, 2026-12-04: the harness's style, HarnessText.Style, deleted -- the harness hands the edge's connection data its writers; a down move)
            // (compat.HarnessText -> database.PlanStyle.withWriters, 1: grown with build 4 of the one-edition program,
            // 2026-12-04, pending the user's word, 2 -> 1 with its audit's fix 2, and gone with the setup-SQL build, 2026-12-05, HarnessText deleted;
            // a down move)
            // L1 (2026-12-02, the one-edition finish line): the test runner's and compatibility's reads of the census's
            // harness mechanisms -- the test audience (C30), the run hook and its hearing (C28), the ledger recorder
            // (C27), the engine-text arm and its collector (C09), the host judge's forms (C29), the corpus's catalog
            // option (C40), the one-form JSON grammar (C42), a side's shape asked with a style (C43), the raw-SQL hook
            // (C04) and the writer hooks (C35): 66 kinds, 77 call sites, L8's ground
            // 2026-12-04, the one-seam program's build 1 (a shrink, 24 kinds, 28 call sites): the old SQL-text arm, its
            // gates and collector, its installation in a run's options (the harness's parts, NoEngineTestText and
            // EdgeEngineTestText, ExecuteOptions/PlanningOptions.withSqlTextArm and sqlTextArm) and the hold (EdgeHearing's
            // listener, writing, decide and afterFailure; Appeals.hold and .listener) deleted. The corpus's door recognises
            // such an assert (compat.SqlTextAtTheDoor), handed the referee and the listener by the hearing, no carrier read
            Map.entry("compat.AppealRun -> compat.Appeals.<init>", 1),
            // (compat.Appeals -> compat.CompiledPureHostForms.INSTANCE and compat.ProjectRun -> the same, 1 each: gone
            // 2026-12-03, the one-edition program's L7, census C29b -- each hearing words a caught error itself, and the
            // hook type HostForms is deleted; testexec.BodyRun -> testexec.HostForms.caught, testexec.HostRules ->
            // testexec.LiteHostForms.STRICT and testexec.NoEdgeRun -> testexec.LiteHostForms.STRICT, 1 each, went with
            // it, and BodyRun reads the hearing once, for a caught error's words, not twice)
            // L8, defect F01 (2026-12-02): a legend-engine project's tests run compat.ProjectRun, which prints a side at the
            // edge (compat.EngineProjectAudience -> compat.CompiledPureHostForms.INSTANCE and -> testexec.NoEdgeRun.with,
            // 1 each: gone)
            Map.entry("compat.EngineProjectAudience -> compat.ProjectRun.INSTANCE", 1),
            // L4 (2026-12-03, defect F09; item 22 (5) of the plan of record, "tests yes", its pins by kind under item 22
            // (3)): a legend-engine project's service tests run at legend-engine's door, its audience's one choice --
            // the audience and its three answers (admitted, edgeRun, options) in place of lite's edition and the
            // product's run (testexec.NoEdgeRun.NONE, 1: gone)
            Map.entry("compat.ServiceTestRunner -> compat.EngineProjectAudience.INSTANCE", 3),   // 1 -> 3 (the audit of build 4 (one-edition program), 2026-12-04, fix 5; GROWN,
            // the orchestrator's reading, 2026-12-04, of the user's "Okay" to batch 2 as it was put to them (FOR-THE-USER.md, "Batch 2 AS IT WAS PUT", row 10: "two rows in another"; reads in main code, not tests); this row was not named to the user by itself): planJson admits and plans as the run does, at legend-engine's project door
            // + (the audit of build 4 (one-edition program), 2026-12-04, fix 5; GROWN, the orchestrator's reading, 2026-12-04, of the user's "Okay" to batch 2 as it was put to them (FOR-THE-USER.md, "Batch 2 AS IT WAS PUT", row 10: "two rows in another"; reads in main code, not tests); this row was not named to the user by itself): planJson's admit and options, the door's
            Map.entry("compat.ServiceTestRunner -> compat.EngineProjectAudience.admitted", 1),
            Map.entry("compat.ServiceTestRunner -> compat.EngineProjectAudience.options", 1),
            // (compat.ServiceTestRunner -> result.ResultSink.execution, 1: the hook deleted 2026-12-03, L7's C35, the
            // user's "Yes on run id" -- the run's id a fact of every answer; a shrink)
            Map.entry("compat.ServiceTestRunner -> test.Audience.admitted", 1),
            Map.entry("compat.ServiceTestRunner -> test.Audience.edgeRun", 1),
            Map.entry("compat.ServiceTestRunner -> test.Audience.options", 1),
            Map.entry("test.PureTestRunner -> test.Audience.admitted", 2),
            Map.entry("test.PureTestRunner -> test.Audience.edgeRun", 1),
            Map.entry("test.PureTestRunner -> test.Audience.options", 1),
            Map.entry("test.TestObserver -> test.Audience.PRODUCT", 1),
            Map.entry("testdoor.ExecuteOptions -> testexecutionplan.NoEdge.NONE", 1),
            Map.entry("testdoor.ExecuteOptions -> testplan.PlanningOptions.catalogPreloaded", 1),
            Map.entry("testdoor.ExecuteOptions -> testplan.PlanningOptions.withCatalogPreloaded", 1),
            Map.entry("testexec.BodyRun -> testexec.EdgeHearing.caught", 1),
            Map.entry("testexec.BodyRun -> testexec.EdgeHearing.judged", 1),
            // (testexec.Equality -> testexec.LiteHostForms.STRICT and -> .equalDates, 1 each: no longer carrier reads
            // 2026-12-03, the one-edition program's L7, census C29b -- the hook type HostForms deleted, LiteHostForms is
            // the host judge's date rule on every route, no hook's implementation; a shrink)
            // (testexec.SideShapes -> result.ResultSink.execution, 1: gone with the hook, 2026-12-03, L7's C35; a shrink)
            // (testexec.TestRunner -> result.ResultSink.needsAPlan, 1: gone 2026-12-03, L7's C35 -- the test run's refusal
            // of a receiver that needs a plan, deleted with the question)
            // (testexec.TestRunner -> testexec.EdgeHearing.printedBoolean, .printedInteger, .printedLines and
            // .printedText, 1 each: gone 2026-12-04, the one-seam program's build C -- the four members are one, below)
            // one key where the four of the same caller and hook left (2026-12-04, the one-seam program's build C,
            // the user's word, 2026-12-04: "Okay I'm good with C"): the run hands a printed side's rows to the hearing once and
            // takes a typed answer back (testexecutionplan.PrintedAnswer); 4 reads -> 1
            Map.entry("testexec.TestRunner -> testexec.EdgeHearing.printed", 1),
            Map.entry("testexec.TestRunner -> testexec.EdgeRun.open", 1),
            Map.entry("testexec.TestRunner -> testexecutionplan.Edge.effectRan", 1),
            Map.entry("testexec.TestRunner -> testexecutionplan.Edge.records", 3),
            Map.entry("testexec.TestRunner -> testexecutionplan.Edge.seeded", 1),
            Map.entry("testplan.BodyDriver -> testplan.PlanningOptions.catalogPreloaded", 2),
            // (testplan.EffectPlanner -> sql.dialect.SqlDialect.raw, 1: gone 2026-12-05, the setup-SQL build, the raw arm
            // deleted -- the effect's statements routed by testplan.ForeignSql; a down move)
            Map.entry("testplan.TestDoor -> testexecutionplan.Edge.effect", 1),
            Map.entry("testplan.TestDoor -> testexecutionplan.Edge.records", 1),
            Map.entry("testplan.TestDoor -> testexecutionplan.Edge.seed", 1),
            Map.entry("testplan.TestDoor -> testexecutionplan.NoEdge.NONE", 1),
            Map.entry("testplan.TestPlanner -> testplan.PlanningOptions.catalogPreloaded", 1),
            // PlanStyle, COUNTED UNTIL DELETED (2026-12-06, B1a of the one-edition program): the relabel of these rows as
            // connection data dropped by the user's ruling, "agree on b - lets delete the code and remove that  from going
            // through all the pipleine at all!" -- PlanStyle is deleted by its own build; until then its reads count here
            Map.entry("testdoor.ExecuteOptions -> database.PlanStyle.PRODUCT", 1),
            Map.entry("testplan.BodyDriver -> database.PlanStyle.dialect", 1),
            Map.entry("testplan.TestDoor -> database.PlanStyle.PRODUCT", 1),
            Map.entry("testplan.TestPlanner -> database.PlanStyle.dialect", 1),
            Map.entry("compat.HarnessDoor -> database.PlanStyle.PRODUCT", 1),
            // COUNTED, not grown (B1a of the one-edition program, 2026-12-06): the equality function a body's plan names,
            // read off the spec compiler after typing (SpecCompiler.equalityFunction, a carrier member since B1a; the
            // theme-E spike's measure). B1b chooses it in the type-checker
            Map.entry("testplan.TestPlanner -> compiler.spec.SpecCompiler.equalityFunction", 1),
            // the doors defined once (the one-edition program's L8, 2026-12-02): the door definition's own reads of the
            // carriers -- a compatibility door's appeals and edge, lite's own door's product style and no appeal --
            // which PCT's and the corpus's tests made before, outside these jars: 4 kinds, 5 call sites, seen now
            Map.entry("compat.HarnessDoor -> compat.AppealRun.with", 1),
            Map.entry("compat.HarnessDoor -> compat.CompatEdge.<init>", 1),
            // L8's C09 (2026-12-02): the SQL-text arm installed by the door, no longer a facet of the harness's styles
            // (compat.HarnessText -> compat.EdgeEngineTestText.INSTANCE, 2: gone)
            // (compat.HarnessText -> database.PlanStyle.answers, testplan.EngineTextGates -> database.PlanStyle.answers and
            // -> database.PlanStyle.facet, 1 each: deleted with PlanStyle.answers, the same step)
            // (compat.HarnessDoor -> compat.EdgeEngineTestText.INSTANCE, 1: moved to the harness's own row, below)
            // the one-seam audit, 2026-12-03, the user's "we can do A" (batch A; a GROWTH of this ledger, RULED by the user
            // the same day: "Yes the 8 is okay as temporary" -- to leave with the harness's assert machinery, step 3 of
            // the handoff's section 5): the harness tables' flags replaced by parts -- each harness row names its arm (the product's,
            // which claims none, or the harness's), each door's Edge its plan text and arm; the options' defaults the
            // product's objects, never an absent hook; the test planner asks the run's plan text to check the body (the
            // product's refuses a plan handle). INTERIM under the one-seam goal: OneSeamLedgerTest counts these hooks
            Map.entry("compat.HarnessDoor -> testplan.NoUpstreamPlans.NONE", 1),
            Map.entry("testplan.PlanningOptions -> testplan.NoUpstreamPlans.NONE", 1),
            // (testplan.TestPlanner -> testplan.UpstreamPlans.check, 1: deleted 2026-12-04, the audit of build 3 of the one-edition program, its fix F1; a down move)
            // the harness's plan texts, installed by the doors (C07, 2026-12-03): the door definition's and legend-engine's
            // project door's
            Map.entry("compat.HarnessDoor -> compat.EnginePlanTexts.INSTANCE", 1),
            Map.entry("compat.EngineProjectAudience -> compat.EnginePlanTexts.INSTANCE", 1),
            // legend-engine's door for a test body built on the product's (L8, 2026-12-02, C30 option A, the user's word):
            // its body style and its body reader, defined once in compat.EngineProjectAudience
            // (compat.HarnessDoor -> compat.EngineProjectAudience.BODY_STYLE, 1: gone, the audit of build 4 (one-edition
            // program), 2026-12-04, fix 2 -- one value with the edge's connection data, PureText.ENGINE_CONNECTION_DATA, which
            // HarnessDoor reads in its place; a down move)
            Map.entry("compat.HarnessDoor -> compat.EngineProjectAudience.read", 1),
            // the judges a door allows, set by the doors (L8, 2026-12-02, the independent audit's finding 1)
            Map.entry("compat.HarnessDoor -> testdoor.ExecuteOptions.withJudges", 1),
            Map.entry("compat.EngineProjectAudience -> testdoor.ExecuteOptions.withJudges", 1),
            Map.entry("testdoor.ExecuteOptions -> testplan.PlanningOptions.withJudges", 1),
            // 2 -> 1 (2026-12-03, the one-edition program's L5, census C16b; a shrink): lite's door names the product's
            // style once, its harness style no longer a second case style beside it
            Map.entry("compat.HarnessDoor -> testexec.NoEdgeRun.NONE", 1));

    /** The test runner's carriers of a door's choice (the one-edition program's L1, 2026-12-02, the code census's rows
     *  C09, C26-C30, C40, C42, C43): the engine-text assert arm and its collector, the SQL-text ledger recorder, the run
     *  hook and its hearing, the host judge's forms, the test audience. Not C31, the plan's opaque compatibility data
     *  ({@code testexecutionplan.Extension}): its sites decide on plan data, not on who is asking (L8's dependency read,
     *  2026-12-02), and every read of compatibility's own records would count; it is the finish line's anchor and a
     *  closed hook there. */
    private static final Set<String> SYSTEM_CARRIERS = Set.of(
            // (com.legend.testplan.EngineTestText and TextCollector: deleted 2026-12-04, the one-seam program's build 1)
            // the plan texts the harness's door installs (2026-12-03, census C07a and C07b)
            "com.legend.testplan.UpstreamPlans",
            "com.legend.testexecutionplan.Edge", "com.legend.testexec.EdgeRun", "com.legend.testexec.EdgeHearing",
            "com.legend.test.Audience");
    // (com.legend.testexec.HostForms: deleted 2026-12-03, the one-edition program's L7, census C29b -- it held a caught
    // error's words alone, now the hearing's, EdgeHearing#caught)
    // (com.legend.testexecutionplan.JsonGrammar: deleted 2026-12-02, the one-edition program's L2, census C42 -- a
    // two-form kind of one form, its readers' rows gone with it: JudgeJson reached through it, 9 sites)

    /** The test runner's members that carry a door's choice (L1): the judge's link to the audience (C26), the corpus's
     *  run configuration (C40), the style a side's shape is asked with (C43) (and C26's link to the audience, the test
     *  planner's refusal, until L8 deleted it); and since L8 (2026-12-02) the SQL-text
     *  arm's installation in a run's options (C09: the door definition installs it, the test planner reads it). */
    private static final Set<String> SYSTEM_MEMBERS = Set.of(
            // (PlanningOptions.sqlTextArm and .withSqlTextArm, ExecuteOptions.withSqlTextArm: deleted 2026-12-04 with the
            // arm, the one-seam program's build 1)
            // the judges a door allows (L8, the audit's finding 1): C26's link "onto the setting's judges"
            "com.legend.testplan.PlanningOptions.judges", "com.legend.testplan.PlanningOptions.withJudges",
            "com.legend.testdoor.ExecuteOptions.withJudges",
            "com.legend.testplan.PlanningOptions.catalogPreloaded",
            "com.legend.testplan.PlanningOptions.withCatalogPreloaded");
    // (com.legend.testplan.JudgePlans.shapeOf and EngineTextPlanning.shapeOf, C43, the style a side's shape was asked
    // with: their plan-style parameter, never read, deleted 2026-12-02, the one-edition program's L2; 3 sites gone)

    @Override
    protected Set<String> carriers() {
        Set<String> all = new java.util.LinkedHashSet<>(super.carriers());
        all.addAll(SYSTEM_CARRIERS);
        return all;
    }

    @Override
    protected Set<String> carrierMembers() {
        Set<String> all = new java.util.HashSet<>(super.carrierMembers());
        all.addAll(SYSTEM_MEMBERS);
        return all;
    }

    @Override
    protected Map<String, Integer> ledger() {
        Map<String, Integer> all = new HashMap<>(super.ledger());
        all.putAll(SYSTEM_READS);
        return all;
    }
}
