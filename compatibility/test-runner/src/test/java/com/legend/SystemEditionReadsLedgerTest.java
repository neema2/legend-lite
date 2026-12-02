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
     *  (PureComparisons.asPures, EngineComparisons.asTheDatabases) counted while those classes were settings (2). */
    private static final Map<String, Integer> SYSTEM_READS = Map.ofEntries(
            // the test door and the test planner (the test runner's)
            Map.entry("testdoor.ExecuteOptions -> database.PlanStyle.PRODUCT", 1),
            Map.entry("testplan.BodyDriver -> database.PlanStyle.dialect", 1),
            Map.entry("testplan.BodyDriver -> database.PlanStyle.facet", 2),
            Map.entry("testplan.BodyDriver -> planner.UpstreamPlans.generatedTestDataPlan", 1),
            Map.entry("testplan.EngineTextGates -> database.PlanStyle.answers", 1),
            Map.entry("testplan.EngineTextGates -> database.PlanStyle.facet", 1),
            Map.entry("testplan.SeedSqlForms -> database.PlanStyle.facet", 2),
            Map.entry("testplan.SeedSqlForms -> planner.UpstreamPlans.engineSeedSql", 1),
            Map.entry("testplan.SeedSqlForms -> planner.UpstreamPlans.engineSeedSqlFromRecords", 1),
            Map.entry("testplan.Seeds -> database.PlanStyle.facet", 1),
            Map.entry("testplan.Seeds -> planner.UpstreamPlans.ddlText", 1),
            Map.entry("testplan.TestDoor -> database.PlanStyle.PRODUCT", 1),
            Map.entry("testplan.TestPlanner -> database.PlanStyle.PRODUCT", 1),
            Map.entry("testplan.TestPlanner -> database.PlanStyle.dialect", 1),
            Map.entry("testplan.TestPlanner -> database.PlanStyle.twoForm", 1),
            Map.entry("testplan.TestPlanner -> testdatagen.LitePrinting.INSTANCE", 1),
            // compatibility: the harness's styles and the test bodies' door
            Map.entry("compat.HarnessText -> database.PlanStyle.answers", 1),
            Map.entry("compat.HarnessText -> database.PlanStyle.facet", 2),
            Map.entry("compat.HarnessText -> database.PlanStyle.graphKeyDate", 1),
            Map.entry("compat.HarnessText -> database.PlanStyle.graphKeyString", 1),
            Map.entry("compat.HarnessText -> database.PlanStyle.traceCell", 1),
            Map.entry("compat.HarnessText -> database.PlanStyle.twoForm", 1));

    /** The test runner's carriers of a door's choice (the one-edition program's L1, 2026-12-02, the code census's rows
     *  C09, C26-C30, C40, C42, C43): the engine-text assert arm and its collector, the SQL-text ledger recorder, the run
     *  hook and its hearing, the host judge's forms, the test audience. Not C31, the plan's opaque compatibility data
     *  ({@code testexecutionplan.Extension}): its sites decide on plan data, not on who is asking (L8's dependency read,
     *  2026-12-02), and every read of compatibility's own records would count; it is the finish line's anchor and a
     *  closed hook there. */
    private static final Set<String> SYSTEM_CARRIERS = Set.of(
            "com.legend.testplan.EngineTestText", "com.legend.testplan.TextCollector",
            "com.legend.testexecutionplan.Edge", "com.legend.testexec.EdgeRun", "com.legend.testexec.EdgeHearing",
            "com.legend.testexec.HostForms", "com.legend.test.Audience", "com.legend.testexecutionplan.JsonGrammar");

    /** The test runner's members that carry a door's choice (L1): the judge's link to the audience (C26), the corpus's
     *  run configuration (C40), the style a side's shape is asked with (C43). */
    private static final Set<String> SYSTEM_MEMBERS = Set.of(
            "com.legend.testplan.TestPlanner.refuseTheDatabaseJudgeInCompatibility",
            "com.legend.testplan.PlanningOptions.catalogPreloaded",
            "com.legend.testplan.PlanningOptions.withCatalogPreloaded",
            "com.legend.testplan.JudgePlans.shapeOf", "com.legend.testplan.EngineTextPlanning.shapeOf");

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
