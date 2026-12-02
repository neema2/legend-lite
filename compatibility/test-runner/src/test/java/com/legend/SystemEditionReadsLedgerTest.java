// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import java.util.HashMap;
import java.util.Map;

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

    @Override
    protected Map<String, Integer> ledger() {
        Map<String, Integer> all = new HashMap<>(super.ledger());
        all.putAll(SYSTEM_READS);
        return all;
    }
}
