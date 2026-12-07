// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.Compiler;
import com.legend.testdoor.ExecuteOptions;
import com.legend.testdoor.TestExecution;
import com.legend.TypedQuery;
import com.legend.database.PlanStyle;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.sql.dialect.SqlDialect;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * THE JUDGE IS THE DOOR'S CHOICE, NEVER THE STYLE'S (the one-edition program's L8, 2026-12-02, census C26: its link to
 * the audience). Rule 4 of the compatibility program's rules of record (the host judge is the only judge in
 * compatibility; A4, ratified by the user 2026-11-19) was held here until then by the test planner asking the run's
 * style who it was ({@code TestPlanner.refuseTheDatabaseJudgeInCompatibility}: a database-judge verdict refused for any
 * style but the product's), and this test planted a style that answered as the product's but was not it to show the
 * refusal bit. The rule is held where a judge is chosen now: the run's options carry the judges their door allows
 * ({@code PlanningOptions.judges}), and options asking another are refused by name wherever they are made, below; the
 * doors' one definition sets them (compatibility's {@code HookRulingTest.theHostIsTheOnlyJudgeAtACompatibilityDoor}).
 * The planner plans the judge it is given, whatever the style, which the same plant shows: under every judge it plans as
 * the product's style plans.
 */
class HostOnlyCompatibilityTest {

    private static final String MODEL = """
            Class x::Firm { name: String[1]; }
            ###Relational
            Database x::DB ( Table FIRM (ID INTEGER PRIMARY KEY, NAME VARCHAR(32)) )
            ###Mapping
            Mapping x::M ( *x::Firm: Relational { ~mainTable [x::DB] FIRM name: [x::DB] FIRM.NAME } )
            ###Connection
            RelationalDatabaseConnection x::Conn
            {
                store: x::DB;
                type: H2;
                specification: LocalH2 { testDataSetupCSV: 'default\\nFIRM\\nID,NAME\\n1,Acme\\n'; };
                auth: DefaultH2;
            }
            ###Runtime
            Runtime x::RT { mappings: [x::M]; connections: [ x::DB: [ env: x::Conn ] ]; }
            """;

    private static final String BODY = "|meta::pure::functions::asserts::assertEquals(1, x::Firm.all()->size())";

    /** THE PLANT: connection data that is not the product's value, every answer the product's: the product's settings
     *  and an object reference's connection of its own, which this body (no object reference) never reads, so a planner
     *  that compared a run's style with the product's (a "what am I" by equality) would see another door. Build 4,
     *  2026-12-04: until then a style that implemented the interface and answered each of its questions as the
     *  product's; then, until the setup-SQL build, 2026-12-05, the product's writers behind a writer of its own (the style's writers deleted). */
    private static final PlanStyle PLANTED = new PlanStyle(PlanStyle.PRODUCT.settings(), "planted");

    @Test
    void thePlantIsNotTheProductsValue() {
        org.junit.jupiter.api.Assertions.assertNotEquals(PlanStyle.PRODUCT, PLANTED);
    }

    private static TypedQuery body() {
        return Compiler.query(Compiler.compileModel(MODEL), BODY);
    }

    private static com.legend.testexecutionplan.TestPlan plan(PlanStyle style, PlanningOptions.JudgeMode judge) {
        return TestExecution.planBody(body(), "x::RT", ExecuteOptions.NONE.withStyle(style).withJudgeMode(judge));
    }

    @Test
    void thePlannerAsksNoStyleWhoItIs() {
        for (PlanningOptions.JudgeMode judge : PlanningOptions.JudgeMode.values()) {
            assertEquals(plan(PlanStyle.PRODUCT, judge).judge(), plan(PLANTED, judge).judge(),
                    "a style that answers as the product's plans the " + judge + " judge as the product's does");
        }
    }

    /** A run's options hold the judges their door allows: the host's alone at a compatibility door, so a database judge
     *  is refused by name however it is asked for, a test runner's own judge included ({@code judgedAs}; the independent
     *  audit of L8, finding 1). */
    @Test
    void theOptionsHoldTheJudgesTheirDoorAllows() {
        ExecuteOptions hostOnly = ExecuteOptions.NONE.withJudgeMode(PlanningOptions.JudgeMode.HOST).withJudges(
                java.util.EnumSet.of(PlanningOptions.JudgeMode.HOST), PlanningOptions.JudgeMode.HOST);
        for (PlanningOptions.JudgeMode judge : new PlanningOptions.JudgeMode[] {PlanningOptions.JudgeMode.DATABASE,
                PlanningOptions.JudgeMode.BOTH}) {
            for (org.junit.jupiter.api.function.Executable asked : java.util.List.<org.junit.jupiter.api.function.Executable>of(
                    () -> hostOnly.withJudgeMode(judge),
                    () -> hostOnly.judgedAs(ExecuteOptions.NONE.withJudgeMode(judge)),
                    // the other order: a judge asked for first is refused by the door's judges, never replaced by the
                    // door's one judge (the backfill audit of 2026-12-07)
                    () -> ExecuteOptions.NONE.withJudgeMode(judge).withJudges(
                            java.util.EnumSet.of(PlanningOptions.JudgeMode.HOST), PlanningOptions.JudgeMode.HOST),
                    // a door's own judge is checked as one asked for is (the backfill fixes, 2026-12-07, the build
                    // audit's SHOULD-FIX 3: a door allowing two judges answered BOTH, which it does not allow)
                    () -> ExecuteOptions.NONE.withJudges(java.util.EnumSet.of(PlanningOptions.JudgeMode.HOST), judge))) {
                IllegalArgumentException refused = org.junit.jupiter.api.Assertions.assertThrows(
                        IllegalArgumentException.class, asked, "a host-only run took the " + judge + " judge");
                org.junit.jupiter.api.Assertions.assertTrue(refused.getMessage().startsWith("the " + judge
                        + " judge: this run's door allows [HOST] (the host judge is compatibility's only judge"),
                        refused.getMessage());
            }
        }
        assertEquals(PlanningOptions.JudgeMode.HOST, hostOnly.withJudgeMode(PlanningOptions.JudgeMode.HOST).judgeMode());
        // NONE.withJudges({HOST, DATABASE}) states no judge of its own: refused by name, never BOTH silently (the audit's
        // example)
        IllegalArgumentException both = org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> ExecuteOptions.NONE.withJudges(java.util.EnumSet.of(PlanningOptions.JudgeMode.HOST,
                        PlanningOptions.JudgeMode.DATABASE), PlanningOptions.JudgeMode.BOTH));
        org.junit.jupiter.api.Assertions.assertTrue(both.getMessage().startsWith(
                "the BOTH judge: this run's door allows [HOST, DATABASE]"), both.getMessage());
        // a runner judging as options that ask for no judge leaves the door's own: the host's at a compatibility door,
        // never the product's default made explicit and refused
        ExecuteOptions door = ExecuteOptions.NONE.withJudges(java.util.EnumSet.of(PlanningOptions.JudgeMode.HOST),
                PlanningOptions.JudgeMode.HOST);
        assertEquals(PlanningOptions.JudgeMode.HOST, door.judgedAs(ExecuteOptions.NONE).judgeMode());
        assertEquals(PlanningOptions.JudgeMode.BOTH, ExecuteOptions.NONE.judgeMode());
    }

    @Test
    void theProductPlansBothJudges() {
        for (PlanningOptions.JudgeMode judge : PlanningOptions.JudgeMode.values()) {
            assertNotNull(plan(PlanStyle.PRODUCT, judge), "the product plans the " + judge + " judge");
        }
    }
}
