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

    /** THE PLANT: a style that is not the product's, every answer the product's. */
    private static final PlanStyle PLANTED = new PlanStyle() {
        @Override
        public SqlDialect dialect(DatabaseType type) {
            return PlanStyle.PRODUCT.dialect(type);
        }

        @Override
        public @com.legend.base.Nullable TraceCell traceCell() {
            return PlanStyle.PRODUCT.traceCell();
        }

        @Override
        public <F> F twoForm(Class<F> kind, F productForm) {
            return PlanStyle.PRODUCT.twoForm(kind, productForm);
        }

        @Override
        public String graphKeyDate(String written) {
            return PlanStyle.PRODUCT.graphKeyDate(written);
        }

        @Override
        public String graphKeyString(String value) {
            return PlanStyle.PRODUCT.graphKeyString(value);
        }

        @Override
        public <F> F facet(Class<F> kind) {
            return PlanStyle.PRODUCT.facet(kind);
        }

        @Override
        public <F> F facet(Class<F> kind, java.util.function.Supplier<? extends RuntimeException> refusal) {
            return PlanStyle.PRODUCT.facet(kind, refusal);
        }
    };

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
        ExecuteOptions hostOnly = ExecuteOptions.NONE.withJudges(java.util.EnumSet.of(PlanningOptions.JudgeMode.HOST));
        for (PlanningOptions.JudgeMode judge : new PlanningOptions.JudgeMode[] {PlanningOptions.JudgeMode.DATABASE,
                PlanningOptions.JudgeMode.BOTH}) {
            for (org.junit.jupiter.api.function.Executable asked : java.util.List.<org.junit.jupiter.api.function.Executable>of(
                    () -> hostOnly.withJudgeMode(judge),
                    () -> hostOnly.judgedAs(ExecuteOptions.NONE.withJudgeMode(judge)))) {
                IllegalArgumentException refused = org.junit.jupiter.api.Assertions.assertThrows(
                        IllegalArgumentException.class, asked, "a host-only run took the " + judge + " judge");
                org.junit.jupiter.api.Assertions.assertTrue(refused.getMessage().startsWith("the " + judge
                        + " judge: this run's door allows [HOST] (the host judge is compatibility's only judge"),
                        refused.getMessage());
            }
        }
        assertEquals(PlanningOptions.JudgeMode.HOST, hostOnly.withJudgeMode(PlanningOptions.JudgeMode.HOST).judgeMode());
    }

    @Test
    void theProductPlansBothJudges() {
        for (PlanningOptions.JudgeMode judge : PlanningOptions.JudgeMode.values()) {
            assertNotNull(plan(PlanStyle.PRODUCT, judge), "the product plans the " + judge + " judge");
        }
    }
}
