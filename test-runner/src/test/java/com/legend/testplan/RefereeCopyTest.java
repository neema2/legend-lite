// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.Compiler;
import com.legend.compiler.element.ModelContext;
import com.legend.database.Databases;
import com.legend.executionplan.DataRef;
import com.legend.executionplan.ExecutionPlan;
import com.legend.setup.CsvSeed;
import com.legend.setup.LoadSteps;
import com.legend.setup.RowLoad;
import com.legend.testbackend.TestBackends;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The referee's copy of a seed (docs/DATA_DELIVERY_DESIGN_2026_11_10.md section 1.1, A2; {@link RefereeCopy}, the test
 * runner's since step 9's S7, 2026-11-30, when this half of the core's SeedRefereeCopyTest came with it): ONE text per
 * load step -- the edge's ledger records a step's text by its place, so a table of more rows than one insert holds must
 * not shift the texts after it -- made once, when first asked for.
 */
class RefereeCopyTest {

    private static final String MODEL = """
            ###Relational
            Database x::DB ( Table T (ID INTEGER PRIMARY KEY, NAME VARCHAR(20), ON_DAY DATE, OK BIT) Table U (ID INTEGER) )
            ###Connection
            RelationalDatabaseConnection x::Conn { store: x::DB; type: DuckDB; specification: LocalH2 { %s; }; auth: DefaultH2; }
            ###Runtime
            Runtime x::RT { mappings: [ ]; connections: [ x::DB: [ c: x::Conn ] ]; }
            """;

    @Test
    void aTableOfManyRowsIsOneRefereeText_theTextsAfterItKeepTheirPlaces() {
        StringBuilder csv = new StringBuilder("default\\nT\\nID,NAME,ON_DAY,OK\\n");
        int rows = 2 * RowLoad.ROWS_PER_INSERT + 1;
        for (int i = 1; i <= rows; i++) {
            csv.append(i).append(",n").append(i).append(",2020-01-02,").append(i % 2 == 0).append("\\n");
        }
        csv.append("\\n-----\\ndefault\\nU\\nID\\n7\\n");
        ModelContext ctx = Compiler.compileModel(MODEL.formatted("testDataSetupCSV: '" + csv + "'"));
        List<CsvSeed.Step> steps = CsvSeed.declaredSteps("x::RT", ctx, Databases.dialect(Databases.PLATFORM));
        LoadSteps planned = CsvSeed.planned(steps, Databases.dialect(Databases.PLATFORM));
        java.util.function.Supplier<LoadSteps> referee = RefereeCopy.of(steps, planned);
        LoadSteps copy = referee.get();
        assertSame(copy, referee.get(), "made once");
        assertEquals(planned.steps().size(), copy.steps().size(), "one step of the referee's copy per step: "
                + copy.steps());
        ExecutionPlan.LoadStep.Statements tBlob = (ExecutionPlan.LoadStep.Statements) planned.steps().stream()
                .filter(ExecutionPlan.LoadStep.Statements.class::isInstance).findFirst().orElseThrow();
        int at = planned.steps().indexOf(tBlob);
        // the referee's copy of the blob: a blob of its own, its three inserts the referee's spelling
        ExecutionPlan.LoadStep.Statements refereeBlob = assertInstanceOf(ExecutionPlan.LoadStep.Statements.class,
                copy.steps().get(at));
        assertEquals(3, DataRef.Statements.decode(copy.content().get(refereeBlob.ref().digest())).size(),
                "the referee's copy of the blob: its three inserts");
        // the step after the blob is U's DDL, and its copy is U's
        String uCopy = assertInstanceOf(ExecutionPlan.LoadStep.Statement.class, copy.steps().get(at + 1)).sql();
        assertTrue(uCopy.contains("U"), uCopy);
    }

    /** The referee runs on the referee's database, legend-engine's own H2 (2.1.214) loaded apart from lite's
     *  (2026-11-05): another backend object than the lane's, of the same database (TestBackendsTest's until S7). */
    @Test
    void theRefereesBackendRunsOnTheRefereesDatabase() {
        assertEquals(RefereeCopy.DATABASE, TestBackends.referee().type());
    }
}
