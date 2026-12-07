// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.integration;

import com.legend.Compiler;
import com.legend.testdoor.ExecuteOptions;
import com.legend.testdoor.TestExecution;
import com.legend.compiler.element.ModelContext;
import com.legend.exec.SessionSource;
import com.legend.executionplan.DataStores;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.testing.Collector;
import com.legend.result.Output;
import com.legend.testbackend.TestSessions;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A test body reading a {@code data:} source under the compatibility edge (the orchestrator's late item of the A
 * checkpoint, 2026-11-10; the matrix's cell EDGE/DATA_SOURCE, beside {@link DataDeliveryMatrixTest}): the edge's ledger
 * records a body's seeds by the texts the test planner made for each, and a live source's session table has none, so
 * the run crashed at it ("no ledger texts planned"), then was refused by name at planning; from B2a (2026-11-11) the
 * edge planned the table's load as a record it recorded as nothing. Since the JSON pass (the same day) the payload is
 * its statement's own -- bound or inline -- so the body has no load the edge could record: it answers its rows under
 * the edge as on lite's own test door, and the ledger holds no seed.
 */
class EdgeLiveSourceTest {

    /** The platform's own engine. */
    private static final DatabaseType PLATFORM = com.legend.testbackend.TestBackends.platform().type();

    @Test
    void aDataSourceUnderTheEdge() throws Exception {
        String model = DeliveryFixtures.model(DeliveryFixtures.bareConnection(PLATFORM), "");
        ModelContext ctx = Compiler.compileModel(model);
        String query = "|sourceUrl('" + DeliveryFixtures.PAYLOAD + "')" + DeliveryFixtures.FROM_JSON;
        com.legend.protocol.spec.ValueSpecification parsed = Compiler.parseQuery(query);
        List<com.legend.protocol.spec.ValueSpecification> statements =
                parsed instanceof com.legend.protocol.spec.LambdaFunction lf && lf.parameters().isEmpty()
                        ? lf.body() : List.of(parsed);
        var resolved = Compiler.resolveQuery(statements, new com.legend.model.ImportScope(List.of()), ctx);
        com.legend.compat.RawLedger.Recorder recorder = new com.legend.compat.RawLedger.Recorder();
        // the referee's ledger, read from the plan the hearing hears (the referee spike of 2026-12-07)
        com.legend.compat.PlanLedger ledger = new com.legend.compat.PlanLedger(DataStores.none(), null);
        ledger.recordInto(recorder);
        // the compatibility edge's run: its style and its hook together (census C1, 2026-11-17)
        ExecuteOptions options = ExecuteOptions.hostJudged(DataStores.none());
        try (Connection c = DeliveryFixtures.session(PLATFORM)) {
            Collector edged = new Collector();
            TestExecution.runProgram(
                    com.legend.testing.EdgeDoors.PURE.typed(Compiler.queryResolved(ctx, resolved)),
                    "x::RT",
                    SessionSource.given(TestSessions.over(c)), (name, pass, detail) -> { }, com.legend.compat.AppealRun.with(null, ledger),
                    options, new Output.Rows(edged));
            ledger.complete();
            assertEquals(DeliveryFixtures.ROWS, DeliveryFixtures.strings(edged));
            // no load of the payload's, so none in the ledger
            assertTrue(recorder.seeds().isEmpty(), String.valueOf(recorder.seeds()));
            // lite's own test door, on the same session, answers it
            Collector collector = new Collector();
            TestExecution.runProgram(Compiler.queryResolved(ctx, resolved), "x::RT",
                    SessionSource.given(TestSessions.over(c)), (name, pass, detail) -> { }, com.legend.testexec.NoEdgeRun.NONE,
                    new ExecuteOptions(DataStores.none(), java.util.Set.of()), new Output.Rows(collector));
            assertEquals(DeliveryFixtures.ROWS, DeliveryFixtures.strings(collector));
        }
    }
}
