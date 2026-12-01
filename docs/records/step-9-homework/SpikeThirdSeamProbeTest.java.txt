// SPIKE (step 9's research; never landed): what the PRODUCT's door answers for a query that needs one of the
// statement-level rewrites of Compiler.resolveQuery(statements, imports, ctx), which only the test runner calls.
// It prints each answer and never fails.
package com.legend.integration;

import com.legend.testbackend.StorelessRuntime;
import com.legend.testbackend.TestBackend;
import com.legend.testing.LaneFloor;
import com.legend.testing.Lean;
import org.junit.jupiter.api.Test;

import java.sql.Connection;

@org.junit.jupiter.api.extension.ExtendWith(LaneFloor.class)
class SpikeThirdSeamProbeTest {

    private static final String FUNCTIONS = """
            function probe::oneExpression(x: Integer[1]): Integer[1]
            {
              ($x + 1) * 2
            }
            function probe::twoStatements(x: Integer[1]): Integer[1]
            {
              let y = $x + 1;
              $y * 2;
            }
            """;

    @Test
    void whatTheProductDoorAnswers() throws Exception {
        TestBackend backend = LaneFloor.backend();
        String model = backend.withStorelessRuntime(FUNCTIONS);
        try (Connection c = backend.open()) {
            say("a call to a one-expression function", model, c, "|probe::oneExpression(3)");
            say("a call to a two-statement function", model, c, "|probe::twoStatements(3)");
            say("a let, then a call to a two-statement function", model, c,
                    "|let a = probe::twoStatements(3); $a + 1;");
            say("a map over a written list", model, c, "|[1, 2, 3]->map(i|probe::twoStatements($i))");
        }
    }

    private static void say(String what, String model, Connection c, String query) {
        String answer;
        try {
            answer = "ROWS " + Lean.run(model, query, StorelessRuntime.RUNTIME, c).rows();
        } catch (RuntimeException | Error refused) {
            String m = String.valueOf(refused.getMessage());
            answer = "REFUSED " + refused.getClass().getSimpleName() + ": " + m.substring(0, Math.min(300, m.length()))
                    .replace('\n', ' ');
        }
        System.err.println("SPIKE-SEAM3 " + what + " [" + query.replace('\n', ' ') + "] -> " + answer);
    }
}
