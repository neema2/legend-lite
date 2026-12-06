// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.legend.testbackend.TestBackend;
import com.legend.testbackend.TestBackends;
import com.legend.testing.Lean;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

/**
 * PURE'S {@code &&} AND {@code ||} DECIDE ON THEIR LEFT (2026-12-05; the product fixes' round-3 audit, M1). legend-pure
 * reads the right side only where the left does not decide ({@code And.java} returns at the first false,
 * {@code Or.java} at the first true), so a raise on the right is reached only there. SQL's AND and OR promise no
 * order: {@code EXISTS (...) AND CASE WHEN t1.ID IS NULL THEN error(...) ELSE t1.ID END > 0} raised for an order with
 * no product, where Pure answers false. Where a side after the first may raise ({@code SqlExpr.raisesWithin}), it is
 * written {@code CASE WHEN a THEN b ELSE FALSE END} ({@code &&}) or {@code CASE WHEN a THEN TRUE ELSE b END}
 * ({@code ||}) ({@code Scalars.andAsPure}, {@code orAsPure}); elsewhere the plain AND and OR.
 *
 * <p>Measured before (2026-12-05, H2, DuckDB, SQLite): every case whose answer is rows raised Pure's size error, or
 * {@code boom}.
 */
class ShortCircuitTest {

    static final String MODEL = """
            ###Pure
            Class p::O { id: Integer[1]; qty: Integer[0..1]; product: p::P[0..1]; }
            Class p::P { id: Integer[1]; }
            ###Relational
            Database p::DB (
              Table OT (ID INTEGER PRIMARY KEY, QTY INTEGER, PID INTEGER)
              Table PT (ID INTEGER PRIMARY KEY)
              Join OP (OT.PID = PT.ID)
            )
            ###Mapping
            Mapping p::M (
              p::O: Relational { ~mainTable [p::DB] OT id: OT.ID, qty: OT.QTY, product: [p::DB]@OP }
              p::P: Relational { ~mainTable [p::DB] PT id: PT.ID }
            )
            ###Connection
            RelationalDatabaseConnection p::C { store: p::DB; type: %s;
                specification: LocalH2 { testDataSetupCSV: 'default\\nOT\\nID,QTY,PID\\n1,5,3\\n2,,\\n---\\ndefault\\nPT\\nID\\n3\\n'; };
                auth: DefaultH2; }
            ###Runtime
            Runtime p::RT { mappings: [p::M]; connections: [ p::DB: [ c0: p::C ] ]; }
            """;

    /** An order's product's id, checked: Pure raises for order 2, which has no product. */
    private static final String ID = "($o.product.id->toOne() > 0)";

    /** Each case and its answer, or the text of the error it raises. */
    static Map<String, Object> cases() {
        Map<String, Object> cases = new LinkedHashMap<>();
        // &&: false on the left decides; the right is read for order 1 alone
        cases.put("|p::O.all()->project(~[id: o|$o.id, e: o|$o.product->isNotEmpty() && " + ID + "])"
                + "->sort(~id->ascending())", List.of(List.of(1L, true), List.of(2L, false)));
        cases.put("|p::O.all()->filter(o|$o.product->isNotEmpty() && " + ID + ")->project(~[id: o|$o.id])",
                List.of(List.of(1L)));
        cases.put("|p::O.all()->filter(o|!($o.product->isNotEmpty() && " + ID + "))->project(~[id: o|$o.id])",
                List.of(List.of(2L)));
        // ||: true on the left decides
        cases.put("|p::O.all()->project(~[id: o|$o.id, e: o|$o.product->isEmpty() || " + ID + "])"
                + "->sort(~id->ascending())", List.of(List.of(1L, true), List.of(2L, true)));
        cases.put("|p::O.all()->filter(o|$o.product->isEmpty() || " + ID + ")->project(~[id: o|$o.id])"
                + "->sort(~id->ascending())", List.of(List.of(1L), List.of(2L)));
        cases.put("|p::O.all()->filter(o|!($o.product->isEmpty() || " + ID + "))->project(~[id: o|$o.id])", List.of());
        // a chain of three, the raise in the middle and at the end
        cases.put("|p::O.all()->project(~[id: o|$o.id, e: o|$o.product->isNotEmpty() && " + ID + " && ($o.id > 0)])"
                + "->sort(~id->ascending())", List.of(List.of(1L, true), List.of(2L, false)));
        cases.put("|p::O.all()->project(~[id: o|$o.id, e: o|($o.id > 0) && $o.product->isNotEmpty() && " + ID + "])"
                + "->sort(~id->ascending())", List.of(List.of(1L, true), List.of(2L, false)));
        // fail() with a constant message on the right: never reached, and reached
        cases.put("|p::O.all()->filter(o|($o.id > 0) || fail('boom'))->project(~[id: o|$o.id])->sort(~id->ascending())",
                List.of(List.of(1L), List.of(2L)));
        cases.put("|p::O.all()->filter(o|($o.id < 0) && fail('boom'))->project(~[id: o|$o.id])", List.of());
        cases.put("|p::O.all()->filter(o|($o.id == 1) || fail('boom'))->project(~[id: o|$o.id])", "boom");
        // two filters are Pure's && (the round-4 audit, B1): the second reads only the rows the first kept, merged into
        // one WHERE as they are
        cases.put("|p::O.all()->filter(o|$o.product->isNotEmpty())->filter(o|" + ID + ")->project(~[id: o|$o.id])",
                List.of(List.of(1L)));
        cases.put("|p::O.all()->filter(o|$o.product->isNotEmpty())->filter(o|$o.qty->toOne() > 0)"
                + "->project(~[id: o|$o.id])", List.of(List.of(1L)));
        // the left does not decide: the right's raise is Pure's
        cases.put("|p::O.all()->filter(o|($o.id > 0) && " + ID + ")->project(~[id: o|$o.id])",
                "Cannot cast a collection of size 0 to multiplicity [1]");
        return cases;
    }

    /** The cases {@code backend} answers otherwise than Pure. */
    static List<String> wrong(TestBackend backend) throws Exception {
        List<String> wrong = new ArrayList<>();
        String model = MODEL.formatted(backend.type());
        for (Map.Entry<String, Object> c : cases().entrySet()) {
            try (Connection connection = backend.open()) {
                Lean.Result r = Lean.established(model, c.getKey(), "p::RT", connection);
                if (!c.getValue().equals(r.rows())) {
                    wrong.add(backend.type() + ": " + c.getKey() + " -> " + r.rows());
                }
            } catch (RuntimeException e) {
                if (!(c.getValue() instanceof String raised) || !String.valueOf(e.getMessage()).contains(raised)) {
                    wrong.add(backend.type() + ": " + c.getKey() + " -> " + e.getClass().getSimpleName() + ": "
                            + String.valueOf(e.getMessage()).lines().findFirst().orElse(""));
                }
            }
        }
        return wrong;
    }

    /** A list parameter on the right (the round-4 finding, PlanMakerTest's list case): DuckDB plans {@code x = ANY(?)}
     *  apart from the CASE it stands in, so the parameterised plan raised for an order with no product where the
     *  query with its values as lets did not. The plan answers as the lets do, on every database. */
    @Test
    void aListParameterOnTheRightIsReachedOnlyWhereTheLeftDoesNotDecide() throws Exception {
        String body = "p::O.all()->filter(o|$o.product->isNotEmpty() && $ns->contains($o.product.id->toOne()))"
                + "->project(~[id: o|$o.id])";
        List<String> wrong = new ArrayList<>();
        for (TestBackend backend : TestBackends.inProcess()) {
            String model = MODEL.formatted(backend.type());
            try (Connection lets = backend.open(); Connection planned = backend.open()) {
                String today = com.legend.testcases.PlanCases.today(model, "|let ns = [3];" + body + ";", "p::RT", lets,
                        com.legend.testcases.PlanCases.Written.CSV);
                String plan = com.legend.testcases.PlanCases.write(com.legend.Compiler.query(
                        com.legend.Compiler.compileModel(com.legend.testing.LaneFloor.model(model, planned)),
                        "{ns: Integer[*]|" + body + "}").executionPlan("p::RT"), planned, Map.of("ns", List.of(3L)),
                        com.legend.testcases.PlanCases.Written.CSV::writer);
                if (!today.equals(plan) || today.lines().count() != 2) {
                    wrong.add(backend.type() + ": lets " + today + " / plan " + plan);
                }
            } catch (RuntimeException e) {
                // a database that binds no array (its dialect's refusal by name, as PlanMakerTest records it)
                if (!String.valueOf(e.getMessage()).contains("which binds no array")) {
                    wrong.add(backend.type() + ": " + e.getClass().getSimpleName() + ": "
                            + String.valueOf(e.getMessage()).lines().findFirst().orElse(""));
                }
            }
        }
        assertEquals(List.of(), wrong, "the plan answers as the lets do, order 1 alone");
    }

    @Test
    void theRightSideIsReachedOnlyWhereTheLeftDoesNotDecide() throws Exception {
        List<String> wrong = new ArrayList<>();
        for (TestBackend backend : TestBackends.inProcess()) {
            wrong.addAll(wrong(backend));
        }
        assertEquals(List.of(), wrong, "every case on every database");
    }
}
