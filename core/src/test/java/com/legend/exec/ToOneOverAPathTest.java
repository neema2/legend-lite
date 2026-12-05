// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.legend.testbackend.TestBackends;
import com.legend.testing.Lean;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

/**
 * A USER'S {@code toOne()} OVER A PATH CHECKS ITS VALUE (2026-12-05; the product fixes' audits, S2 and round 2's item 4).
 * Pure's {@code toOne()} raises on an empty value ("Cannot cast a collection of size 0 to multiplicity [1]", legend-pure
 * {@code grammar/functions/lang/cast/toOne.pure}), and register row S384 says lite raises Pure's error. But the store
 * resolver reads a {@code toOne()} over a path as transparent ({@code Substitution.pathOf}), so the path's read replaced
 * the whole call: {@code $o.product.id->toOne()} answered NULL for an order with no product, "a NULL where Pure raises",
 * which AGENTS.md never accepts. The user's {@code toOne()} now keeps its call over the rewritten path
 * ({@code Substitution.substituted}); {@code first()}, which answers empty for empty, stays as it was.
 *
 * <p>Measured before (2026-12-05, H2, DuckDB, SQLite): both raising cases answered a row with a null.
 */
class ToOneOverAPathTest {

    private static final String MODEL = """
            ###Pure
            Class p::O { id: Integer[1]; product: p::P[0..1]; }
            Class p::P { id: Integer[1]; }
            ###Relational
            Database p::DB (
              Table OT (ID INTEGER PRIMARY KEY, PID INTEGER)
              Table PT (ID INTEGER PRIMARY KEY)
              Join OP (OT.PID = PT.ID)
            )
            ###Mapping
            Mapping p::M (
              p::O: Relational { ~mainTable [p::DB] OT id: OT.ID, product: [p::DB]@OP }
              p::P: Relational { ~mainTable [p::DB] PT id: PT.ID }
            )
            ###Connection
            RelationalDatabaseConnection p::C { store: p::DB; type: %s;
                specification: LocalH2 { testDataSetupCSV: 'default\\nOT\\nID,PID\\n1,3\\n2,\\n---\\ndefault\\nPT\\nID\\n3\\n'; };
                auth: DefaultH2; }
            ###Runtime
            Runtime p::RT { mappings: [p::M]; connections: [ p::DB: [ c0: p::C ] ]; }
            """;

    /** The expectation of a query that raises Pure's error. */
    private static final String RAISES = "Cannot cast a collection of size 0 to multiplicity [1]";

    @Test
    void aUsersToOneOverAPathRaisesOnAnEmptyValue() throws Exception {
        Map<String, Object> cases = new LinkedHashMap<>();
        // order 2 has no product: Pure raises
        cases.put("|p::O.all()->project(~[id: o|$o.id, p: o|$o.product.id->toOne()])", RAISES);
        // (a toOne() INSIDE a path, over an instance -- $o.product->toOne().id -- is still read through, unchecked: a
        // follow-up, FIXES.md, with the other routes that may erase a user's toOne())
        // every value there: the value, as before
        cases.put("|p::O.all()->filter(o|$o.id == 1)->project(~[id: o|$o.id, p: o|$o.product.id->toOne()])",
                List.of(List.of(1L, 3L)));
        // first() answers empty for empty: no check
        cases.put("|p::O.all()->project(~[id: o|$o.id, p: o|$o.product.id->first()])->sort(~id->ascending())",
                List.of(List.of(1L, 3L), java.util.Arrays.asList(2L, null)));
        List<String> wrong = new ArrayList<>();
        for (var backend : TestBackends.inProcess()) {
            String model = MODEL.formatted(backend.type());
            for (Map.Entry<String, Object> c : cases.entrySet()) {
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
        }
        assertEquals(List.of(), wrong, "every case on every database");
    }
}
