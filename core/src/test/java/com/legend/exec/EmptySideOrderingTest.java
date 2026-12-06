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
 * AN ORDERING'S SIDE HOLDS NO VALUE (2026-12-05; found by the honest-verdicts spike, which seeded data into the
 * milestoning test {@code testMilestonedThisBusinessDateUsedAsParameterToFunctionInMilestoningQualifiedPropertyMappedToView}:
 * its constraint {@code $this.product(...).id > 0}, validated as {@code !(...)}, dropped the two orders that have no
 * product, where legend-engine's SQL and Pure report both). Pure's ordering of a value that may be missing is
 * two-valued: {@code greaterThan(left:Number[0..1], right:Number[1])} is {@code $left->isNotEmpty() && ...}
 * (legend-pure, {@code inequality/greaterThan.pure}; {@code startsWith} and {@code endsWith} of a {@code String[0..1]}
 * likewise, legend-engine's {@code stringExtension.pure}), so {@code [] > 0} is false and {@code !([] > 0)} is true.
 *
 * <p>Two defects, both fixed: the store resolver typed a NAVIGATED read ({@code $o.product.id}, a LEFT OUTER JOIN's
 * column) {@code [1]}, the mapped property's own multiplicity, where the typer said {@code [0..1]}
 * ({@code Substitution.mayHoldNoValueAsTyped}), so no comparison over it answered for its empty side -- the ordering
 * under {@code !} dropped the row, and {@code $o.product.id == 3} kept as a value answered no value; and the
 * ordering's guard is now the equality's form, where it is written ({@code Equalities.falseWhereEmpty}, called by {@code Lowerer.written}): as written
 * in a positive condition, {@code COALESCE(l > r, FALSE)} elsewhere.
 *
 * <p>Measured before (2026-12-05, on H2, DuckDB and SQLite): {@code !($o.product.id > 0)} and
 * {@code !($o.viaJoin.id > 0)} kept no row; the three "kept value" cases over a navigation answered no value.
 */
class EmptySideOrderingTest {

    private static final String MODEL = """
            ###Pure
            Class p::O { id: Integer[1]; n: Integer[0..1]; nick: String[0..1];
                         product: p::P[0..1]; viaJoin: p::Q[0..1]; }
            Class p::P { id: Integer[1]; name: String[1]; }
            Class p::Q { id: Integer[1]; }
            ###Relational
            Database p::DB (
              Table OT (ID INTEGER PRIMARY KEY, N INTEGER, NICK VARCHAR(20), PID INTEGER)
              Table PT (ID INTEGER PRIMARY KEY, NAME VARCHAR(20) NOT NULL)
              Table MT (J INTEGER PRIMARY KEY, L INTEGER)
              Join OP (OT.PID = PT.ID)
              Join OM (OT.ID = MT.J)
              Join MP (MT.L = PT.ID)
            )
            ###Mapping
            Mapping p::M (
              p::O: Relational { ~mainTable [p::DB] OT id: OT.ID, n: OT.N, nick: OT.NICK, product: [p::DB]@OP,
                                 viaJoin: [p::DB]@OM }
              p::P: Relational { ~mainTable [p::DB] PT id: PT.ID, name: PT.NAME }
              p::Q: Relational { ~mainTable [p::DB] MT id: [p::DB]@MP | PT.ID }
            )
            ###Connection
            RelationalDatabaseConnection p::C { store: p::DB; type: %s;
                specification: LocalH2 { testDataSetupCSV: 'default\\nOT\\nID,N,NICK,PID\\n1,1,ab,3\\n2,,,\\n3,,,999\\n---\\ndefault\\nPT\\nID,NAME\\n3,Pa\\n---\\ndefault\\nMT\\nJ,L\\n1,3\\n3,999\\n'; };
                auth: DefaultH2; }
            ###Runtime
            Runtime p::RT { mappings: [p::M]; connections: [ p::DB: [ c0: p::C ] ]; }
            """;

    @Test
    void anEmptySideIsNeitherGreaterNorLessWhereverTheOrderingStands() throws Exception {
        // row 1 has a product (3) and a value (1); rows 2 and 3 have neither (3's key, 999, finds no product)
        Map<String, Object> cases = new LinkedHashMap<>();
        String ids = "->project(~[id: o|$o.id])->sort(~id->ascending())";
        List<Object> twoAndThree = List.of(List.of(2L), List.of(3L));
        // under a negation, through a navigation: the rows with no product are kept (the defect)
        cases.put("|p::O.all()->filter(o|!($o.product.id > 0))" + ids, twoAndThree);
        cases.put("|p::O.all()->filter(o|!($o.viaJoin.id > 0))" + ids, twoAndThree);
        cases.put("|p::O.all()->filter(o|!($o.product.id <= 99))" + ids, twoAndThree);
        cases.put("|p::O.all()->filter(o|!($o.product.name->startsWith('P')))" + ids, twoAndThree);
        cases.put("|p::O.all()->filter(o|!(($o.product.id > 0) || ($o.id == 7)))" + ids, twoAndThree);
        // a String's contains and between have the same body ($x->isNotEmpty() && ...; the audit of 2026-12-05, S4)
        cases.put("|p::O.all()->filter(o|!($o.product.name->contains('a')))" + ids, twoAndThree);
        cases.put("|p::O.all()->filter(o|!($o.product.id->between(0, 99)))" + ids, twoAndThree);
        // ... and of a plain optional column, as before
        cases.put("|p::O.all()->filter(o|!($o.n > 0))" + ids, twoAndThree);
        cases.put("|p::O.all()->filter(o|!($o.nick->endsWith('b')))" + ids, twoAndThree);
        // as a positive condition: the rows with a value alone, as before
        cases.put("|p::O.all()->filter(o|$o.product.id > 0)" + ids, List.of(List.of(1L)));
        cases.put("|p::O.all()->filter(o|($o.n > 0) && ($o.id < 9))" + ids, List.of(List.of(1L)));
        cases.put("|p::O.all()->filter(o|$o.product.name->startsWith('P'))" + ids, List.of(List.of(1L)));
        // kept as a value: false where the side is empty, never no value
        String byId = "->sort(~id->ascending())";
        List<Object> trueFalseFalse = List.of(List.of(1L, true), List.of(2L, false), List.of(3L, false));
        cases.put("|p::O.all()->project(~[id: o|$o.id, e: o|$o.product.id > 0])" + byId, trueFalseFalse);
        cases.put("|p::O.all()->project(~[id: o|$o.id, e: o|$o.viaJoin.id >= 1])" + byId, trueFalseFalse);
        cases.put("|p::O.all()->project(~[id: o|$o.id, e: o|$o.n < 5])" + byId, trueFalseFalse);
        cases.put("|p::O.all()->project(~[id: o|$o.id, e: o|$o.product.name->startsWith('P')])" + byId,
                trueFalseFalse);
        cases.put("|p::O.all()->project(~[id: o|$o.id, e: o|$o.nick->endsWith('b')])" + byId, trueFalseFalse);
        cases.put("|p::O.all()->project(~[id: o|$o.id, e: o|$o.nick->contains('b')])" + byId, trueFalseFalse);
        cases.put("|p::O.all()->project(~[id: o|$o.id, e: o|$o.n->between(0, 5)])" + byId, trueFalseFalse);
        cases.put("|p::O.all()->project(~[id: o|$o.id, e: o|$o.product.id->between(0, 5)])" + byId, trueFalseFalse);
        // the equality over a navigation, kept as a value (the same root cause: the read was typed [1])
        cases.put("|p::O.all()->project(~[id: o|$o.id, e: o|$o.product.id == 3])" + byId, trueFalseFalse);
        cases.put("|p::O.all()->project(~[id: o|$o.id, e: o|!($o.product.id > 0)])" + byId,
                List.of(List.of(1L, false), List.of(2L, true), List.of(3L, true)));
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
                    wrong.add(backend.type() + ": " + c.getKey() + " -> " + e.getClass().getSimpleName() + ": "
                            + String.valueOf(e.getMessage()).lines().findFirst().orElse(""));
                }
            }
        }
        assertEquals(List.of(), wrong, "every case on every database");
    }

    /** A mapping's own filter, a ###Relational definition, under a {@code !}: a verbatim position (the round-3 audit's
     *  note). Its dynaFunction ordering reads a column the store types alone, so no side is known to be empty and it is
     *  written as the database's definition, {@code NOT N > 0}, the row whose N is NULL not taken: as on main, before
     *  and after the one form (Equalities.falseWhereEmpty) took these positions. */
    @Test
    void aMappingsOwnFilterUnderANotIsTheDatabasesDefinition() throws Exception {
        String model = """
                ###Pure
                Class p::O { id: Integer[1]; n: Integer[0..1]; }
                ###Relational
                Database p::DB (
                  Table OT (ID INTEGER PRIMARY KEY, N INTEGER)
                  Filter NotPositive(not(OT.N > 0))
                )
                ###Mapping
                Mapping p::M (
                  p::O: Relational { ~filter [p::DB]NotPositive ~mainTable [p::DB] OT id: OT.ID, n: OT.N }
                )
                ###Connection
                RelationalDatabaseConnection p::C { store: p::DB; type: %s;
                    specification: LocalH2 { testDataSetupCSV: 'default\\nOT\\nID,N\\n1,1\\n2,\\n3,-1\\n'; };
                    auth: DefaultH2; }
                ###Runtime
                Runtime p::RT { mappings: [p::M]; connections: [ p::DB: [ c0: p::C ] ]; }
                """;
        List<String> wrong = new ArrayList<>();
        for (var backend : TestBackends.inProcess()) {
            try (Connection connection = backend.open()) {
                List<List<Object>> rows = Lean.established(model.formatted(backend.type()),
                        "|p::O.all()->project(~[id: o|$o.id])->sort(~id->ascending())", "p::RT", connection).rows();
                if (!List.of(List.of(3L)).equals(rows)) {
                    wrong.add(backend.type() + " -> " + rows);
                }
            }
        }
        assertEquals(List.of(), wrong, "every database");
    }
}
