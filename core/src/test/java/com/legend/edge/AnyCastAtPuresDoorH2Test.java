// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.testbackend.TestBackends;
import com.legend.model.ConnectionDefinition.DatabaseType;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A VALUE AS WRITTEN AT LEGEND-PURE'S DOOR (the orchestrator, 2026-12-06, after piece 2A's audit): the compatibility
 * door's exact form of a TDS row's cell of another type than its column's compares {@code $row.col->cast(@Any)} with
 * the written cell, by run-time type and value. At legend-pure's door a {@code String} property over an INT column
 * is the text the property reads, {@code '1'}: compared as written with the Integer {@code 1} it is not equal -- the
 * database's coercion does not make {@code '1'} equal {@code 1}.
 */
class AnyCastAtPuresDoorH2Test {

    static final String MODEL = String.join("\n",
            "###Relational\nDatabase t::DB ( Table T ( ID INTEGER PRIMARY KEY, NUM INTEGER ) )",
            "###Pure",
            "Class t::P { number: String[1]; }",
            "###Mapping\nMapping t::M ( t::P: Relational { ~mainTable [t::DB]T number: [t::DB]T.NUM } )",
            "###Connection\nRelationalDatabaseConnection t::Conn { store: t::DB; type: H2; specification: LocalH2 {"
                    + " testDataSetupCSV: 'default\\nT\\nID,NUM\\n1,1\\n2,2\\n'; }; auth: DefaultH2; }",
            "###Runtime\nRuntime t::RT { mappings: [t::M]; connections: [ t::DB: [ c1: t::Conn ] ]; }",
            "");

    private static int rows(String filter) {
        return com.legend.testing.Lean.runAt(MODEL, "|t::P.all()->filter(p | " + filter
                + ")->project([p | $p.number], ['number'])", "t::RT", TestBackends.of(DatabaseType.H2),
                com.legend.testing.EdgeDoors.PURE).rows().size();
    }

    @Test
    void aStringPropertyOverAnIntColumnIsItsTextAndNotTheInteger() {
        // the property is the text: '1' is one row
        assertEquals(1, rows("$p.number == '1'"));
        // compared as written (Any) with the Integer 1: by type and value, no row
        assertEquals(0, rows("$p.number->cast(@meta::pure::metamodel::type::Any) == 1"));
    }
}
