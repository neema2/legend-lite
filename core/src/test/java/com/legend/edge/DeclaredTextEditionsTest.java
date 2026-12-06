// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.Compiler;
import com.legend.compiler.spec.edition.Edition;
import org.junit.jupiter.api.Test;

import java.util.Locale;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A STRING PROPERTY READ THROUGH A JOIN FROM AN INT COLUMN, IN EACH EDITION (the honest-verdicts build's confirming
 * audit, S4, 2026-12-05; the user's ruling "Yes to both +1s", RULINGS item 17): the normalizer writes
 * {@code typeAsDeclared(read)}, its String target's own overload, and the code's edition gives it its function -- the
 * cast to the text in lite's and legend-pure's editions (ruling 1: "declared String, so it holds the text, by a cast in
 * the SQL"), the generic typeAsDeclared in legend-engine's, which reads the column bare as legend-engine's own SQL does
 * ({@code testUnionForSQLQueryMerging.pure}'s golden). Read as the SQL each edition plans; lite's answer, the text, is
 * run by {@code RelationalMappingIntegrationTest.testStringPropertyThroughAJoinOverIntegerColumn}.
 */
class DeclaredTextEditionsTest {

    private static final String MODEL = """
            ###Pure
            Class t::P { code: String[1]; }
            ###Relational
            Database t::DB ( Table PERSON ( ID INTEGER PRIMARY KEY, FID INTEGER )
                Table FIRM ( ID INTEGER PRIMARY KEY, NUM INTEGER ) Join PF(PERSON.FID = FIRM.ID) )
            ###Mapping
            Mapping t::M ( t::P: Relational { ~mainTable [t::DB] PERSON code: [t::DB]@PF | FIRM.NUM } )
            ###Connection
            RelationalDatabaseConnection t::Conn { store: t::DB; type: H2; specification: LocalH2 { }; auth: DefaultH2; }
            ###Runtime
            Runtime t::RT { mappings: [t::M]; connections: [ t::DB: [ c: t::Conn ] ]; }
            """;

    private static final String QUERY = "|t::P.all()->project(~[code:p|$p.code])";

    /** The SQL {@code edition} plans for the query, at the edge's connection (the compatibility doors' style). */
    private static String sql(Edition edition) {
        return Compiler.query(Compiler.compileModel(MODEL), QUERY).inEdition(edition)
                .plan("t::RT", PureText.EDGE_CONNECTION).sql().toLowerCase(Locale.ROOT);
    }

    /** Whether {@code sql} casts the join's column to text. */
    private static boolean castsToText(String sql) {
        return sql.matches("(?s).*cast\\([^()]*\\bnum\\b[^()]*\\bas varchar.*");
    }

    @Test
    void litesEditionReadsTheText() {
        String sql = sql(Edition.LITE);
        assertTrue(castsToText(sql), sql);
    }

    @Test
    void legendPuresEditionReadsTheText() {
        String sql = sql(Edition.PURE);
        assertTrue(castsToText(sql), sql);
    }

    @Test
    void legendEnginesEditionReadsTheColumnBare() {
        String sql = sql(Edition.ENGINE);
        assertTrue(sql.matches("(?s).*\\bnum\\b.*"), sql);
        assertFalse(sql.contains("cast("), sql);
    }
}
