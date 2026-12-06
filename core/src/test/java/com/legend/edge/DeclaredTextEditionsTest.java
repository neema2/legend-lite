// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.Compiler;
import com.legend.compiler.spec.edition.Edition;
import org.junit.jupiter.api.Test;

import java.util.Locale;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
                .withConnectionData(PureText.ENGINE_CONNECTION_DATA).plan("t::RT").sql().toLowerCase(Locale.ROOT);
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

    /** The row works backwards too (the fold's audit, 2026-12-06): outside a store query {@code EditionRules.puresOwn}
     *  inverts legend-engine's row, so a GENERIC typeAsDeclared there -- a numeric target included -- becomes the String
     *  target's overload with its own type kept ({@code OutsideAStoreQuery.call}). Its answer is the value's: one
     *  lowering rule serves both overloads ({@code Scalars}, the shared rule, load-bearing). Pinned: the call after the
     *  inversion keeps its Integer type, and a query over it plans what the bare value plans, in every edition. */
    @Test
    void aNumericTypeAsDeclaredOutsideAStoreQueryKeepsItsTypeAndItsSql() {
        com.legend.compiler.element.ModelContext ctx = Compiler.compileModel(MODEL);
        com.legend.compiler.element.type.ExprType one = new com.legend.compiler.element.type.ExprType(
                com.legend.compiler.element.type.Type.Primitive.INTEGER,
                com.legend.compiler.element.type.Multiplicity.Bounded.ONE);
        var generic = ctx.findFunctionById(com.legend.model.FunctionId.of(
                com.legend.builtin.Pure.TYPE_AS_DECLARED__ANY_01__T_1).qualified());
        var call = new com.legend.compiler.spec.typed.TypedNativeCall(generic.get(0),
                java.util.List.of(new com.legend.compiler.spec.typed.TypedCInteger(7, one)), one);
        com.legend.compiler.spec.typed.TypedSpec outside =
                com.legend.compiler.spec.edition.OutsideAStoreQuery.call(call, ctx);
        assertEquals(com.legend.model.FunctionId.of(com.legend.builtin.Pure.TYPE_AS_DECLARED__ANY_01),
                ((com.legend.compiler.spec.typed.TypedNativeCall) outside).callee().id(), outside.toString());
        assertEquals(one, outside.info());
        for (Edition edition : Edition.values()) {
            assertEquals(planned(edition, "|7 + 1"), planned(edition, "|meta::legend::lite::typeAsDeclared(7, @Integer) + 1"),
                    edition.name());
        }
    }

    /** {@code query}'s SQL and answer type planned in {@code edition} at the edge's connection. */
    private static String planned(Edition edition, String query) {
        var q = Compiler.query(Compiler.compileModel(MODEL), query).inEdition(edition);
        var plan = q.withConnectionData(PureText.ENGINE_CONNECTION_DATA).plan("t::RT");
        return plan.rootType() + " :: " + plan.sql();
    }
}
