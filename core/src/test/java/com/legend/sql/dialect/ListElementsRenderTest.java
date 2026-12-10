// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.sql.dialect;

import com.legend.sql.DialectCapability;
import com.legend.sql.OutputCol;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlSelect;
import com.legend.sql.SqlSource;
import com.legend.sql.SqlType;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A list's elements with their places ({@link SqlSource.ListElements}) as the dialects whose forms differ write them
 *  (2026-12-10, the heavy-failures program's C3, its landing audits). */
class ListElementsRenderTest {

    private static final OutputCol ORD = new OutputCol("__ord", SqlType.Scalar.BIGINT, false);

    private static SqlSelect starOver(SqlExpr list, OutputCol element) {
        return new SqlSelect(List.of(), false, new SqlSource.ListElements(list, "__lv", element, ORD), null, List.of(),
                null, null, List.of(), null, null, List.of(element, ORD));
    }

    private static SqlExpr pair(long first, String second) {
        return new SqlExpr.StructLit(List.of(new SqlExpr.StructLit.Field("first", new SqlExpr.IntLit(first)),
                new SqlExpr.StructLit.Field("second", new SqlExpr.StringLit(second))));
    }

    private static SqlSelect pairs() {
        SqlExpr a = pair(1, "a");
        SqlType t = ((com.legend.sql.TypeFact.Typed) a.type()).type();
        return starOver(new SqlExpr.ArrayLit(List.of(a, pair(2, "b"))), new OutputCol("value", t, false));
    }

    @Test
    void mariaDbReadsExactlyTheTwoColumnsANestedNullThroughNullif() {
        String sql = new MariaDb().render(pairs());
        assertTrue(sql.contains("FOR ORDINALITY"), sql);
        assertTrue(sql.contains("NULLIF("), sql);
        assertTrue(sql.contains("AS \"value\"") && sql.contains("AS \"__ord\""), sql);
    }

    @Test
    void mySqlReadsANestedElementAsItIs() {
        // its JSON_TABLE answers a JSON null as SQL NULL, and 'null' would be compared as the JSON string "null"
        String sql = new MySql().render(pairs());
        assertTrue(sql.contains("FOR ORDINALITY"), sql);
        assertFalse(sql.contains("NULLIF("), sql);
    }

    @Test
    void aDecimalListIsTheLiteralsRowsOnMariaDb() {
        // a DECIMAL(38,18) column would clip a wider value: each value as written, with its place
        OutputCol d = new OutputCol("value", new SqlType.Decimal(38, 19), false);
        String sql = new MariaDb().render(starOver(new SqlExpr.ArrayLit(List.of(
                new SqlExpr.DecimalLit(new java.math.BigDecimal("1.0000000000000000001")),
                new SqlExpr.DecimalLit(new java.math.BigDecimal("2.5")))), d));
        assertFalse(sql.contains("JSON_TABLE"), sql);
        assertTrue(sql.contains("UNION ALL"), sql);
        assertTrue(sql.contains("1.0000000000000000001"), sql);
    }

    @Test
    void h2WritesALiteralsRowsAndRefusesAnyOtherList() {
        String sql = new H2().render(pairs());
        assertTrue(sql.contains("UNION ALL"), sql);
        assertFalse(sql.contains("UNNEST"), sql);
        SqlSelect compacted = starOver(new SqlExpr.CompactList(new SqlExpr.ArrayLit(List.of(new SqlExpr.IntLit(1),
                new SqlExpr.IntLit(2)))), new OutputCol("value", SqlType.Scalar.BIGINT, false));
        DialectCapability refused = assertThrows(DialectCapability.class, () -> new H2().render(compacted));
        assertEquals(true, refused.getMessage().contains("no literal"), refused.getMessage());
    }
}
