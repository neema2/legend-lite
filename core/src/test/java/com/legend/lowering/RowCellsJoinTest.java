// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A ROW'S CELLS JOINED ({@code $r.values->makeString(...)}, {@code ->joinStrings(...)}): the call's arguments after
 * the cells are its separator, or its start, separator and end, or none ({@code makeString()}'s empty separator) --
 * the three overloads Pure has. Any other count is refused by name, never joined with no separator (the burn-down list
 * of step 8, G7: the interleave dropped the separator for two such arguments, and the product's join read none).
 */
class RowCellsJoinTest {

    private static final List<SqlExpr> CELLS = List.of(new SqlExpr.StringLit("a"), new SqlExpr.StringLit("b"));

    private static final SqlExpr SEP = new SqlExpr.StringLit(",");

    @Test
    @DisplayName("the interleave writes the separator between the cells for one argument and for three, none for none")
    void theInterleaveWritesTheSeparatorItIsGiven() {
        assertEquals(new SqlExpr.Call(SqlFn.CONCAT, List.of(CELLS.get(0), SEP, CELLS.get(1))),
                ValueCollections.rowCellsInterleaved(CELLS, List.of(SEP)));
        SqlExpr start = new SqlExpr.StringLit("[");
        SqlExpr end = new SqlExpr.StringLit("]");
        assertEquals(SqlExpr.Call.of(SqlFn.CONCAT, start, SqlExpr.Call.of(SqlFn.CONCAT,
                        new SqlExpr.Call(SqlFn.CONCAT, List.of(CELLS.get(0), SEP, CELLS.get(1))), end)),
                ValueCollections.rowCellsInterleaved(CELLS, List.of(start, SEP, end)));
        assertEquals(new SqlExpr.Call(SqlFn.CONCAT, CELLS), ValueCollections.rowCellsInterleaved(CELLS, List.of()));
    }

    @Test
    @DisplayName("two arguments after the cells, which no overload takes, are refused by name by both joins")
    void twoArgumentsAreRefusedByName() {
        List<SqlExpr> two = List.of(new SqlExpr.StringLit("["), SEP);
        IllegalStateException interleaved = assertThrows(IllegalStateException.class,
                () -> ValueCollections.rowCellsInterleaved(CELLS, two));
        assertTrue(interleaved.getMessage().contains("2 arguments after the cells"), interleaved.getMessage());
        IllegalStateException joined = assertThrows(IllegalStateException.class,
                () -> ValueCollections.rowCellsJoin(CELLS, two));
        assertTrue(joined.getMessage().contains("2 arguments after the cells"), joined.getMessage());
    }
}
