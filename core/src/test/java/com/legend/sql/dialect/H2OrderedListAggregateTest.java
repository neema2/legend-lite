// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.sql.dialect;

import com.legend.sql.OutputCol;
import com.legend.sql.SqlAgg;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlSelect;
import com.legend.sql.SqlSource;
import com.legend.sql.SqlType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * H2's ORDERED LIST AGGREGATE WRITES WHERE ITS NULL KEYS GO, never leaving it to the session (the one-edition
 * program's batch A, F9, 2026-12-03; pinned 2026-12-04, owed since batch A's audit: "no test pins it and nobody posted
 * it as a moved answer"). An H2 session's {@code DEFAULT_NULL_ORDERING} is its connection's data: lite's own H2 runs
 * {@code LOW}, legend-engine's {@code HIGH} ({@code H2.PRODUCT_SETTINGS}, {@code edge.PureText}). A key written bare
 * inside {@code JSON_ARRAYAGG(... ORDER BY k)} would then order its NULLs by which door opened the session, so the same
 * plan could answer two ways. Every other sort key lite writes carries its null order ({@code AnsiSqlRenderer.sortKey}:
 * NULL the largest, so last on an ascending key and first on a descending one); this one does too.
 *
 * <p>The moved answer this records: on lite's own H2, an ascending ordered list aggregate over keys that hold a NULL
 * lists that row LAST where the session's {@code LOW} listed it first.
 */
class H2OrderedListAggregateTest {

    private static final SqlSource.Table T = new SqlSource.Table("t", "t0",
            List.of(new OutputCol("k", SqlType.Scalar.INTEGER, true), new OutputCol("v", SqlType.Scalar.VARCHAR, true)),
            false, Map.of(), com.legend.sql.NameQuoting.BARE);

    private static SqlExpr.Column col(String name, SqlType type) {
        return SqlExpr.Column.of("t0", name, type, true, OutputCol.Origin.PHYSICAL);
    }

    private static String listOrderedBy(boolean ascending, SqlSelect.SortKey.NullOrder written) {
        SqlExpr list = new SqlAgg.Reducer(SqlAgg.Fn.LIST, List.of(col("v", SqlType.Scalar.VARCHAR)), false,
                List.of(new SqlSelect.SortKey(col("k", SqlType.Scalar.INTEGER), ascending, written, null)));
        return new H2().render(new SqlSelect(List.of(new SqlSelect.Projection(list, "vs", null)), false, T, null,
                List.of(), null, null, List.of(), null, null, List.of()));
    }

    @Test
    void anAscendingKeyWrittenWithNoNullOrderPutsItsNullsLast() {
        String sql = listOrderedBy(true, null);
        assertTrue(sql.contains("JSON_ARRAYAGG(") && sql.contains(" NULLS LAST"), sql);
    }

    @Test
    void aDescendingKeyWrittenWithNoNullOrderPutsItsNullsFirst() {
        String sql = listOrderedBy(false, null);
        assertTrue(sql.contains("JSON_ARRAYAGG(") && sql.contains(" DESC NULLS FIRST"), sql);
    }

    @Test
    void aKeyThatStatesItsNullOrderKeepsIt() {
        String sql = listOrderedBy(true, SqlSelect.SortKey.NullOrder.NULLS_FIRST);
        assertTrue(sql.contains(" NULLS FIRST") && !sql.contains(" NULLS LAST"), sql);
    }
}
