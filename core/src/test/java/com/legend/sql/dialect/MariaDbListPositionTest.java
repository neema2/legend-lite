// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.sql.dialect;

import com.legend.sql.OutputCol;
import com.legend.sql.SqlAgg;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlSelect;
import com.legend.sql.SqlSource;
import com.legend.sql.SqlType;
import com.legend.sql.SqlUnion;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A LIST'S ROWS NUMBERED BY THEIR POSITIONS ON MARIADB (step 8's round 2, item 6, 2026-12-01): a {@code ROW_NUMBER()
 * OVER ()} over a literal list's UNION ALL is ordered by a position each branch carries, since MariaDB's window sorts
 * its input with a filesort that keeps no arrival order (PCT channel B's list asserts failed in a different set each
 * run, the lists rotated). Planning only: the SQL is read, nothing runs.
 */
class MariaDbListPositionTest {

    private static final OutputCol VALUE = new OutputCol("value", SqlType.Scalar.BIGINT, true);

    private static SqlSelect one(long v) {
        return new SqlSelect(List.of(new SqlSelect.Projection(new SqlExpr.IntLit(v), "value", VALUE)), false,
                new SqlSource.Dual(), null, List.of(), null, null, List.of(), null, null, List.of(VALUE));
    }

    @Test
    void anArrivalNumberOverALiteralListIsItsBranchOrder() {
        SqlUnion list = new SqlUnion(List.of(one(1), one(2), one(3)), true, List.of(VALUE));
        SqlExpr rn = new SqlExpr.WindowCall(new SqlAgg.RankingFn(SqlAgg.Fn.ROW_NUMBER, List.of()), List.of(),
                List.of(), null);
        OutputCol rnOut = new OutputCol("__rn", SqlType.Scalar.BIGINT, false);
        SqlSelect numbered = new SqlSelect(List.of(
                new SqlSelect.Projection(SqlExpr.Column.derived("__b", "value"), "value", VALUE),
                new SqlSelect.Projection(rn, "__rn", rnOut)), false, new SqlSource.Subselect(list, "__b", null), null,
                List.of(), null, null, List.of(), null, null, List.of(VALUE, rnOut));
        String sql = new MariaDb().render(numbered);
        assertTrue(sql.contains("ROW_NUMBER() OVER (ORDER BY"), sql);
        assertTrue(sql.contains("__lpos"), sql);
        assertFalse(sql.contains("OVER ()"), sql);
    }

    /** The batch's later sides read their list as a join's left, beside the first side's count: numbered so too. */
    @Test
    void aListReadAsAJoinsLeftIsNumberedByItsBranchOrder() {
        SqlUnion list = new SqlUnion(List.of(one(1), one(2), one(3)), true, List.of(VALUE));
        OutputCol nOut = new OutputCol("__n", SqlType.Scalar.BIGINT, false);
        SqlSelect count = new SqlSelect(List.of(new SqlSelect.Projection(new SqlExpr.IntLit(3), "__n", nOut)), false,
                new SqlSource.Dual(), null, List.of(), null, null, List.of(), null, null, List.of(nOut));
        SqlSource from = new SqlSource.Join(new SqlSource.Subselect(list, "__b", null),
                new SqlSource.Subselect(count, "__g0", null), SqlSource.Join.Kind.CROSS, null);
        SqlExpr rn = new SqlExpr.WindowCall(new SqlAgg.RankingFn(SqlAgg.Fn.ROW_NUMBER, List.of()), List.of(),
                List.of(), null);
        OutputCol rnOut = new OutputCol("__rn", SqlType.Scalar.BIGINT, false);
        SqlSelect numbered = new SqlSelect(List.of(
                new SqlSelect.Projection(SqlExpr.Column.derived("__b", "value"), "value", VALUE),
                new SqlSelect.Projection(rn, "__rn", rnOut)), false, from, null, List.of(), null, null, List.of(),
                null, null, List.of(VALUE, rnOut));
        String sql = new MariaDb().render(numbered);
        assertTrue(sql.contains("ROW_NUMBER() OVER (ORDER BY") && sql.contains("__lpos"), sql);
        assertTrue(sql.contains("CROSS JOIN"), sql);
        assertFalse(sql.contains("OVER ()"), sql);
    }

    private static String numberedOver(com.legend.sql.SqlQuery list) {
        SqlExpr rn = new SqlExpr.WindowCall(new SqlAgg.RankingFn(SqlAgg.Fn.ROW_NUMBER, List.of()), List.of(),
                List.of(), null);
        OutputCol rnOut = new OutputCol("__rn", SqlType.Scalar.BIGINT, false);
        return new MariaDb().render(new SqlSelect(List.of(
                new SqlSelect.Projection(SqlExpr.Column.derived("__b", "value"), "value", VALUE),
                new SqlSelect.Projection(rn, "__rn", rnOut)), false, new SqlSource.Subselect(list, "__b", null), null,
                List.of(), null, null, List.of(), null, null, List.of(VALUE, rnOut)));
    }

    /** The typed empty seed (a branch {@code WHERE FALSE}) and a star over the union keep the positions (the lane's
     *  remaining shapes: fold's empty accumulator, a variant's flatten). */
    @Test
    void anEmptySeedBranchAndAStarOverTheListKeepThePositions() {
        SqlSelect seed = one(0).withWhere(new SqlExpr.BoolLit(false));
        String seeded = numberedOver(new SqlUnion(List.of(seed, one(1), one(2)), true, List.of(VALUE)));
        assertTrue(seeded.contains("ORDER BY") && seeded.contains("__lpos"), seeded);
        assertFalse(seeded.contains("OVER ()"), seeded);
        SqlSource.Subselect union = new SqlSource.Subselect(new SqlUnion(List.of(one(1), one(2)), true,
                List.of(VALUE)), "t1", null);
        SqlSelect star = new SqlSelect(List.of(), false, union, null, List.of(), null, null, List.of(), null, null,
                union.outputs());
        String starred = numberedOver(star);
        assertTrue(starred.contains("__lpos"), starred);
        assertFalse(starred.contains("OVER ()"), starred);
    }
}
