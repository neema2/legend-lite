// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;

import java.math.BigDecimal;

/**
 * A VALUE NON-NEGATIVE BY ITS CONSTRUCTION (docs/designs/2026-12-12-ts-lean-sql.md, the lean SQL's steps): read off the
 * expression's shape, never its rows -- a non-negative literal, a square, an absolute value, a root, a CASE every arm
 * of which is one (or NULL), a clamp {@code CASE WHEN x < 0 THEN <one> ELSE x END}, and sums, products and quotients of
 * them. {@code sqrt} raises for a negative number, which its lowering checks by reading its operand a second time
 * ({@code CASE WHEN x < 0 THEN <raise> ELSE sqrt(x) END}); of an operand non-negative by construction the check can
 * never fire, and it is not written (on Snowflake a second read of a large operand doubles what it compiles).
 */
final class NonNegative {

    private NonNegative() {
    }

    /** Whether {@code e} is never negative, whatever its rows hold (NULL is no number, and no raise). */
    static boolean of(SqlExpr e) {
        return switch (e) {
            case SqlExpr.NullLit n -> true;
            // a raise is no value, negative or not (a nested root's own check)
            case SqlExpr.RaiseText r -> true;
            case SqlExpr.IntLit i -> i.value() >= 0;
            case SqlExpr.FloatLit f -> f.value() >= 0;
            case SqlExpr.DecimalLit d -> d.value().compareTo(BigDecimal.ZERO) >= 0;
            case SqlExpr.Group g -> of(g.inner());
            case SqlExpr.Cast c -> SqlExpr.raisesNothing(c) && of(c.value());
            case SqlExpr.Case c -> clamp(c) || c.whens().stream().allMatch(w -> of(w.then()))
                    && (c.otherwise() == null || of(c.otherwise()));
            case SqlExpr.Call c when c.fn() == SqlFn.ABS || c.fn() == SqlFn.SQRT || c.fn() == SqlFn.EXP -> true;
            case SqlExpr.Call c when c.fn() == SqlFn.TIMES && c.args().size() == 2
                    && c.args().get(0).equals(c.args().get(1)) -> true;
            case SqlExpr.Call c when c.fn() == SqlFn.PLUS || c.fn() == SqlFn.TIMES || c.fn() == SqlFn.DIVIDE ->
                    c.args().stream().allMatch(NonNegative::of);
            default -> false;
        };
    }

    /** {@code CASE WHEN x < 0 THEN <non-negative> ELSE x END}: x where it is not negative (or NULL), else the arm. */
    private static boolean clamp(SqlExpr.Case c) {
        if (c.whens().size() != 1 || c.otherwise() == null) {
            return false;
        }
        SqlExpr.Case.When w = c.whens().get(0);
        return w.condition() instanceof SqlExpr.Call less && less.fn() == SqlFn.LESS && less.args().size() == 2
                && zero(less.args().get(1)) && less.args().get(0).equals(c.otherwise()) && of(w.then());
    }

    /** Whether {@code e} is a literal zero (through a cast). */
    private static boolean zero(SqlExpr e) {
        return switch (e) {
            case SqlExpr.IntLit i -> i.value() == 0;
            case SqlExpr.FloatLit f -> f.value() == 0;
            case SqlExpr.DecimalLit d -> d.value().signum() == 0;
            case SqlExpr.Cast c -> zero(c.value());
            case SqlExpr.Group g -> zero(g.inner());
            default -> false;
        };
    }
}
