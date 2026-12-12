// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * A NULL GUARD SQL ALREADY GIVES, NOT WRITTEN (docs/designs/2026-12-12-ts-lean-sql.md, step 2). A program that keeps
 * SQL's NULL arithmetic in Pure guards each optional operand -- {@code if($a->isEmpty() || $b->isEmpty(), |[],
 * |$a->toOne() - $b->toOne())}, the #TS translator's {@code SqlToPure.strict} -- which lowers to
 * {@code CASE WHEN a IS NULL OR b IS NULL THEN NULL ELSE a - b END}. SQL's {@code a - b} is NULL there already, so the
 * guard only reads each operand again; on Snowflake, which writes each column read out in full through every level
 * below, those reads multiply (macd C's two such guards are half its written-out size, #245's record).
 *
 * <p>The guard is left out where that changes nothing, on every database:
 * <ul>
 *   <li>it answers NULL when some operands are NULL ({@code CASE WHEN g1 IS NULL OR ... THEN NULL ELSE e END});</li>
 *   <li>{@code e} is NULL wherever any {@code gi} is: built of the NULL-strict operators ({@link #STRICT}: SQL's
 *       arithmetic that is NULL for a NULL operand and checks nothing of its own on any dialect; DIVIDE, MOD and the
 *       math functions are not among them, as a dialect may write a check around them) and casts, down to each
 *       {@code gi};</li>
 *   <li>nothing else {@code e} reads can raise: every other leaf is a column or a literal, so the operands the guard
 *       left unevaluated raise nothing evaluated.</li>
 * </ul>
 * The Pure keeps its guard: it says what the program means; only its SQL is left out, where SQL gives the same answer.
 */
final class NullGuards {

    /** SQL's operators that are NULL for a NULL operand and write no check of their own on any dialect. */
    private static final Set<SqlFn> STRICT = java.util.EnumSet.of(SqlFn.PLUS, SqlFn.MINUS, SqlFn.TIMES, SqlFn.NEGATE,
            SqlFn.ABS);

    private NullGuards() {
    }

    /** {@code e}, a guard SQL already gives left out; any other expression as it is. */
    static SqlExpr lean(SqlExpr e) {
        if (!(e instanceof SqlExpr.Case c) || c.whens().size() != 1 || c.otherwise() == null
                || !(c.whens().get(0).then() instanceof SqlExpr.NullLit)) {
            return e;
        }
        List<SqlExpr> guarded = new ArrayList<>();
        if (!nullTests(c.whens().get(0).condition(), guarded)) {
            return e;
        }
        SqlExpr value = c.otherwise();
        for (SqlExpr g : guarded) {
            if (!SqlExpr.raisesNothing(g) || !strictIn(value, g)) {
                return e;
            }
        }
        return quietBut(value, guarded) ? value : e;
    }

    /** Whether {@code cond} is {@code g1 IS NULL OR g2 IS NULL ...}, each {@code gi} added to {@code into}. */
    private static boolean nullTests(SqlExpr cond, List<SqlExpr> into) {
        return switch (cond) {
            case SqlExpr.Group g -> nullTests(g.inner(), into);
            case SqlExpr.Call call when call.fn() == SqlFn.OR ->
                    call.args().stream().allMatch(a -> nullTests(a, into));
            case SqlExpr.Call call when call.fn() == SqlFn.IS_NULL && call.args().size() == 1 -> {
                into.add(call.args().get(0));
                yield true;
            }
            default -> false;
        };
    }

    /** Whether {@code e} is NULL wherever {@code g} is: {@code g} itself, or a strict operator or a cast over it. */
    private static boolean strictIn(SqlExpr e, SqlExpr g) {
        if (e.equals(g)) {
            return true;
        }
        return switch (e) {
            case SqlExpr.Group grp -> strictIn(grp.inner(), g);
            case SqlExpr.Cast cast -> SqlExpr.raisesNothing(cast) && strictIn(cast.value(), g);
            case SqlExpr.Call call when STRICT.contains(call.fn()) -> call.args().stream().anyMatch(a -> strictIn(a, g));
            default -> false;
        };
    }

    /** Whether everything {@code e} reads, down through its strict operators and casts, is one of {@code guarded}, a
     *  column or a literal. */
    private static boolean quietBut(SqlExpr e, List<SqlExpr> guarded) {
        if (guarded.contains(e)) {
            return true;
        }
        return switch (e) {
            case SqlExpr.Group grp -> quietBut(grp.inner(), guarded);
            case SqlExpr.Cast cast -> SqlExpr.raisesNothing(cast) && quietBut(cast.value(), guarded);
            case SqlExpr.Call call when STRICT.contains(call.fn()) ->
                    call.args().stream().allMatch(a -> quietBut(a, guarded));
            case SqlExpr.Column col -> true;
            case SqlExpr.IntLit lit -> true;
            case SqlExpr.FloatLit lit -> true;
            case SqlExpr.DecimalLit lit -> true;
            default -> false;
        };
    }
}
