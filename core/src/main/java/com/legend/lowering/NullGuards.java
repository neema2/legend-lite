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
 *   <li>it answers NULL when some operands are NULL ({@code CASE WHEN g1 IS NULL OR ... THEN NULL ELSE e END}), or a
 *       divisor is 0 ({@code ... OR d = 0 ...}): that divisor is written {@code NULLIF(d, 0)}, NULL where it is 0, as
 *       the guard answers (a ratio's {@code x / y} where y is 0, none);</li>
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
    private static final Set<SqlFn> STRICT = java.util.Collections.unmodifiableSet(java.util.EnumSet.of(SqlFn.PLUS,
            SqlFn.MINUS, SqlFn.TIMES, SqlFn.NEGATE, SqlFn.ABS));

    /** SQL's functions that raise nothing of their own on any dialect, though a NULL operand need not make them NULL
     *  (Postgres' GREATEST passes over a NULL, Snowflake's answers NULL): never read for strictness, only for quiet. */
    private static final Set<SqlFn> QUIET = java.util.Collections.unmodifiableSet(java.util.EnumSet.of(SqlFn.GREATEST,
            SqlFn.LEAST));

    private NullGuards() {
    }

    /** {@code e}, a guard SQL already gives left out; any other expression as it is. */
    static SqlExpr lean(SqlExpr e) {
        if (!(e instanceof SqlExpr.Case c) || c.whens().size() != 1 || c.otherwise() == null
                || !(c.whens().get(0).then() instanceof SqlExpr.NullLit)) {
            return e;
        }
        List<SqlExpr> nulls = new ArrayList<>();
        java.util.Map<SqlExpr, SqlExpr> zeros = new java.util.LinkedHashMap<>();
        if (!tests(c.whens().get(0).condition(), nulls, zeros)) {
            return e;
        }
        SqlExpr value = zeros.isEmpty() ? c.otherwise() : nullIfDivisors(c.otherwise(), zeros);
        for (SqlExpr g : nulls) {
            if (!SqlExpr.raisesNothing(g) || !strictIn(value, g)) {
                return e;
            }
        }
        for (SqlExpr g : zeros.keySet()) {
            if (!SqlExpr.raisesNothing(g) || !nullWhereZero(value, g)) {
                return e;
            }
        }
        List<SqlExpr> guarded = new ArrayList<>(nulls);
        guarded.addAll(zeros.keySet());
        return quietBut(value, guarded) ? value : e;
    }

    /** Whether {@code cond} is {@code g1 IS NULL OR d1 = 0 ...}: each {@code gi} added to {@code nulls}, each
     *  {@code di} to {@code zeros} with its zero literal. */
    private static boolean tests(SqlExpr cond, List<SqlExpr> nulls, java.util.Map<SqlExpr, SqlExpr> zeros) {
        return switch (cond) {
            case SqlExpr.Group g -> tests(g.inner(), nulls, zeros);
            case SqlExpr.Call call when call.fn() == SqlFn.OR ->
                    call.args().stream().allMatch(a -> tests(a, nulls, zeros));
            case SqlExpr.Call call when call.fn() == SqlFn.IS_NULL && call.args().size() == 1 -> {
                nulls.add(call.args().get(0));
                yield true;
            }
            case SqlExpr.Call call when EqSame.isEquality(call)
                    && (zero(call.args().get(1)) || zero(call.args().get(0))) -> {
                boolean right = zero(call.args().get(1));
                zeros.put(call.args().get(right ? 0 : 1), call.args().get(right ? 1 : 0));
                yield true;
            }
            default -> false;
        };
    }

    /** Whether {@code e} is a literal zero (through a cast or parentheses). */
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

    /** {@code e} with each divisor that is one of {@code zeros}' written {@code NULLIF(d, 0)}, through its strict
     *  operators and casts. */
    private static SqlExpr nullIfDivisors(SqlExpr e, java.util.Map<SqlExpr, SqlExpr> zeros) {
        return switch (e) {
            case SqlExpr.Group grp -> new SqlExpr.Group(nullIfDivisors(grp.inner(), zeros), grp.type());
            case SqlExpr.Cast cast -> new SqlExpr.Cast(nullIfDivisors(cast.value(), zeros), cast.target(),
                    cast.reason());
            case SqlExpr.Call call when call.fn() == SqlFn.DIVIDE && call.args().size() == 2 -> {
                SqlExpr d = call.args().get(1);
                SqlExpr divisor = divisorOf(d, zeros);
                yield SqlExpr.Call.of(SqlFn.DIVIDE, nullIfDivisors(call.args().get(0), zeros),
                        divisor != null ? divisor : nullIfDivisors(d, zeros));
            }
            case SqlExpr.Call call when STRICT.contains(call.fn()) -> SqlExpr.Call.of(call.fn(),
                    call.args().stream().map(a -> nullIfDivisors(a, zeros)).toArray(SqlExpr[]::new));
            default -> e;
        };
    }

    /** {@code NULLIF(d, 0)} where {@code d} (under its casts) is one of {@code zeros}, else null. */
    private static @com.legend.base.Nullable SqlExpr divisorOf(SqlExpr d, java.util.Map<SqlExpr, SqlExpr> zeros) {
        SqlExpr inner = d;
        while (inner instanceof SqlExpr.Cast c && SqlExpr.raisesNothing(c) || inner instanceof SqlExpr.Group) {
            inner = inner instanceof SqlExpr.Cast c ? c.value() : ((SqlExpr.Group) inner).inner();
        }
        SqlExpr z = zeros.get(inner);
        return z == null ? null : SqlExpr.Call.of(SqlFn.NULLIF, d, z);
    }

    /** Whether {@code e} is NULL wherever {@code d} is 0: a division by {@code NULLIF(<d>, 0)} on its strict path. */
    private static boolean nullWhereZero(SqlExpr e, SqlExpr d) {
        return switch (e) {
            case SqlExpr.Group grp -> nullWhereZero(grp.inner(), d);
            case SqlExpr.Cast cast -> SqlExpr.raisesNothing(cast) && nullWhereZero(cast.value(), d);
            case SqlExpr.Call call when call.fn() == SqlFn.DIVIDE && safeDivisor(call) -> {
                SqlExpr div = call.args().get(1);
                yield div instanceof SqlExpr.Call n && n.fn() == SqlFn.NULLIF && unwrapped(n.args().get(0)).equals(d)
                        || nullWhereZero(call.args().get(0), d) || nullWhereZero(div, d);
            }
            case SqlExpr.Call call when STRICT.contains(call.fn()) ->
                    call.args().stream().anyMatch(a -> nullWhereZero(a, d));
            default -> false;
        };
    }

    /** {@code e} under its casts and parentheses. */
    private static SqlExpr unwrapped(SqlExpr e) {
        SqlExpr inner = e;
        while (inner instanceof SqlExpr.Cast c && SqlExpr.raisesNothing(c) || inner instanceof SqlExpr.Group) {
            inner = inner instanceof SqlExpr.Cast c ? c.value() : ((SqlExpr.Group) inner).inner();
        }
        return inner;
    }

    /** A division that raises nothing and is NULL for a NULL operand on every database: its divisor a
     *  {@code NULLIF(..., 0)}, a literal other than zero, or a {@code GREATEST} of a literal above zero (at least that
     *  literal, or NULL: never zero -- timeseries::bounded's {@code c / max(1.0, abs(c))}). */
    private static boolean safeDivisor(SqlExpr.Call div) {
        SqlExpr d = div.args().get(1);
        return d instanceof SqlExpr.Call n && n.fn() == SqlFn.NULLIF && n.args().size() == 2 && zero(n.args().get(1))
                || (d instanceof SqlExpr.IntLit || d instanceof SqlExpr.FloatLit || d instanceof SqlExpr.DecimalLit)
                        && !zero(d)
                || unwrapped(d) instanceof SqlExpr.Call g && g.fn() == SqlFn.GREATEST
                        && g.args().stream().anyMatch(NullGuards::positive);
    }

    /** Whether {@code e} is a literal above zero (through casts and parentheses). */
    private static boolean positive(SqlExpr e) {
        return switch (unwrapped(e)) {
            case SqlExpr.IntLit i -> i.value() > 0;
            case SqlExpr.FloatLit f -> f.value() > 0;
            case SqlExpr.DecimalLit dl -> dl.value().signum() > 0;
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
            case SqlExpr.Call call when STRICT.contains(call.fn()) || nullPassing(call) ->
                    call.args().stream().anyMatch(a -> strictIn(a, g));
            default -> false;
        };
    }

    /** A safe division ({@link #safeDivisor}) or a {@code NULLIF(x, 0)}: NULL for a NULL operand, raising nothing. */
    private static boolean nullPassing(SqlExpr.Call call) {
        return call.fn() == SqlFn.DIVIDE && call.args().size() == 2 && safeDivisor(call)
                || call.fn() == SqlFn.NULLIF && call.args().size() == 2 && zero(call.args().get(1));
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
            case SqlExpr.Call call when STRICT.contains(call.fn()) || QUIET.contains(call.fn()) || nullPassing(call) ->
                    call.args().stream().allMatch(a -> quietBut(a, guarded));
            case SqlExpr.Column col -> true;
            case SqlExpr.IntLit lit -> true;
            case SqlExpr.FloatLit lit -> true;
            case SqlExpr.DecimalLit lit -> true;
            default -> false;
        };
    }
}
