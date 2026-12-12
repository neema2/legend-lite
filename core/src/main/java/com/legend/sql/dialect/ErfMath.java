// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.sql.dialect;

import com.legend.sql.OutputCol;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import com.legend.sql.SqlRewriter;
import com.legend.sql.SqlSelect;
import com.legend.sql.SqlSource;
import com.legend.sql.SqlType;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Portable IEEE-754 double-precision decomposition of {@link SqlFn#ERF}
 * ({@code erf(x) = (2 / sqrt(pi)) * integral_0^x exp(-t^2) dt}), combining Sun {@code fdlibm}
 * ({@code s_erf.c}) rational minimax coefficients on {@code |x| <= 0.84375} with W. J. Cody's
 * {@code CALERF} Chebyshev rational minimax approximations on {@code (0.84375, 4.0]} and
 * {@code (4.0, 27.0)} (Mathematics of Computation 23(107), 1969, pp. 631&ndash;637; dense-grid
 * max error {@code <= 1 ulp} across Region 1 and {@code < 2 ulp} / {@code <= 1.5e-16} everywhere,
 * {@code NULL}- and {@code NaN}-preserving).
 *
 * <p>Derived in part from Sun Microsystems {@code fdlibm} ({@code s_erf.c}):
 * Copyright (C) 1993 by Sun Microsystems, Inc. All rights reserved.
 * Developed at SunSoft, a Sun Microsystems, Inc. business.
 * Permission to use, copy, modify, and distribute this software is freely granted,
 * provided that this notice is preserved.
 *
 * <p>Dialects with a native or one-call {@code erf} ({@link Postgres} 16+, {@link ClickHouse},
 * {@link Trino}) set {@link AnsiSqlRenderer#spellsErf()}; {@link DuckDb} sets
 * {@link AnsiSqlRenderer#expandsErfInline()} for ordinary single-level compound expressions
 * (its engine deduplicates repeated subexpressions) and switches to scalar-subquery binding
 * when the argument itself nests {@code ERF} or exceeds 32 AST nodes so nested {@code erf}
 * grows linearly rather than exponentially; {@link SQLite} and {@link BigQuery} bind compound
 * arguments once via {@code SqlSource.Dual} scalar subquery ({@link AnsiSqlRenderer#bindsErfArg()});
 * other dialects expand simple (column/literal) arguments and refuse compound arguments
 * by name ({@code "compute it in a materialized subquery column first"}) until scalar sharing or a measured binding lands.
 */
final class ErfMath {

    private static final int MAX_INLINE_ARG_NODES = 32;

    private ErfMath() {
    }

    static final class Expansion extends SqlRewriter {

        private final boolean bindArg;
        private final boolean expandInline;
        private final int[] fresh = {0};
        private final Map<SqlExpr, SqlExpr> boundCalls = new HashMap<>();

        Expansion(boolean bindArg, boolean expandInline) {
            this.bindArg = bindArg;
            this.expandInline = expandInline;
        }

        @Override
        protected SqlExpr expr(SqlExpr e) {
            if (e instanceof SqlExpr.Call c && c.fn() == SqlFn.ERF) {
                SqlExpr rawArg = c.args().get(0);
                if (isSimple(rawArg)) {
                    return of(rawArg);
                }
                if (hasWindowOrAggregate(rawArg)) {
                    throw new com.legend.sql.DialectCapability(
                            "erf() on a window or aggregate expression is not supported directly;"
                                    + " compute it in a subquery column first");
                }
                if (drawsAfresh(rawArg)) {
                    throw new com.legend.sql.DialectCapability(
                            "erf() on a volatile expression (such as random() or uuid) is not supported directly"
                                    + " because expansion or uncorrelated scalar-subquery binding would alter per-row draws;"
                                    + " compute it in a subquery column first");
                }
                if (expandInline && nodeCount(rawArg, MAX_INLINE_ARG_NODES + 1) <= MAX_INLINE_ARG_NODES) {
                    return of(rawArg);
                }
                if (!bindArg && !expandInline) {
                    throw new com.legend.sql.DialectCapability(
                            "erf() on a compound expression is not supported on this dialect without scalar binding;"
                                    + " compute it in a materialized subquery column first"
                                    + " (a bare extend() may be fused by the planner)");
                }
                SqlExpr known = boundCalls.get(rawArg);
                if (known != null) {
                    return known;
                }
                String alias = "__erf" + fresh[0]++;
                OutputCol xCol = new OutputCol("__erf_x", SqlType.Scalar.DOUBLE, true);
                SqlExpr ref = SqlExpr.Column.of(alias, "__erf_x", SqlType.Scalar.DOUBLE, true, OutputCol.Origin.DERIVED);
                SqlSelect bind = new SqlSelect(
                        List.of(new SqlSelect.Projection(rawArg, "__erf_x", xCol)),
                        false, new SqlSource.Dual(), null, List.of(), null, null, List.of(), null, null, List.of());
                SqlExpr body = of(ref);
                SqlSelect use = new SqlSelect(
                        List.of(new SqlSelect.Projection(body, "v", new OutputCol("v", SqlType.Scalar.DOUBLE, true))),
                        false, new SqlSource.Subselect(bind, alias, null), null, List.of(), null, null, List.of(),
                        null, null, List.of());
                SqlExpr sq = new SqlExpr.ScalarSubquery(use);
                boundCalls.put(rawArg, sq);
                return sq;
            }
            return super.expr(e);
        }

        private static boolean isSimple(SqlExpr e) {
            return e instanceof SqlExpr.Column
                    || e instanceof SqlExpr.StoredRead
                    || e instanceof SqlExpr.PlanParam
                    || e instanceof SqlExpr.FloatLit
                    || e instanceof SqlExpr.IntLit
                    || e instanceof SqlExpr.DecimalLit
                    || e instanceof SqlExpr.NullLit
                    || (e instanceof SqlExpr.Group g && isSimple(g.inner()))
                    || (e instanceof SqlExpr.Cast c && isSimple(c.value()))
                    || (e instanceof SqlExpr.Call call && call.fn() == SqlFn.NEGATE && isSimple(call.args().get(0)))
                    || (e instanceof SqlExpr.Call call && call.fn() == SqlFn.MINUS
                            && isZeroLiteral(call.args().get(0)) && isSimple(call.args().get(1)));
        }

        private static boolean isZeroLiteral(SqlExpr e) {
            return (e instanceof SqlExpr.IntLit i && i.value() == 0)
                    || (e instanceof SqlExpr.FloatLit f && f.value() == 0.0)
                    || (e instanceof SqlExpr.Cast c && isZeroLiteral(c.value()));
        }

        private static boolean hasWindowOrAggregate(SqlExpr e) {
            if (e instanceof SqlExpr.WindowCall
                    || e instanceof SqlExpr.RowOrder
                    || e instanceof com.legend.sql.SqlAgg
                    || com.legend.sql.SqlAgg.aggregatesSelect(e)) {
                return true;
            }
            for (SqlExpr ch : e.children()) {
                if (hasWindowOrAggregate(ch)) {
                    return true;
                }
            }
            return false;
        }

        private static boolean drawsAfresh(SqlExpr e) {
            if (e instanceof SqlExpr.Call c && c.fn().drawsAfresh()) {
                return true;
            }
            for (SqlExpr ch : e.children()) {
                if (drawsAfresh(ch)) {
                    return true;
                }
            }
            return false;
        }

        private static int nodeCount(SqlExpr e, int cap) {
            if (e instanceof SqlExpr.ScalarSubquery
                    || e instanceof SqlExpr.Exists
                    || e instanceof SqlExpr.InSubquery) {
                return cap;
            }
            int count = 1;
            for (SqlExpr ch : e.children()) {
                count += nodeCount(ch, cap - count);
                if (count >= cap) {
                    return count;
                }
            }
            return count;
        }
    }

    /** Sun {@code fdlibm} + Cody (1969) rational minimax expression for {@code erf(x)} over SQL primitives. */
    static SqlExpr of(SqlExpr rawX) {
        return ofBound(new SqlExpr.Cast(rawX, SqlType.Scalar.DOUBLE, SqlExpr.Reason.DIALECT));
    }

    /** Sun {@code fdlibm} + Cody (1969) rational minimax expression when {@code x} is already a bound {@code DOUBLE} reference. */
    static SqlExpr ofBound(SqlExpr x) {
        SqlExpr ax = call(SqlFn.ABS, x);
        SqlExpr xNonNeg = call(SqlFn.GREATER_EQUAL, x, lit(0.0));

        // Portable NaN predicate across both IEEE-754 dialects (x <> x) and total-order SQL dialects
        // such as DuckDB/Postgres/H2 where NaN = NaN and NaN > +Infinity > 0.0 (so both x > 0 and -x > 0).
        SqlExpr isNan = call(SqlFn.OR,
                call(SqlFn.NOT_EQUAL, x, x),
                call(SqlFn.AND,
                        call(SqlFn.GREATER, x, lit(0.0)),
                        call(SqlFn.GREATER, neg(x), lit(0.0))));

        // Clamp |x| <= 27.0 before polynomial powers and exp(-x^2) so eager untaken-branch evaluation
        // on huge |x| (> 1.34e154 or +Infinity) can never overflow x^2 or ax^8 on strict SQL dialects.
        SqlExpr clampedAx = call(SqlFn.LEAST, ax, lit(27.0));

        // Region 1 (fdlibm s_erf.c): |x| <= 0.84375 -> x + x * P(x^2) / Q(x^2). Its fraction is evaluated on
        // min(x^2, 0.84375^2): Q has a zero near |x| = 7.74, inside the 27 clamp, and a dialect that evaluates an
        // untaken CASE arm eagerly must never divide by it (review E-8, 2026-12-01).
        SqlExpr xSq = mul(clampedAx, clampedAx);
        SqlExpr xSq1 = call(SqlFn.LEAST, xSq, lit(0.7119140625));
        SqlExpr p1 = horner(xSq1,
                -2.37630166566501626084e-05,
                -5.77027029648944159157e-03,
                -2.84817495755985104766e-02,
                -3.25042107247001499370e-01,
                1.28379167095512558561e-01);
        SqlExpr q1 = horner(xSq1,
                -3.96022827877536812320e-06,
                1.32494738004321644526e-04,
                5.08130628187576562776e-03,
                6.50222499887672944485e-02,
                3.97917223959155352819e-01,
                1.0);
        SqlExpr branch1 = add(x, mul(x, div(p1, q1)));

        // Guarded exp(-min(|x|, 27)^2) so eager evaluation on huge |x| cannot overflow x^2 or underflow noisily
        SqlExpr expNegSq = call(SqlFn.EXP, neg(call(SqlFn.LEAST, xSq, lit(700.0))));

        // Region 2 (Cody CALERF): 0.84375 < |x| <= 4.0 -> signed (1 - exp(-x^2) * R(|x|) / S(|x|))
        SqlExpr p2 = horner(clampedAx,
                2.15311535474403846e-08,
                5.64188496988670089e-01,
                8.88314979438837594e+00,
                6.61191906371416295e+01,
                2.98635138197400131e+02,
                8.81952221241769090e+02,
                1.71204761263407058e+03,
                2.05107837782607147e+03,
                1.23033935479799725e+03);
        SqlExpr q2 = horner(clampedAx,
                1.0,
                1.57449261107098347e+01,
                1.17693950891312499e+02,
                5.37181101862009858e+02,
                1.62138957456669019e+03,
                3.29079923573345963e+03,
                4.36261909014324716e+03,
                3.43936767414372164e+03,
                1.23033935480374942e+03);
        SqlExpr erfc2 = mul(expNegSq, div(p2, q2));
        SqlExpr branch2 = signedComplement(xNonNeg, erfc2);

        // Region 3 (Cody CALERF): 4.0 < |x| < 27.0 -> asymptotic expansion in y^2 = 1 / max(|x|, 4.0)^2 (zero-div safe everywhere)
        SqlExpr safeAx = call(SqlFn.GREATEST, clampedAx, lit(4.0));
        SqlExpr invSq = div(lit(1.0), mul(safeAx, safeAx));
        SqlExpr p3 = horner(invSq,
                1.63153871373020978e-02,
                3.05326634961232344e-01,
                3.60344899949804439e-01,
                1.25781726111229246e-01,
                1.60837851487422766e-02,
                6.58749161529837803e-04);
        SqlExpr q3 = horner(invSq,
                1.0,
                2.56852019228982242e+00,
                1.87295284992346047e+00,
                5.27905102951428412e-01,
                6.05183413124413191e-02,
                2.33520497626869185e-03);
        SqlExpr erfc3 = div(mul(expNegSq, sub(lit(0.5641895835477563), mul(invSq, div(p3, q3)))), safeAx);
        SqlExpr branch3 = signedComplement(xNonNeg, erfc3);

        // Region 4: |x| >= 27.0 -> +/- 1.0 to IEEE-754 double precision
        SqlExpr branch4 = new SqlExpr.Case(
                List.of(new SqlExpr.Case.When(xNonNeg, lit(1.0))),
                lit(-1.0),
                SqlExpr.Reason.DIALECT);

        return new SqlExpr.Case(List.of(
                new SqlExpr.Case.When(call(SqlFn.IS_NULL, x), new SqlExpr.NullLit()),
                new SqlExpr.Case.When(isNan, x),
                new SqlExpr.Case.When(call(SqlFn.LESS_EQUAL, ax, lit(0.84375)), branch1),
                new SqlExpr.Case.When(call(SqlFn.LESS_EQUAL, ax, lit(4.0)), branch2),
                new SqlExpr.Case.When(call(SqlFn.LESS, ax, lit(27.0)), branch3),
                new SqlExpr.Case.When(call(SqlFn.GREATER_EQUAL, ax, lit(27.0)), branch4)),
                x,
                SqlExpr.Reason.DIALECT);
    }

    private static SqlExpr signedComplement(SqlExpr xNonNeg, SqlExpr erfc) {
        SqlExpr sign = new SqlExpr.Case(
                List.of(new SqlExpr.Case.When(xNonNeg, lit(1.0))),
                lit(-1.0),
                SqlExpr.Reason.DIALECT);
        return mul(sign, sub(lit(1.0), erfc));
    }

    private static SqlExpr horner(SqlExpr z, double... coeffs) {
        SqlExpr acc = lit(coeffs[0]);
        for (int i = 1; i < coeffs.length; i++) {
            acc = add(mul(acc, z), lit(coeffs[i]));
        }
        return acc;
    }

    private static SqlExpr lit(double v) {
        return SqlExpr.FloatLit.of(v, SqlExpr.FloatLit.Kind.DOUBLE);
    }

    private static SqlExpr add(SqlExpr a, SqlExpr b) {
        return SqlExpr.Call.of(SqlFn.PLUS, a, b);
    }

    private static SqlExpr sub(SqlExpr a, SqlExpr b) {
        return SqlExpr.Call.of(SqlFn.MINUS, a, b);
    }

    private static SqlExpr mul(SqlExpr a, SqlExpr b) {
        return SqlExpr.Call.of(SqlFn.TIMES, a, b);
    }

    private static SqlExpr div(SqlExpr a, SqlExpr b) {
        return SqlExpr.Call.of(SqlFn.DIVIDE, a, b);
    }

    private static SqlExpr neg(SqlExpr a) {
        return SqlExpr.Call.of(SqlFn.NEGATE, a);
    }

    private static SqlExpr call(SqlFn fn, SqlExpr... args) {
        return new SqlExpr.Call(fn, List.of(args));
    }
}
