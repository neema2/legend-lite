// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedCInteger;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import com.legend.sql.SqlType;

import java.util.List;

/**
 * DECIMAL KIND PRESERVATION through scale-carrying natives (X-audit
 * wire-kind drift, extracted from {@link Scalars} at the file guard):
 * the engine's {@code round(Decimal, scale):Decimal} and
 * {@code divide(Decimal, Decimal, scale):Decimal} keep the Decimal
 * kind, but the SQL round returns DOUBLE — a CONSTANT scale restores
 * DECIMAL-at-that-scale; a non-constant scale stays the SQL kind
 * (census-visible, never a guess). {@code toDecimal} keeps the VALUE's
 * own scale — an INTEGER input is a scale-0 Decimal, never the blanket
 * (38,18) fabrication.
 */
final class DecimalKindRules {

    private DecimalKindRules() {
    }

    static SqlExpr round(TypedNativeCall n, List<SqlExpr> args) {
        return rounded(SqlFn.ROUND, n, args);
    }

    /** {@code round} by the database's own ROUND (legend-engine's {@code roundOfTheDatabase}, L4): the product's round in every
     *  other way -- an Integer of one argument, the operand's type at a scale. */
    static SqlExpr roundAsGiven(TypedNativeCall n, List<SqlExpr> args) {
        return rounded(SqlFn.ROUND_RAW, n, args);
    }

    private static SqlExpr rounded(SqlFn rounding, TypedNativeCall n, List<SqlExpr> args) {
        if (args.size() == 1) {
            return new SqlExpr.Cast(new SqlExpr.Call(rounding, args),
                    SqlType.Scalar.BIGINT, SqlExpr.Reason.OPERATOR);
        }
        return decimalScaleCast(n, 1,
                new SqlExpr.Call(rounding, args));
    }

    static SqlExpr divide(TypedNativeCall n, List<SqlExpr> args) {
        // A division by zero RAISES, of every number (Part-1 fix, 2026-08-26, for INTEGER / INTEGER: the interpreted
        // accumulator divides integers through BigDecimal, ArithmeticException; the review of the SQL's guards,
        // 2026-12-12, the user's "yes check add", for a Float's and a Decimal's: legend-pure's compiled divide raises
        // for any zero divisor, CompiledSupport.divide, where a database answers infinity, NULL or a refusal in words
        // of its own). A divisor that can never be 0 needs no check (NullGuards.nonZero: a literal other than 0 -- its
        // spelled token, nothing computed; 2026-10-30, Wilder's (w - 1) / w guarded at each of RSI's 64 terms --,
        // a NULLIF(d, 0), a GREATEST of a literal above 0); nor one a CASE above answers NULL at (NullGuards.lean).
        SqlExpr quotient = args.size() != 3 ? new SqlExpr.Call(SqlFn.DIVIDE, args)
                : decimalScaleCast(n, 2, new SqlExpr.Call(SqlFn.ROUND_HALF_UP, List.of(
                        SqlExpr.Call.of(SqlFn.DIVIDE, args.get(0), args.get(1)), args.get(2))));
        if (NullGuards.nonZero(args.get(1))) {
            return quotient;
        }
        return Scalars.guarded(n,
                SqlExpr.Call.of(SqlFn.EQUAL, args.get(1),
                        new SqlExpr.IntLit(0)),
                // DIVIDE_BY_ZERO, no operand (the interpreter's 'Division by zero', the edge's: D1.1)
                new SqlExpr.RaiseText(com.legend.sql.RaiseKind.DIVIDE_BY_ZERO, List.of()),
                quotient);
    }

    static SqlExpr divideRound(TypedNativeCall n, List<SqlExpr> args) {
        return decimalScaleCast(n, 2,
                new SqlExpr.Call(SqlFn.ROUND, List.of(
                        SqlExpr.Call.of(SqlFn.DIVIDE, args.get(0),
                                args.get(1)), args.get(2))));
    }

    static SqlExpr toDecimal(TypedNativeCall n, List<SqlExpr> args) {
        return switch (args.get(0)) {
            // a bare integral literal types INTEGER — cast keeps it a
            // scale-0 DECIMAL (8D)
            case SqlExpr.IntLit i ->
                    new SqlExpr.Cast(i, new SqlType.Decimal(38, 0), SqlExpr.Reason.OPERATOR);
            case SqlExpr.DecimalLit d -> d;
            case SqlExpr.FloatLit fl -> new SqlExpr.DecimalLit(
                    java.math.BigDecimal.valueOf(fl.value()));
            default -> new SqlExpr.Cast(args.get(0),
                    n.args().get(0).info().type() == Type.Primitive.INTEGER
                            ? new SqlType.Decimal(38, 0)
                            : new SqlType.Decimal(38, 18), SqlExpr.Reason.OPERATOR);
        };
    }

    private static SqlExpr decimalScaleCast(TypedNativeCall n,
            int scaleArgIndex, SqlExpr computed) {
        if (isDecimalStamp(n.info().type())
                && n.args().get(scaleArgIndex) instanceof TypedCInteger k) {
            return new SqlExpr.Cast(computed,
                    new SqlType.Decimal(38, k.value().intValue()), SqlExpr.Reason.OPERATOR);
        }
        return computed;
    }

    static boolean isDecimalStamp(Type t) {
        return t == Type.Primitive.DECIMAL
                || t instanceof Type.PrecisionDecimal;
    }
}
