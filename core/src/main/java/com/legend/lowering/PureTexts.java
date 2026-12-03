// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedCDate;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;

/**
 * THE TEXTS LEGEND-PURE DEFINES THAT LITE DOES NOT WRITE, AS THE LOWERING WRITES THEM ON EVERY DOOR (L4 of the
 * one-edition program, 2026-12-02, census C08): {@code format}'s {@code %0<w>d} and {@code %r}, a user's
 * {@code toRepresentation} and an instance's {@code toString}. Each is a format the function defines, so the database
 * writes it (the text rule's item 1; the user's rulings of 2026-11-10, "%r and padding at the edge", and of
 * 2026-11-29). Which code may call them is the type-checker's: lite's edition refuses each by name where it is typed
 * ({@code compiler.spec.edition.PureOnlyTexts}; the user's ruling of 2026-12-02, item 22 (7) of the one-edition plan of
 * record, "okay": "lite keeps refusing the legend-pure-only texts, at the type-checker"), legend-pure's and
 * legend-engine's write them. Until then a facet of the plan style, the edge's {@code EdgePureOnlyTexts} answering and
 * the product's style throwing the call's refusal at lowering ({@code TextRefusals}); moved unchanged but for a
 * DateTime's text, which is lite's on every door (census C11), a written DateTime under {@code %r} excepted -- its
 * representation as written, the format the function defines.
 */
final class PureTexts {

    private PureTexts() {
    }

    /** {@code format}'s {@code %0<w>d} as legend-pure writes it ({@code -3} at width 5 is {@code -00003}): the digits
     *  padded, then signed -- printf's width would count the sign. */
    static SqlExpr formatPadded(SqlExpr x, SqlExpr.IntLit width) {
        SqlExpr padded = SqlExpr.Call.of(SqlFn.LPAD,
                new SqlExpr.Cast(SqlExpr.Call.of(SqlFn.ABS, x), com.legend.sql.SqlType.Scalar.VARCHAR,
                        SqlExpr.Reason.PRINT),
                width, new SqlExpr.StringLit("0"));
        return new SqlExpr.Case(java.util.List.of(new SqlExpr.Case.When(
                SqlExpr.Call.of(SqlFn.LESS, x, new SqlExpr.IntLit(0)),
                SqlExpr.Call.of(SqlFn.CONCAT, new SqlExpr.StringLit("-"), padded))),
                padded, SqlExpr.Reason.PRINT);
    }

    /** An instance's {@code toString}: legend-pure's anonymous-instance name, {@code @_} and the instance's identity. */
    static SqlExpr instanceText(SqlExpr id) {
        return SqlExpr.Call.of(SqlFn.CONCAT, new SqlExpr.StringLit("@_"), id);
    }

    /** The TYPE-directed spelling (the {@code toRepresentation} native's rule): strings quote and backslash-escape,
     *  temporals take the {@code %} literal prefix, Decimal the {@code D} suffix; everything else is the toString
     *  spelling. */
    static SqlExpr representationOf(Styled styled, Type t, SqlExpr x) {
        if (t == Type.Primitive.STRING) {
            // CAST first: identity for a real string, and keeps a DEAD size-1 branch (assertEquals' %r fast path over a
            // known-many collection) VALID SQL -- DuckDB type-checks dead branches
            SqlExpr sx = new SqlExpr.Cast(x, com.legend.sql.SqlType.Scalar.VARCHAR, SqlExpr.Reason.PRINT);
            SqlExpr esc = SqlExpr.Call.of(SqlFn.REPLACE, SqlExpr.Call.of(SqlFn.REPLACE, SqlExpr.Call.of(SqlFn.REPLACE,
                    sx, new SqlExpr.StringLit("\\"), new SqlExpr.StringLit("\\\\")), new SqlExpr.StringLit("'"),
                    new SqlExpr.StringLit("\\'")), new SqlExpr.StringLit("\n"), new SqlExpr.StringLit("\\n"));
            return ReprParts.cat(new SqlExpr.StringLit("'"), ReprParts.cat(esc, new SqlExpr.StringLit("'")));
        }
        if (t == Type.Primitive.DATE_TIME && x.type() instanceof com.legend.sql.TypeFact.Typed ty
                && (ty.type() == com.legend.sql.SqlType.Scalar.TIMESTAMP
                        || ty.type() == com.legend.sql.SqlType.Scalar.TIMESTAMPTZ)) {
            // a timestamp as every output of one writes it -- upstream's toRepresentation writes
            // '%2020-01-01T10:00:00+0000' (the engine runner, 2026-11-04, the assert bar); its digits lite's text
            return ReprParts.cat(new SqlExpr.StringLit("%"), SqlExpr.Call.of(SqlFn.DATETIME_TO_TEXT, x));
        }
        if (t == Type.Primitive.DATE || t == Type.Primitive.STRICT_DATE || t == Type.Primitive.DATE_TIME) {
            return ReprParts.cat(new SqlExpr.StringLit("%"), ReprParts.pureToString(styled, t, x));
        }
        if (t == Type.Primitive.DECIMAL || t instanceof Type.PrecisionDecimal) {
            // a declared-precision Decimal IS a Decimal: its representation carries the D too
            return ReprParts.cat(ReprParts.pureToString(styled, Type.Primitive.DECIMAL, x),
                    new SqlExpr.StringLit("D"));
        }
        // a Float (the edition program's step 8, 2026-11-26): the toString spelling, lite's own text of a Float, as
        // every text the program goes on computing with is (tenet 1 as the user amended it on 2026-11-25); numbers,
        // booleans, and the Any carrier: the toString spelling IS the representation
        return ReprParts.pureToString(styled, t, x);
    }

    /** The NODE-directed spelling ({@code format('%r', x)}): a date literal prints its {@code %} form as written; strings
     *  quote with backslash-escapes. */
    static SqlExpr formatR(Styled styled, @com.legend.base.Nullable TypedSpec typed, SqlExpr e) {
        if (typed != null) {
            SqlExpr dp = dateReprOf(typed, e);
            if (dp != null) {
                return ReprParts.cat(new SqlExpr.StringLit("%"), dp);
            }
            if (typed.info().type() instanceof Type.Primitive p && p != Type.Primitive.STRING) {
                // a number, a Boolean, a Decimal: pure's representation by its type
                return representationOf(styled, p, e);
            }
        }
        // CAST first: identity for a real string; keeps a DEAD branch VALID SQL -- DuckDB type-checks dead branches
        SqlExpr se = new SqlExpr.Cast(e, com.legend.sql.SqlType.Scalar.VARCHAR, SqlExpr.Reason.PRINT);
        SqlExpr escaped = SqlExpr.Call.of(SqlFn.REPLACE, SqlExpr.Call.of(SqlFn.REPLACE, se,
                new SqlExpr.StringLit("\\"), new SqlExpr.StringLit("\\\\")), new SqlExpr.StringLit("'"),
                new SqlExpr.StringLit("\\'"));
        return ReprParts.cat(new SqlExpr.StringLit("'"), escaped, new SqlExpr.StringLit("'"));
    }

    /** A date's representation, or null when not a date: a written DateTime's as written with legend-pure's zone, the
     *  format {@code %r} defines (the parser already shifted a zone-carrying literal to GMT); a computed DateTime's lite's
     *  text; any other date literal's as written. */
    private static @com.legend.base.Nullable SqlExpr dateReprOf(TypedSpec typed, SqlExpr e) {
        if (typed.info().type() == Type.Primitive.DATE_TIME) {
            return typed instanceof TypedCDate cd ? new SqlExpr.StringLit(cd.value().canonicalText() + "+0000")
                    : SqlExpr.Call.of(SqlFn.DATETIME_TO_TEXT, e);
        }
        return ReprParts.dateLiteralText(typed);
    }
}
