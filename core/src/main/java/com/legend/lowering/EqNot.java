// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import java.util.List;

/**
 * ONE EQUALITY, NOT EQUAL (the one-equality plan's phase 3, 2026-11-29): {@code !=} and {@code not(==)} are the
 * negation of the comparison the rule wrote -- its null arms, an enumeration's expanded arms, a comparison a store
 * wrote taken as written, and the flip of a null-safe comparison. Moved here whole from the null rules' file
 * ({@link NullSemantics}), where it was a comparison of the user's values written outside the equality classes (the
 * census of 2026-11-29; {@code OneEqualityGuardTest}).
 */
final class EqNot {
    private EqNot() {
    }

    /** Engine processNotEqual (dbExtension.pure:970-976): two LITERAL
     * operands stay a bare {@code <>}; every other {@code not(equal)}
     * redirects to the SEMANTIC {@code nullSafeNotEqual} node, which the
     * DIALECT spells ({@code is distinct from} on H2/DuckDB, the
     * OR-expansion on defaults-derived dialects). */
    static SqlExpr notEqualNullArms(java.util.List<SqlExpr> ops) {
        SqlExpr left = ops.get(0);
        SqlExpr right = ops.get(1);
        // a NULL-literal operand (sqlNull()/TDSNull — the null-cell value):
        // pure {@code x != TDSNull} IS the presence test — the generic
        // arms would emit {@code x <> NULL OR x IS NULL}, which keeps
        // ONLY nulls (inverted; tds.pure firstNotNull golden)
        if (left instanceof SqlExpr.NullLit || right instanceof SqlExpr.NullLit) {
            SqlExpr other = left instanceof SqlExpr.NullLit ? right : left;
            return other instanceof SqlExpr.NullLit
                    ? new SqlExpr.BoolLit(false)
                    : SqlExpr.Call.of(SqlFn.IS_NOT_NULL, other);
        }
        if (isSqlLiteral(left) && isSqlLiteral(right)) {
            return new SqlExpr.Call(SqlFn.NOT_EQUAL, ops);
        }
        return new SqlExpr.Call(SqlFn.NULL_SAFE_NOT_EQUAL, ops);
    }

    /** The VERBATIM-EQUALITY rewrite (Phase 2a, batch 136): a resolver-
     * synthesized join condition or a CORRELATION-stamped filter is the
     * MAPPING's own definition and lowers plain '=' — the null-safe grant
     * is for USER pure equality only (TypedJoin.userCondition;
     * slotDemandJoins' golden pins the distinction). The mode is the
     * Lowerer's own state, applied to what the equality rule emitted;
     * until batch 136 it was a thread-local the rule read. */
    static SqlExpr verbatim(boolean verbatim, SqlExpr e) {
        return verbatim && e instanceof SqlExpr.Call c && c.fn() == SqlFn.NULL_SAFE_EQUAL
                ? new SqlExpr.Call(SqlFn.EQUAL, c.args())
                : e;
    }

    /** Engine pureToSQLQuery: an enum-referencing comparison routes the
     *  ENUM machinery (processEqualsForEnum / equalEnumOpSelector) and
     *  NEVER becomes nullSafeEqual — the hasReferenceToEnum branch runs
     *  BEFORE nullSafeEqualsOperation. */
    static boolean enumInvolved(
            com.legend.compiler.spec.typed.TypedSpec inner) {
        if (inner instanceof com.legend.compiler.spec.typed.TypedNativeCall c) {
            for (var a : c.args()) {
                if (a.info().type()
                        instanceof com.legend.compiler.element.type.Type.EnumType) {
                    return true;
                }
            }
        }
        return false;
    }

    /** The PRE-node OR-expansion, kept ONLY for enum-referencing
     *  comparisons: the engine's enum machinery
     *  (equalEnumOperationSelector) recognizes exactly this shape —
     *  {@code <>} plus explicit null arms — and the plan-text templates
     *  fold it; a semantic null-safe node would break the selector. */
    static SqlExpr notEqualExpandedArms(java.util.List<SqlExpr> ops) {
        SqlExpr left = ops.get(0);
        SqlExpr right = ops.get(1);
        SqlExpr ne = new SqlExpr.Call(SqlFn.NOT_EQUAL, ops);
        boolean litL = isSqlLiteral(left);
        boolean litR = isSqlLiteral(right);
        if (litL && litR) {
            return ne;
        }
        if (litL != litR) {
            SqlExpr col = litL ? right : left;
            return new SqlExpr.Call(SqlFn.OR, List.of(ne,
                    SqlExpr.Call.of(SqlFn.IS_NULL, col)));
        }
        return new SqlExpr.Call(SqlFn.OR, List.of(ne,
                new SqlExpr.Call(SqlFn.AND, List.of(
                        SqlExpr.Call.of(SqlFn.IS_NULL, left),
                        SqlExpr.Call.of(SqlFn.IS_NOT_NULL, right))),
                new SqlExpr.Call(SqlFn.AND, List.of(
                        SqlExpr.Call.of(SqlFn.IS_NOT_NULL, left),
                        SqlExpr.Call.of(SqlFn.IS_NULL, right)))));
    }

    /** Engine processNot's SPECIAL arms — {@code not(equal)} redirects
     *  through {@link #notEqualNullArms}, {@code not(nullSafeEqual)}
     *  flips to {@code nullSafeNotEqual} (and back), and
     *  {@code not(in)} gains the unconditional {@code OR L IS NULL}
     *  (dbExtension.pure processNotIn); null = no special arm, the
     *  caller emits the BARE not. */
    static @com.legend.base.Nullable SqlExpr negate(SqlExpr inner,
            boolean enumInvolved) {
        if (!(inner instanceof SqlExpr.Call c)) {
            return null;
        }
        // an equality answered false for its empty side (Equalities.emptySidesAsPure): negated, the null-safe
        // not-equal of its two sides, as the unguarded equality's negation is
        List<SqlExpr> guarded = Equalities.guardedSides(inner);
        if (guarded != null) {
            return enumInvolved ? notEqualExpandedArms(guarded) : notEqualNullArms(guarded);
        }
        return switch (c.fn()) {
            case EQUAL -> enumInvolved
                    ? notEqualExpandedArms(c.args())
                    : notEqualNullArms(c.args());
            // two side values alone (Equalities.asSameValues with no rows): negated as the plain equality it stands
            // for was, the null-safe not-equal of the two values; with its rows it is two-valued, and NOT suffices
            case SAME_IN_ORDER -> c.args().size() == 2 ? notEqualNullArms(c.args()) : null;
            case NULL_SAFE_EQUAL ->
                    new SqlExpr.Call(SqlFn.NULL_SAFE_NOT_EQUAL, c.args());
            case NULL_SAFE_NOT_EQUAL ->
                    new SqlExpr.Call(SqlFn.NULL_SAFE_EQUAL, c.args());
            case IN -> new SqlExpr.Call(SqlFn.OR, List.of(
                    new SqlExpr.Call(SqlFn.NOT, List.of(inner)),
                    SqlExpr.Call.of(SqlFn.IS_NULL, c.args().get(0))));
            default -> null;
        };
    }

    static boolean isSqlLiteral(SqlExpr e) {
        return e instanceof SqlExpr.StringLit || e instanceof SqlExpr.IntLit
                || e instanceof SqlExpr.FloatLit || e instanceof SqlExpr.DecimalLit
                || e instanceof SqlExpr.BoolLit || e instanceof SqlExpr.DateLit
                || e instanceof SqlExpr.TimestampLit || e instanceof SqlExpr.TimeLit
                || e instanceof SqlExpr.NullLit;
    }
}
