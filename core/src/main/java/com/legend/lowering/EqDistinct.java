// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.compiler.spec.typed.TypedLambda;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import java.util.List;

/**
 * ONE EQUALITY, WHICH VALUES OF A LIST ARE THE SAME ONE (the one-equality plan's phase 3, 2026-11-29): {@code mode},
 * {@code removeDuplicatesBy} and {@code isDistinct} over a list of the user's values. Moved here from the native
 * rules' table ({@link Scalars}), where each was a comparison of the user's values written outside the equality
 * classes (the census of 2026-11-29; {@code OneEqualityGuardTest}).
 */
final class EqDistinct {
    private EqDistinct() {
    }

    /** {@code mode}: the value a list holds most often -- the last-met of the equal ones (mode.pure sorts, then
     *  folds runs). */
    static SqlExpr mode(com.legend.compiler.spec.typed.TypedNativeCall n, List<SqlExpr> args) {
        MixedEncoding.MixedElems mx = MixedEncoding.mixedElems(n.args().get(0), args.get(0));
        if (mx != null) {
            // real mode.pure SORTS then folds runs: the representative
            // is the LAST-ENCOUNTERED equal element (stable sort keeps
            // encounter order) — the winner's last position in vals
            SqlExpr winner = SqlExpr.Call.of(SqlFn.LIST_MODE, mx.valList());
            SqlExpr lastPos = SqlExpr.Call.of(SqlFn.MINUS,
                    SqlExpr.Call.of(SqlFn.PLUS,
                            SqlExpr.Call.of(SqlFn.LIST_LENGTH, mx.valList()),
                            new SqlExpr.IntLit(1)),
                    SqlExpr.Call.of(SqlFn.LIST_POSITION,
                            SqlExpr.Call.of(SqlFn.LIST_REVERSE, mx.valList()),
                            winner));
            return mx.taggedAt(lastPos, winner);
        }
        return Scalars.isToOne(n.args().get(0))
                ? args.get(0)
                : new SqlExpr.Call(SqlFn.LIST_MODE, args);
    }

    /** {@code removeDuplicatesBy(values, key)}: each key's FIRST element is kept -- an element stays where the first
     *  position of its key is its own. */
    static SqlExpr removeDuplicatesBy(com.legend.compiler.spec.typed.TypedNativeCall n, List<SqlExpr> args) {
        if (!(args.get(1) instanceof SqlExpr.Lambda key && key.params().size() == 1)) {
            throw new IllegalStateException(
                    "removeDuplicatesBy expects (values, key-function)");
        }
        if (n.args().get(1) instanceof com.legend.compiler.spec.typed.TypedLambda k && !k.body().isEmpty()) {
            // Variant keys compared by equality: only identity decides (register S401), refused by name
            com.legend.compiler.spec.typed.VariantEquality.refuseAmong(k.body().get(k.body().size() - 1));
        }
        if (key.body() instanceof SqlExpr.Column itself && itself.table() == null
                && itself.name().equals(key.params().get(0))) {
            // by the element itself it is removeDuplicates (legend-pure compares the keys by equal): ONE rule
            return Scalars.removeDuplicatesRule(KindFamilies.EXACT_TOGETHER).apply(n, List.of(args.get(0)));
        }
        SqlExpr.TaggedList mixed = Scalars.asTaggedList(n.args().get(0), args.get(0));
        if (mixed != null) {
            return TaggedLists.dedupBy(mixed, key);   // track L: the key over the element at each position
        }
        String x = key.params().get(0);
        SqlExpr keys = SqlExpr.Call.of(SqlFn.LIST_TRANSFORM,
                args.get(0), SqlExpr.Lambda.bind(key, args.get(0)));
        return SqlExpr.Call.of(SqlFn.LIST_FILTER, args.get(0),
                new SqlExpr.Lambda(List.of(x, "_rd_i"),
                        SqlExpr.Call.of(SqlFn.EQUAL,
                                SqlExpr.Call.of(SqlFn.LIST_POSITION, keys, key.body()),
                                SqlExpr.Column.derived(null, "_rd_i"))));
    }

    /** {@code isDistinct}: no two of a list's values are the same one. */
    static SqlExpr isDistinct(com.legend.compiler.spec.typed.TypedNativeCall n, List<SqlExpr> args) {
        if (Scalars.isToOne(n.args().get(0))) {
            return new SqlExpr.BoolLit(true);
        }
        // Variants compared by equality: only identity decides (register S401), refused by name
        com.legend.compiler.spec.typed.VariantEquality.refuseAmong(n.args().get(0));
        SqlExpr.TaggedList mixed = Scalars.asTaggedList(n.args().get(0), args.get(0));
        if (mixed != null) {
            return EqTagged.isDistinct(mixed, Dedup.countDedups(n.args().get(0)));
        }
        SqlExpr dates = EqForm.formsOfDates(n.args().get(0), args.get(0));
        if (dates != null) {
            return SqlExpr.Call.of(SqlFn.ALL_DISTINCT, dates);
        }
        return SqlExpr.Call.of(SqlFn.ALL_DISTINCT, PureSql.asList(args.get(0),
                !CollectionLanes.c1Literal(n.args().get(0))));
    }

    /** {@code uniqueValueOnly} over a VALUE collection: the single
     * distinct element, else the default/empty (engine
     * collectionExtension.pure semantics; parked here beside the other
     * composed-CASE emissions — Scalars sits at its size guardrail). */
    static SqlExpr uniqueValueOnly(List<SqlExpr> args) {
        return new SqlExpr.Case(
                List.of(new SqlExpr.Case.When(
                        SqlExpr.Call.of(SqlFn.EQUAL,
                                SqlExpr.Call.of(SqlFn.LIST_LENGTH,
                                        SqlExpr.Call.of(SqlFn.LIST_DISTINCT,
                                                args.get(0))),
                                new SqlExpr.IntLit(1)),
                        SqlExpr.Call.of(SqlFn.LIST_GET, args.get(0),
                                new SqlExpr.IntLit(1)))),
                args.size() == 2 ? args.get(1) : new SqlExpr.NullLit(), SqlExpr.Reason.OPERATOR);
    }
}
