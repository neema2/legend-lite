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

    /**
     * {@code q} with each square root's check left out where its operand is a column read whose definition below --
     * the subselect's or the common table expression's projection of that name, followed through the columns passed
     * on by name and through stars -- is non-negative by construction ({@link #of}): a volatility's periods a year,
     * a CASE of positive literals one level down, read by name (the review of the SQL's guards, 2026-12-12, the user's
     * "do B and C": 20 of the gallery's 26 root checks read such a column). The check is the lowering's own
     * ({@code Scalars}: {@code CASE WHEN CAST(x AS DOUBLE) < 0 THEN <SQRT_OF_NEGATIVE> ELSE sqrt(x) END}); its ELSE is
     * kept. Aliases are unique in a lowered statement; a name read under two sources is left alone.
     */
    static com.legend.sql.SqlQuery uncheckedRoots(com.legend.sql.SqlQuery q) {
        java.util.Map<String, com.legend.sql.SqlSource> sources = new java.util.HashMap<>();
        java.util.Set<String> twice = new java.util.HashSet<>();
        java.util.Map<String, com.legend.sql.SqlQuery> ctes = new java.util.HashMap<>();
        new com.legend.sql.SqlRewriter() {
            @Override
            protected com.legend.sql.SqlSource source(com.legend.sql.SqlSource s) {
                if (!(s instanceof com.legend.sql.SqlSource.Join) && !(s instanceof com.legend.sql.SqlSource.Dual)
                        && sources.put(s.alias(), s) != null) {
                    twice.add(s.alias());
                }
                return s;
            }

            @Override
            protected com.legend.sql.SqlQuery with(com.legend.sql.SqlWith w) {
                w.ctes().forEach(c -> {
                    if (ctes.put(c.name(), c.query()) != null) {
                        twice.add("cte " + c.name());
                    }
                });
                return w;
            }
        }.rewrite(q);
        if (sources.isEmpty()) {
            return q;
        }
        return new com.legend.sql.SqlRewriter() {
            @Override
            protected SqlExpr expr(SqlExpr e) {
                SqlExpr x = rootChecked(e);
                if (x instanceof SqlExpr.Column col && col.table() != null && !twice.contains(col.table())) {
                    SqlExpr def = definition(sources.get(col.table()), col.name(), sources, ctes, twice, 0);
                    if (def != null && of(def)) {
                        return java.util.Objects.requireNonNull(((SqlExpr.Case) e).otherwise());
                    }
                }
                return e;
            }
        }.rewrite(q);
    }

    /** The x of the lowering's square-root check {@code CASE WHEN CAST(x AS DOUBLE) < 0 THEN <SQRT_OF_NEGATIVE x>
     *  ELSE sqrt(x) END}, or null for any other expression. */
    private static @com.legend.base.Nullable SqlExpr rootChecked(SqlExpr e) {
        if (!(e instanceof SqlExpr.Case c) || c.whens().size() != 1 || c.otherwise() == null
                || !(c.otherwise() instanceof SqlExpr.Call root) || root.fn() != SqlFn.SQRT || root.args().size() != 1) {
            return null;
        }
        SqlExpr.Case.When w = c.whens().get(0);
        SqlExpr x = root.args().get(0);
        boolean raisesItsRoot = w.then() instanceof SqlExpr.Call raise && raise.args().size() == 1
                && raise.args().get(0) instanceof SqlExpr.RaiseText text
                && text.kind() == com.legend.sql.RaiseKind.SQRT_OF_NEGATIVE;
        boolean testsIt = w.condition() instanceof SqlExpr.Call less && less.fn() == SqlFn.LESS
                && less.args().size() == 2 && zero(less.args().get(1))
                && (less.args().get(0).equals(x)
                        || less.args().get(0) instanceof SqlExpr.Cast cast && cast.value().equals(x));
        return raisesItsRoot && testsIt ? x : null;
    }

    /** The expression {@code src} defines its column {@code name} by, followed through columns passed on by name and
     *  stars; null where it is not a subselect's or a CTE's own select, or is not found. */
    private static @com.legend.base.Nullable SqlExpr definition(com.legend.sql.@com.legend.base.Nullable SqlSource src,
            String name, java.util.Map<String, com.legend.sql.SqlSource> sources,
            java.util.Map<String, com.legend.sql.SqlQuery> ctes, java.util.Set<String> twice, int depth) {
        com.legend.sql.SqlQuery inner = switch (src) {
            case null -> null;
            case com.legend.sql.SqlSource.Subselect s -> s.inner();
            case com.legend.sql.SqlSource.Cte c -> twice.contains("cte " + c.name()) ? null : ctes.get(c.name());
            default -> null;
        };
        if (depth > 32 || !(inner instanceof com.legend.sql.SqlSelect sel)) {
            return null;
        }
        if (sel.projections().isEmpty()) {
            return sel.from() instanceof com.legend.sql.SqlSource.Join || sel.from() instanceof com.legend.sql.SqlSource.Dual
                    ? null : definition(sel.from(), name, sources, ctes, twice, depth + 1);
        }
        for (com.legend.sql.SqlSelect.Projection p : sel.projections()) {
            String out = p.alias() != null ? p.alias() : p.expr() instanceof SqlExpr.Column c ? c.name() : null;
            if (name.equals(out)) {
                if (p.expr() instanceof SqlExpr.Column c && c.table() != null && !twice.contains(c.table())) {
                    SqlExpr below = definition(sources.get(c.table()), c.name(), sources, ctes, twice, depth + 1);
                    return below != null ? below : p.expr();
                }
                return p.expr();
            }
        }
        return null;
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
