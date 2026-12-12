// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import com.legend.sql.SqlQuery;
import com.legend.sql.SqlSelect;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

/**
 * A NOT-NULL TEST A CONDITION'S COMPARISON ALREADY MAKES, NOT WRITTEN (docs/designs/2026-12-12-ts-lean-sql.md, what
 * comes next, item 3: the documents' pairs trade). A program that keeps an optional value's emptiness in Pure tests it
 * before it compares it -- {@code if($z->isNotEmpty() && $z->toOne() > 2, ...)} -- which lowers to
 * {@code CASE WHEN z IS NOT NULL AND z > 2 THEN ...}. Where the AND is a condition -- a CASE's WHEN, a WHERE, a HAVING,
 * a QUALIFY -- NULL is not taken, as FALSE is not, and {@code z > 2} is NULL where z is: the test answers nothing the
 * comparison does not, and only reads z a second time (on Snowflake, which writes a column read out in full through
 * every level below, that read doubles what z compiles to).
 *
 * <p>A conjunct {@code x IS NOT NULL} (or {@code NOT x IS NULL}) is left out of an AND in a condition where another
 * conjunct is an order comparison ({@link #COMPARES}) one side of which is NULL wherever x is (x itself, or SQL's
 * NULL-strict operators and casts over it that raise nothing: NullGuards' {@code strictIn}) and whose other side raises
 * nothing; where every other conjunct raises nothing; and where x itself raises nothing. Where x is NULL, that
 * comparison is NULL, so the AND is not taken either way; where it is not, the test was TRUE. Never in a value (a
 * SELECT's column, a THEN): there the AND's FALSE and NULL differ.
 *
 * <p>Why every other conjunct must raise nothing (the audit of #260, 2026-12-12): Pure's {@code &&} stops at its first
 * false operand, and a database that evaluates an AND left to right stops at FALSE but not at NULL. With the test
 * written, a row where x is NULL stops at it; without it, the comparison is NULL and the database goes on to the
 * conjuncts after it -- on H2 {@code age > 2 AND 100 / (ID - 4) > 1} raised the division's error for the row with no
 * age, where Pure answers. The test is kept where a later (or earlier) conjunct may raise. And why x itself must raise
 * nothing (the audit's second and third rounds): the test evaluates x on the rows that reach it; left out, x is
 * evaluated only where the comparison is, and SQL promises no order (SqlFn.MAY_SKIP_AN_ARGUMENT): DuckDB skipped it for
 * a row a conjunct between them made FALSE ({@code CASE WHEN ID = 4 AND <x> > 2} answered 0 where Pure raises the
 * parse of 'Lee'), and H2 skips a comparison's right side where its left is NULL and reorders an AND's conjuncts by
 * cost ({@code age < <x>} answered 0 for the row with no age, where Pure raises). With every conjunct raising nothing,
 * no order can lose a raise. The Pure keeps its test; only its SQL is left out.
 */
final class Conditions {

    /** SQL's order comparisons: NULL for a NULL operand on every database. (An equality is the equality classes'
     *  alone -- OneEqualityGuardTest -- so this rule names none, and an {@code x = y}'s test stays written.) */
    private static final Set<SqlFn> COMPARES = java.util.Collections.unmodifiableSet(EnumSet.of(SqlFn.LESS,
            SqlFn.LESS_EQUAL, SqlFn.GREATER, SqlFn.GREATER_EQUAL));

    private Conditions() {
    }

    /** {@code q} with each condition's redundant not-null tests left out, at every depth. */
    static SqlQuery lean(SqlQuery q) {
        return new com.legend.sql.SqlRewriter() {
            @Override
            protected SqlQuery select(SqlSelect s) {
                SqlSelect out = s;
                if (s.where() != null) {
                    SqlExpr w = condition(s.where());
                    if (w != s.where()) {
                        out = out.withWhere(w);
                    }
                }
                if (s.having() != null || s.qualify() != null) {
                    SqlExpr h = s.having() == null ? null : condition(s.having());
                    SqlExpr ql = s.qualify() == null ? null : condition(s.qualify());
                    if (h != s.having() || ql != s.qualify()) {
                        out = new SqlSelect(out.projections(), out.distinct(), out.from(), out.where(), out.groupBy(),
                                h, ql, out.orderBy(), out.limit(), out.offset(), out.outputs());
                    }
                }
                return out;
            }

            @Override
            protected SqlExpr expr(SqlExpr e) {
                if (!(e instanceof SqlExpr.Case c)) {
                    return e;
                }
                List<SqlExpr.Case.When> whens = new ArrayList<>(c.whens().size());
                boolean changed = false;
                for (SqlExpr.Case.When w : c.whens()) {
                    SqlExpr cond = condition(w.condition());
                    changed |= cond != w.condition();
                    whens.add(cond == w.condition() ? w : new SqlExpr.Case.When(cond, w.then()));
                }
                return changed ? new SqlExpr.Case(whens, c.otherwise(), c.reason()) : e;
            }
        }.rewrite(q);
    }

    /** {@code cond}, a condition, its redundant not-null conjuncts left out; {@code cond} itself where none is. */
    static SqlExpr condition(SqlExpr cond) {
        if (!(cond instanceof SqlExpr.Call and) || and.fn() != SqlFn.AND) {
            return cond;
        }
        List<SqlExpr> conjuncts = new ArrayList<>();
        flatten(cond, conjuncts);
        List<SqlExpr> kept = new ArrayList<>(conjuncts.size());
        for (int i = 0; i < conjuncts.size(); i++) {
            SqlExpr tested = tested(conjuncts.get(i));
            boolean redundant = false;
            if (tested != null) {
                for (int j = 0; j < conjuncts.size() && !redundant; j++) {
                    redundant = j != i && SqlExpr.raisesNothing(tested) && rejects(conjuncts.get(j), tested)
                            && othersQuiet(conjuncts, i, j);
                }
            }
            if (!redundant) {
                kept.add(conjuncts.get(i));
            }
        }
        if (kept.size() == conjuncts.size()) {
            return cond;
        }
        SqlExpr out = kept.get(0);
        for (int i = 1; i < kept.size(); i++) {
            out = SqlExpr.Call.of(SqlFn.AND, out, kept.get(i));
        }
        return out;
    }

    /** Whether every conjunct but the test {@code i} and the comparison {@code j} raises nothing: a row the test stopped
     *  at would reach them once it is gone. */
    private static boolean othersQuiet(List<SqlExpr> conjuncts, int i, int j) {
        for (int k = 0; k < conjuncts.size(); k++) {
            if (k != i && k != j && !SqlExpr.raisesNothing(conjuncts.get(k))) {
                return false;
            }
        }
        return true;
    }

    /** {@code e}'s conjuncts, through its nested ANDs and parentheses. */
    private static void flatten(SqlExpr e, List<SqlExpr> out) {
        if (e instanceof SqlExpr.Call c && c.fn() == SqlFn.AND) {
            c.args().forEach(a -> flatten(a, out));
        } else if (e instanceof SqlExpr.Group g && g.inner() instanceof SqlExpr.Call c && c.fn() == SqlFn.AND) {
            flatten(c, out);
        } else {
            out.add(e);
        }
    }

    /** The x of {@code x IS NOT NULL} or {@code NOT x IS NULL}; null for any other conjunct. */
    private static @com.legend.base.Nullable SqlExpr tested(SqlExpr e) {
        if (e instanceof SqlExpr.Call c && c.fn() == SqlFn.IS_NOT_NULL && c.args().size() == 1) {
            return c.args().get(0);
        }
        if (e instanceof SqlExpr.Call not && not.fn() == SqlFn.NOT && not.args().size() == 1
                && not.args().get(0) instanceof SqlExpr.Call isNull && isNull.fn() == SqlFn.IS_NULL
                && isNull.args().size() == 1) {
            return isNull.args().get(0);
        }
        return null;
    }

    /** Whether {@code e} is a comparison NULL wherever {@code x} is: one side x itself, or a strict expression over it
     *  that raises nothing; the other side raising nothing. (The caller leaves a test out only where x raises nothing
     *  too: {@link #condition}.) */
    private static boolean rejects(SqlExpr e, SqlExpr x) {
        SqlExpr bare = e instanceof SqlExpr.Group g ? g.inner() : e;
        if (!(bare instanceof SqlExpr.Call c) || !COMPARES.contains(c.fn()) || c.args().size() != 2) {
            return false;
        }
        SqlExpr a = c.args().get(0);
        SqlExpr b = c.args().get(1);
        return over(a, x) && SqlExpr.raisesNothing(b) || over(b, x) && SqlExpr.raisesNothing(a);
    }

    /** Whether {@code side} is x, or NULL wherever x is and raising nothing. */
    private static boolean over(SqlExpr side, SqlExpr x) {
        SqlExpr bare = side instanceof SqlExpr.Group g ? g.inner() : side;
        return bare.equals(x) || NullGuards.strictIn(side, x) && SqlExpr.raisesNothing(side);
    }
}
