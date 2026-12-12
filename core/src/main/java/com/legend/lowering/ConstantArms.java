// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.sql.SqlExpr;
import com.legend.sql.TypeFact;

import java.util.ArrayList;
import java.util.List;

/**
 * A CASE'S ARMS A CONSTANT CONDITION DECIDES, FOLDED (docs/designs/2026-12-12-ts-lean-sql.md, item 3; the folds
 * ruling: a constant the program fixes, never row data). An {@code if} whose condition the compiler folded to a
 * Boolean -- a library's parameter given as a literal: a window's ramp {@code if($w < 2, |2, |$w)} over w = 126, a
 * check {@code if($r < 0, |fail(...), |true)} over r = 3 -- lowers to {@code CASE WHEN FALSE THEN 2 ELSE 126 END}; SQL
 * answers its ELSE, so the CASE is that ELSE: an arm whose condition is FALSE is never taken (nor raises: a CASE
 * branch never taken never raises, measured on every dialect), and an arm whose condition is TRUE is taken, so the
 * arms after it are not. Folded only where the CASE's SQL type is the type of what is left, so no value's type moves,
 * and only where that is safe on every database ({@link #foldable}).
 */
final class ConstantArms {

    private ConstantArms() {
    }

    /** {@code e}, a CASE with an arm a constant condition decides, as the arms left; any other expression as it is. */
    static SqlExpr fold(SqlExpr e) {
        // (an arm an earlier arm covers wherever its divisor is 0 is never taken: NullGuards.covered)
        e = NullGuards.covered(e);
        if (!(e instanceof SqlExpr.Case c)) {
            return e;
        }
        List<SqlExpr.Case.When> kept = new ArrayList<>(c.whens().size());
        SqlExpr otherwise = c.otherwise();
        boolean decided = false;
        for (SqlExpr.Case.When w : c.whens()) {
            if (constant(w.condition()) instanceof SqlExpr.BoolLit b) {
                decided = true;
                if (b.value()) {
                    otherwise = w.then();
                    break;
                }
                continue;
            }
            kept.add(w);
        }
        if (!decided) {
            return e;
        }
        SqlExpr left;
        if (!kept.isEmpty()) {
            left = new SqlExpr.Case(kept, otherwise, c.reason());
        } else if (otherwise != null) {
            left = otherwise;
        } else {
            return e;
        }
        com.legend.sql.SqlType was = sqlType(c.type());
        if (was == null || !was.equals(sqlType(left.type())) || !foldable(was, left)) {
            return e;
        }
        // a number's literal held at the CASE's type: a bare literal takes its other operand's width on DuckDB (a
        // SMALLINT's 32767 + 1 overflows), where the CASE of a BIGINT arm was a BIGINT
        return was == com.legend.sql.SqlType.Scalar.BOOLEAN ? left
                : new SqlExpr.Cast(left, was, SqlExpr.Reason.OPERATOR);
    }

    /**
     * Whether a CASE of SQL type {@code t} may be {@code left}: a check's, a Boolean, whatever is left; a number, only
     * a literal left (a parameter's: a ramp's 126). Never a text's: an enum's value is its name's text, and the
     * equality of an enum's column to a literal reads its other side's shape -- a CASE of names compared as names, a
     * bare name as the store's own code (the relational corpus's testTdsProjectWithEnumVarEquality,
     * {@code let enum = if(5 > 3, |CONTRACT, |FULL_TIME)}). Never a number's column or computation: the CASE's
     * type is the database's widening of its arms, which lite's types may not tell apart from the arm's own; a
     * literal left is cast to the CASE's type (IQ's parity, substring_by_a_smallint: a SMALLINT's 32767 + 1
     * overflows once its CASE is gone). Both found 2026-12-12.
     */
    private static boolean foldable(com.legend.sql.SqlType t, SqlExpr left) {
        if (t == com.legend.sql.SqlType.Scalar.BOOLEAN) {
            return true;
        }
        boolean number = t instanceof com.legend.sql.SqlType.Decimal || t == com.legend.sql.SqlType.Scalar.INTEGER
                || t == com.legend.sql.SqlType.Scalar.BIGINT || t == com.legend.sql.SqlType.Scalar.HUGEINT
                || t == com.legend.sql.SqlType.Scalar.DOUBLE;
        return number && (left instanceof SqlExpr.IntLit || left instanceof SqlExpr.FloatLit
                || left instanceof SqlExpr.DecimalLit);
    }

    /** {@code e} under its parentheses. */
    private static SqlExpr constant(SqlExpr e) {
        SqlExpr inner = e;
        while (inner instanceof SqlExpr.Group g) {
            inner = g.inner();
        }
        return inner;
    }

    /** {@code t}'s SQL type, null where it states none. */
    private static com.legend.sql.@com.legend.base.Nullable SqlType sqlType(TypeFact t) {
        return t instanceof TypeFact.Typed typed ? typed.type() : null;
    }
}
