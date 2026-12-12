// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.sql.SqlExpr;
import com.legend.sql.TypeFact;

import java.util.ArrayList;
import java.util.List;

/**
 * A CASE'S ARMS A CONSTANT CONDITION DECIDES, FOLDED (docs/designs/2026-12-12-ts-lean-sql.md, step 2; the folds
 * ruling: a constant the program fixes, never row data). An {@code if} whose condition the compiler folded to a
 * Boolean -- a library's parameter given as a literal: a window's ramp {@code if($w < 2, |2, |$w)} over w = 126, a
 * check {@code if($r < 0, |fail(...), |true)} over r = 3 -- lowers to {@code CASE WHEN FALSE THEN 2 ELSE 126 END}; SQL
 * answers its ELSE, so the CASE is that ELSE: an arm whose condition is FALSE is never taken (nor raises: a CASE
 * branch never taken never raises, measured on every dialect), and an arm whose condition is TRUE is taken, so the
 * arms after it are not. Folded only where the CASE's SQL type is the type of what is left, so no value's type moves.
 */
final class ConstantArms {

    private ConstantArms() {
    }

    /** {@code e}, a CASE with an arm a constant condition decides, as the arms left; any other expression as it is. */
    static SqlExpr fold(SqlExpr e) {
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
        return was != null && was.equals(sqlType(left.type())) ? left : e;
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
