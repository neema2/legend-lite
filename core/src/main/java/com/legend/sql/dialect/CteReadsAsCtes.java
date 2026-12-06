// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.sql.dialect;

import com.legend.sql.SqlQuery;
import com.legend.sql.SqlRewriter;
import com.legend.sql.SqlSource;
import com.legend.sql.SqlWith;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * A TABLE READ THAT NAMES A CTE OF ITS OWN STATEMENT, read as that CTE (the setup-SQL build, 2026-12-05): the planners
 * that read a CTE by its name as a table ({@code testplan.VerdictSql}, {@code lowering.SideEqualities},
 * {@code SameValuesForm}, {@code lowering.EqOverRows}) write a bare {@link SqlSource.Table}, which a dialect that folds a
 * store's bare names (Snowflake's, D8's shape) would spell as a store's table, while the CTE's head keeps the case it is
 * written in (the user's ruling 3: a CTE name is never folded). Here each such table, bare and plain (no call, no
 * stored types), named by a CTE of the WITH it stands in, becomes a {@link SqlSource.Cte}, which the dialect spells as the
 * head ({@code cteName}): in the WITH's body every CTE's name, in a CTE's own query only the CTEs before it (all of them in
 * a recursive WITH), as SQL scopes them (the confirming audit of the setup-SQL build). A name a nearer WITH declares
 * again is that nearer one's: the walk is post-order, so the inner WITH is rewritten first.
 */
final class CteReadsAsCtes extends SqlRewriter {

    @Override
    protected SqlQuery with(SqlWith w) {
        Set<String> all = new java.util.HashSet<>();
        for (SqlWith.Cte c : w.ctes()) {
            all.add(c.name());
        }
        List<SqlWith.Cte> ctes = new ArrayList<>(w.ctes().size());
        Set<String> before = new java.util.HashSet<>();
        for (SqlWith.Cte c : w.ctes()) {
            Set<String> seen = w.recursive() ? all : new java.util.HashSet<>(before);
            ctes.add(new SqlWith.Cte(c.name(), reads(seen).rewrite(c.query()), c.materialized()));
            before.add(c.name());
        }
        return w.with(ctes, reads(all).rewrite(w.body()));
    }

    /** The rewrite that reads a bare plain table named in {@code names} as that CTE. */
    private static SqlRewriter reads(Set<String> names) {
        return new SqlRewriter() {
            @Override
            protected SqlSource source(SqlSource s) {
                if (s instanceof SqlSource.Table t && names.contains(t.name()) && !t.call() && t.storedTypes().isEmpty()
                        && !t.quoting().table()) {
                    return new SqlSource.Cte(t.name(), t.alias(), t.outputs());
                }
                return s;
            }
        };
    }
}
