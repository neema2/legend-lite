// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.sql.dialect;

import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.sql.OutputCol;
import com.legend.sql.SqlAgg;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlQuery;
import com.legend.sql.SqlSelect;
import com.legend.sql.SqlSource;
import com.legend.sql.SqlType;
import com.legend.testbackend.TestBackends;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The least and greatest INSTANCE on Postgres 16 (the embedded server), where an instance is held as jsonb: ordered by
 * its fields in their declared order, as DuckDB compares a struct, never by jsonb's own order (an object's keys in
 * their storage order, shorter keys first). The two rows below differ in exactly that: by {@code (name, age)} the least
 * is {@code {a, 2}}; by jsonb's order, which compares {@code age} first, it would be {@code {b, 1}}. This aligns
 * Postgres with DuckDB and decides nothing more: which order an instance has is the user's open question
 * (docs/records/build-postgres-b-2026-12-07/BUILD.md). Its own target ({@code //core:instance_extreme_postgres_test}): it
 * needs the embedded Postgres in its runfiles.
 */
class InstanceExtremePostgresTest {

    private static final SqlType PERSON = new SqlType.Struct(List.of(
            new SqlType.Struct.Field("name", SqlType.Scalar.VARCHAR),
            new SqlType.Struct.Field("age", SqlType.Scalar.INTEGER)));

    /** {@code fn} over two instances and a NULL one, the answer's name and age. */
    private static String extreme(Connection c, SqlAgg.Fn fn) throws Exception {
        OutputCol p = new OutputCol("p", PERSON, true);
        SqlSource rows = new SqlSource.RawSql("SELECT CAST(v AS JSONB) AS \"p\" FROM (VALUES ('{\"name\": \"b\", \"age\": 1}'),"
                + " ('{\"name\": \"a\", \"age\": 2}'), (NULL)) AS t(v)", "r", List.of(p), "Postgres");
        OutputCol out = new OutputCol("m", PERSON, true);
        SqlQuery q = new SqlSelect(List.of(new SqlSelect.Projection(new SqlAgg.Reducer(fn,
                List.of(SqlExpr.Column.of("r", p)), false, List.of()), "m", out)), false, rows, null, List.of(), null,
                null, List.of(), null, null, List.of(out));
        String sql = new Postgres().render(q);
        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT (\"m\" ->> 'name') || '/'"
                + " || (\"m\" ->> 'age') FROM (" + sql + ") AS x")) {
            rs.next();
            return rs.getString(1);
        }
    }

    @Test
    void theLeastAndGreatestInstanceFollowTheDeclaredFields_asDuckDbsStructs() throws Exception {
        try (Connection c = TestBackends.of(DatabaseType.Postgres).openWorkspace()) {
            assertEquals("a/2", extreme(c, SqlAgg.Fn.MIN), "the least by (name, age); jsonb's own order says b/1");
            assertEquals("b/1", extreme(c, SqlAgg.Fn.MAX), "the greatest by (name, age); jsonb's own order says a/2");
        }
    }
}
