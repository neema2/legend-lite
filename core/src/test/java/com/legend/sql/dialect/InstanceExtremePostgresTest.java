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
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The least and greatest INSTANCE on Postgres 16 (the embedded server), where an instance is held as jsonb: ordered by
 * its fields in their declared order, as DuckDB compares a struct, never by jsonb's own order (an object's keys in
 * their storage order, shorter keys first). The first two rows below differ in exactly that: by {@code (name, age)} the
 * least is {@code {a, 2}}; by jsonb's order, which compares {@code age} first, it would be {@code {b, 1}}. Each answer is
 * also asked of DuckDB itself over the same rows as structs, so the test fails where the two databases differ. This
 * aligns Postgres with DuckDB and decides nothing more: which order an instance has is the user's open question
 * (docs/records/build-postgres-b-2026-12-07/BUILD.md). Its own target ({@code //core:instance_extreme_postgres_test}): it
 * needs the embedded Postgres in its runfiles.
 */
class InstanceExtremePostgresTest {

    private static final SqlType PERSON = new SqlType.Struct(List.of(
            new SqlType.Struct.Field("name", SqlType.Scalar.VARCHAR),
            new SqlType.Struct.Field("age", SqlType.Scalar.INTEGER)));

    /** A row: an instance's name and age (each null for a NULL field), or null for a NULL instance. */
    private record Row(String name, Integer age) {
    }

    /** {@code fn} over {@code rows} on Postgres, as lite writes it: the answer's {@code name/age}, "null" for a NULL
     *  field, or null for no instance. */
    private static String onPostgres(Connection c, SqlAgg.Fn fn, List<Row> rows) throws Exception {
        OutputCol p = new OutputCol("p", PERSON, true);
        // the rows as the MIR's own literal rows, each instance its JSON text cast to the jsonb Postgres holds it as
        // (never authored SQL as a source, RawSqlLedgerTest; never a JDBC write of the test's own, the census)
        List<List<SqlExpr>> literal = rows.stream().map(r -> List.<SqlExpr>of(new SqlExpr.Cast(r == null
                ? new SqlExpr.NullLit() : new SqlExpr.StringLit("{\"name\": " + (r.name() == null ? "null"
                : "\"" + r.name() + "\"") + ", \"age\": " + r.age() + "}"), SqlType.Scalar.JSON,
                SqlExpr.Reason.CARRIER))).collect(Collectors.toList());
        SqlSource source = new SqlSource.Values(literal, List.of("p"), "r", List.of(p));
        OutputCol out = new OutputCol("m", PERSON, true);
        SqlQuery q = new SqlSelect(List.of(new SqlSelect.Projection(new SqlAgg.Reducer(fn,
                List.of(SqlExpr.Column.of("r", p)), false, List.of()), "m", out)), false, source, null, List.of(), null,
                null, List.of(), null, null, List.of(out));
        String sql = new Postgres().render(q);
        return first(c, "SELECT CASE WHEN \"m\" IS NULL THEN NULL ELSE coalesce(\"m\" ->> 'name', 'null') || '/'"
                + " || coalesce(\"m\" ->> 'age', 'null') END FROM (" + sql + ") AS x");
    }

    /** {@code fn} over the same rows as DuckDB structs, compared by DuckDB itself. */
    private static String onDuckDb(Connection c, SqlAgg.Fn fn, List<Row> rows) throws Exception {
        String values = rows.stream().map(r -> r == null ? "(CAST(NULL AS STRUCT(name VARCHAR, age INTEGER)))"
                : "({'name': " + (r.name() == null ? "CAST(NULL AS VARCHAR)" : "'" + r.name() + "'") + ", 'age': "
                + (r.age() == null ? "CAST(NULL AS INTEGER)" : r.age()) + "})").collect(Collectors.joining(", "));
        return first(c, "SELECT CASE WHEN m IS NULL THEN NULL ELSE coalesce(m.name, 'null') || '/'"
                + " || coalesce(CAST(m.age AS VARCHAR), 'null') END FROM (SELECT " + fn.name() + "(s) AS m FROM (VALUES "
                + values + ") AS t(s)) AS x");
    }

    private static String first(Connection c, String sql) throws Exception {
        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getString(1);
        }
    }

    /** {@code fn} over {@code rows} on both databases: Postgres's answer, asserted equal to DuckDB's. */
    private static String agreed(Connection pg, Connection duck, SqlAgg.Fn fn, List<Row> rows) throws Exception {
        String postgres = onPostgres(pg, fn, rows);
        assertEquals(onDuckDb(duck, fn, rows), postgres, fn + " over " + rows + ": Postgres against DuckDB");
        return postgres;
    }

    @Test
    void theLeastAndGreatestInstanceFollowTheDeclaredFields_asDuckDbsStructs() throws Exception {
        try (Connection pg = TestBackends.of(DatabaseType.Postgres).openWorkspace();
                Connection duck = TestBackends.of(DatabaseType.DuckDB).openWorkspace()) {
            List<Row> rows = java.util.Arrays.asList(new Row("b", 1), new Row("a", 2), null);
            assertEquals("a/2", agreed(pg, duck, SqlAgg.Fn.MIN, rows), "the least by (name, age); jsonb's order says b/1");
            assertEquals("b/1", agreed(pg, duck, SqlAgg.Fn.MAX, rows), "the greatest by (name, age); jsonb's says a/2");
        }
    }

    @Test
    void aNullFieldInsideAnInstanceComparesAsDuckDbsDoes() throws Exception {
        try (Connection pg = TestBackends.of(DatabaseType.Postgres).openWorkspace();
                Connection duck = TestBackends.of(DatabaseType.DuckDB).openWorkspace()) {
            List<Row> rows = List.of(new Row(null, 1), new Row("a", 2));
            assertEquals("a/2", agreed(pg, duck, SqlAgg.Fn.MIN, rows), "a NULL field is greater than any name");
            assertEquals("null/1", agreed(pg, duck, SqlAgg.Fn.MAX, rows), "a NULL field is greater than any name");
        }
    }

    @Test
    void everyRowNullIsNoInstance() throws Exception {
        try (Connection pg = TestBackends.of(DatabaseType.Postgres).openWorkspace();
                Connection duck = TestBackends.of(DatabaseType.DuckDB).openWorkspace()) {
            List<Row> rows = java.util.Arrays.asList(null, null);
            assertEquals(null, agreed(pg, duck, SqlAgg.Fn.MIN, rows));
            assertEquals(null, agreed(pg, duck, SqlAgg.Fn.MAX, rows));
        }
    }
}
