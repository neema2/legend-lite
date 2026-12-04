// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import com.legend.testing.Lean;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * SPIKE A3 (the one-seam program, 2026-12-04; throwaway): legend-engine's H2 setup SQL carried by an execution context,
 * sent to a DuckDB session on the compatibility edge's road, one case per path the audit of spike A named: a from()'s
 * inline setup SQL, a declared runtime's testDataSetupSqls, and the runtime handed to execute(...). Each writes a
 * keyword column ({@code default}) unquoted, as H2 takes it and DuckDB refuses it untranslated.
 */
class SetupSqlPathsDuckDbEdgeTest {

    static final com.legend.testdoor.ExecuteOptions EDGE = SetupSqlEdge.OPTIONS;

    private static final String SETUP = "Create Table T(NAME VARCHAR(50), AGE INTEGER, default VARCHAR(20));"
            + " Insert into T (NAME, AGE, default) values (''Ann'', 25, ''x'')";

    private static final String MODEL = """
            Class m::Person { name: String[1]; age: Integer[1]; }
            Class m::NoAuth extends meta::pure::alloy::connections::alloy::authentication::AuthenticationStrategy { }
            ###Relational
            Database s::DB ( Table T (NAME VARCHAR(50), AGE INTEGER) )
            ###Mapping
            Mapping m::M (
              *m::Person: Relational { ~mainTable [s::DB] T
                name: T.NAME, age: T.AGE }
            )
            ###Connection
            RelationalDatabaseConnection s::DBDuckDB { store: s::DB; type: DuckDB; specification: DuckDB { }; auth: Test; }
            RelationalDatabaseConnection s::DBH2 { store: s::DB; type: H2; specification: LocalH2 {
                testDataSetupSqls: ['%s']; }; auth: DefaultH2; }
            ###Runtime
            Runtime m::RT { mappings: [m::M]; connections: [ s::DB: [ c0: s::DBDuckDB ] ]; }
            Runtime m::RTH2 { mappings: [m::M]; connections: [ s::DB: [ c0: s::DBH2 ] ]; }
            """.formatted(SETUP);

    /** An inline runtime whose connection declares H2 and carries the setup SQL. */
    private static final String INLINE_RT = "^meta::core::runtime::Runtime(connectionStores="
            + "^meta::core::runtime::ConnectionStore(element=s::DB, connection="
            + "^meta::external::store::relational::runtime::RelationalDatabaseConnection("
            + "type=meta::relational::runtime::DatabaseType.H2,"
            + " datasourceSpecification=^meta::pure::alloy::connections::alloy::specification::LocalH2DatasourceSpecification("
            + "testDataSetupSqls='" + SETUP.replace("''", "\\'") + "'), authenticationStrategy=^m::NoAuth())))";

    private Connection conn;

    @org.junit.jupiter.api.BeforeEach
    void open() throws Exception {
        conn = DriverManager.getConnection("jdbc:duckdb:");
    }

    @org.junit.jupiter.api.AfterEach
    void close() throws Exception {
        conn.close();
    }

    private Lean.Result run(String body) {
        return com.legend.testing.EdgeProgram.last(MODEL, body, "m::RT", conn, EDGE);
    }

    private void seeded() throws Exception {
        try (Statement st = conn.createStatement();
                ResultSet rs = st.executeQuery("select NAME, \"default\" from T")) {
            assertTrue(rs.next(), "the setup SQL's row");
            assertEquals("Ann", rs.getString(1));
            assertEquals("x", rs.getString(2));
        }
    }

    @Test
    void path1_aFromsInlineSetupSql() throws Exception {
        run("{| let rt = " + INLINE_RT + ";\n"
                + "let func = {|m::Person.all()->project([p|$p.name], ['name'])->from(m::M, $rt)};\n"
                + "let r = meta::pure::router::execute($func, m::M, m::RT.runtimeValue, []);\n"
                + "meta::pure::functions::asserts::assertSize($r.values.rows, 1);}");
        seeded();
    }

    @Test
    void path2_aDeclaredRuntimesSetupSql() throws Exception {
        Lean.Result r = run("{| let x = m::Person.all()->project([p|$p.name], ['name'])->from(m::M, m::RTH2);\n"
                + "$x;}");
        assertEquals(1, r.rows().size());
        seeded();
    }

    @Test
    void path2b_theProgramsOwnRuntimeDeclaresH2SetupSql() throws Exception {
        Lean.Result r = com.legend.testing.EdgeProgram.last(MODEL,
                "{| m::Person.all()->project([p|$p.name], ['name'])->from(m::M, m::RTH2);}", "m::RTH2", conn, EDGE);
        assertEquals(1, r.rows().size());
        seeded();
    }

    @Test
    void path3_theRuntimeHandedToExecute() throws Exception {
        Lean.Result r = run("{| let rt = " + INLINE_RT + ";\n"
                + "let r = meta::pure::router::execute(|m::Person.all()->project([p|$p.name], ['name']),"
                + " m::M, $rt, []);\n$r.values;}");
        assertEquals(1, r.rows().size());
        seeded();
    }
}
