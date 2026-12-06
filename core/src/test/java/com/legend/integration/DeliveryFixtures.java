// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.integration;

import com.legend.Compiler;
import com.legend.Execution;
import com.legend.exec.PlanSessions;
import com.legend.exec.ProductRun;
import com.legend.exec.SessionSource;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.testing.Collector;
import com.legend.result.Output;
import com.legend.testbackend.TestBackend;
import com.legend.testbackend.TestBackends;
import com.legend.testbackend.TestSessions;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;

/** The data delivery matrix's model, data and product reads (step 9, 2026-11-30: out of DataDeliveryMatrixTest, which
 *  runs test bodies and moved to compatibility/test-runner; the core's data tests read these, and so does the matrix). */
final class DeliveryFixtures {

    private DeliveryFixtures() {
    }

    /** The in-process databases of the loop (Postgres, run unprivileged, has its own target). */
    static final List<DatabaseType> DATABASES = List.of(DatabaseType.DuckDB, DatabaseType.H2, DatabaseType.SQLite);

    static final String ROWS_CSV = "ID,NAME\\n1,a\\n2,b\\n";

    static final List<List<String>> ROWS = List.of(List.of("1", "a"), List.of("2", "b"));

    static final String PAYLOAD = "data:application/json,[{\"ID\":1,\"NAME\":\"a\"},{\"ID\":2,\"NAME\":\"b\"}]";

    static final String FROM_JSON = "->extend(~[ID: r|cast(get($r.data, 'ID'), @meta::pure::metamodel::type::Integer),"
            + " NAME: r|cast(get($r.data, 'NAME'), @meta::pure::metamodel::type::String)])->select(~[ID, NAME])"
            + "->sort(~ID->ascending())->from(x::RT)";

    /** A cell's data as a model, a query and the rows it answers. */
    record Data(String model, String query, List<List<String>> rows, @com.legend.base.Nullable String runtime) {
    }

    static String connection(DatabaseType db, String spec) {
        return "RelationalDatabaseConnection x::Conn { store: x::DB; type: " + db + "; " + spec + " }\n";
    }

    static String localH2(String field) {
        return "specification: LocalH2 { " + field + "; }; auth: DefaultH2;";
    }

    static String model(String connection, String extra) {
        return """
                ###Pure
                Class x::P { id: Integer[1]; name: String[1]; }
                ###Relational
                Database x::DB ( Table T (ID INTEGER PRIMARY KEY, NAME VARCHAR(20)) )
                ###Mapping
                Mapping x::M ( *x::P: Relational { ~mainTable [x::DB] T  id: [x::DB] T.ID, name: [x::DB] T.NAME } )
                ###Connection
                """ + connection + """
                ###Runtime
                Runtime x::RT { mappings: [ x::M ]; connections: [ x::DB: [ c: x::Conn ] ]; }
                """ + extra;
    }

    static String bareConnection(DatabaseType db) {
        return "RelationalDatabaseConnection x::Conn { store: x::DB; " + TestBackends.of(db).connectionBody() + " }\n";
    }

    /**
     * A fresh session on {@code db}, a cell's own: an in-process database's private instance, a server's new workspace
     * database (dropped when the session closes), so no cell reads another's tables.
     */
    static Connection session(DatabaseType db) throws java.sql.SQLException {
        return session(db, com.legend.model.ConnectionData.DECLARED);
    }

    /** {@link #session(DatabaseType)} on the database {@code style}'s plans run on: an in-process database made with the
     *  settings that style's target declares (H2's own, or legend-engine's for a legend-engine project's tests). */
    static Connection session(DatabaseType db, com.legend.model.ConnectionData style) throws java.sql.SQLException {
        TestBackend backend = TestBackends.of(db);
        return backend.inProcess() ? backend.open(style) : backend.openWorkspace(style);
    }

    static List<List<String>> strings(Collector collector) {
        List<List<String>> out = new ArrayList<>();
        for (List<Object> row : collector.collected().rows()) {
            List<String> cells = new ArrayList<>();
            for (Object cell : row) {
                cells.add(String.valueOf(cell));
            }
            out.add(cells);
        }
        return out;
    }

    static List<List<String>> read(Data data, String query, DatabaseType db) throws Exception {
        try (Connection c = session(db)) {
            Collector collector = new Collector();
            Execution.run(Compiler.query(Compiler.compileModel(data.model()), query), data.runtime(),
                    SessionSource.given(TestSessions.over(c)), PlanSessions.of(TestSessions.over(c)),
                    ProductRun.Establish.DECLARED_SETUP, new Output.Rows(collector));
            return strings(collector);
        }
    }

    static List<List<String>> readOn(Connection c, String model, String query) throws Exception {
        Collector collector = new Collector();
        Execution.run(Compiler.query(Compiler.compileModel(model), query), "x::RT",
                SessionSource.given(TestSessions.over(c)), PlanSessions.of(TestSessions.over(c)),
                ProductRun.Establish.DECLARED_SETUP, new Output.Rows(collector));
        return strings(collector);
    }

    static final String CATALOG = "meta::pure::metamodel::type::Class.all()->filter(c|$c.name == 'P')"
            + "->project(~[name: c|$c.name])";
}
