// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package spike;

import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.testbackend.TestBackends;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;

/**
 * SPIKE ONLY (claude/spike-setup-sql-f4703r; never lands): what keeps a Snowflake session in its workspace schema
 * when a setup statement creates a schema. Each probe runs in a fresh workspace ({@code LITE_WS_...}, dropped on close)
 * and creates only schemas named {@code LITE_SPIKE_<run>_<n>}, every one dropped at the end.
 */
public final class SnowflakeSchemaProbe {

    private SnowflakeSchemaProbe() {
    }

    static final String RUN = UUID.randomUUID().toString().substring(0, 8).toUpperCase(Locale.ROOT);
    static final List<String> MADE = new ArrayList<>();

    static String fresh() {
        String n = "LITE_SPIKE_" + RUN + "_" + MADE.size();
        MADE.add(n);
        return n;
    }

    static String current(Connection c) throws Exception {
        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT CURRENT_SCHEMA()")) {
            rs.next();
            return rs.getString(1);
        }
    }

    static void exec(Connection c, String sql) throws Exception {
        try (Statement st = c.createStatement()) {
            st.execute(sql);
        }
    }

    interface Probe {
        void run(Connection c, String ws) throws Exception;
    }

    static void probe(String name, Probe p) {
        try (Connection c = TestBackends.of(DatabaseType.Snowflake).openWorkspace()) {
            String ws = current(c);
            try {
                p.run(c, ws);
                String after = current(c);
                System.out.println("PROBE " + name + ": workspace " + ws + " -> current " + after
                        + (ws.equals(after) ? "  [STAYED]" : "  [MOVED]"));
            } catch (Exception e) {
                System.out.println("PROBE " + name + ": FAILED " + String.valueOf(e.getMessage()).split("\n")[0]
                        + " (current " + safeCurrent(c) + ")");
            }
        } catch (Exception e) {
            System.out.println("PROBE " + name + ": workspace failed " + e.getMessage());
        }
    }

    static String safeCurrent(Connection c) {
        try {
            return current(c);
        } catch (Exception e) {
            return "?";
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length > 1 && args[1].equals("list")) {
            // the database's schemas, to check what a run left
            try (Connection c = TestBackends.of(DatabaseType.Snowflake).openSystem();
                    Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SHOW SCHEMAS")) {
                while (rs.next()) {
                    System.out.println("SCHEMA " + rs.getString("name") + "\t" + rs.getString("created_on") + "\t"
                            + rs.getString("owner"));
                }
            }
            System.exit(0);
        }
        probe("a. CREATE SCHEMA x", (c, ws) -> exec(c, "CREATE SCHEMA " + fresh()));
        String pre = fresh();
        probe("b. CREATE SCHEMA IF NOT EXISTS x, x already there", (c, ws) -> {
            exec(c, "CREATE SCHEMA IF NOT EXISTS " + pre);
            exec(c, "USE SCHEMA \"" + ws + "\"");
            exec(c, "CREATE SCHEMA IF NOT EXISTS " + pre);
        });
        probe("c. CREATE SCHEMA database.x (qualified by the database)", (c, ws) -> {
            String db;
            try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT CURRENT_DATABASE()")) {
                rs.next();
                db = rs.getString(1);
            }
            exec(c, "CREATE SCHEMA \"" + db + "\"." + fresh());
        });
        probe("d. CREATE SCHEMA inside an anonymous block", (c, ws) ->
                exec(c, "EXECUTE IMMEDIATE $$ BEGIN CREATE SCHEMA IF NOT EXISTS " + fresh() + "; END; $$"));
        probe("e. block: CREATE SCHEMA, then USE SCHEMA back to the schema the block began in", (c, ws) ->
                exec(c, "EXECUTE IMMEDIATE $$ DECLARE s VARCHAR DEFAULT CURRENT_SCHEMA(); BEGIN CREATE SCHEMA IF NOT"
                        + " EXISTS " + fresh() + "; EXECUTE IMMEDIATE 'USE SCHEMA \"' || :s || '\"'; END; $$"));
        probe("f. session variable: SET ws, CREATE SCHEMA, USE SCHEMA IDENTIFIER($ws)", (c, ws) -> {
            exec(c, "SET LITE_WORKSPACE = '\"" + ws + "\"'");
            exec(c, "CREATE SCHEMA IF NOT EXISTS " + fresh());
            exec(c, "USE SCHEMA IDENTIFIER($LITE_WORKSPACE)");
        });
        probe("g. CREATE SCHEMA, then a bare CREATE TABLE: where does the table land", (c, ws) -> {
            String s = fresh();
            exec(c, "CREATE SCHEMA " + s);
            exec(c, "CREATE TABLE PROBE_T (ID INT)");
            try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(
                    "SELECT TABLE_SCHEMA FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME = 'PROBE_T'")) {
                while (rs.next()) {
                    System.out.println("    PROBE_T is in " + rs.getString(1));
                }
            }
        });
        probe("h. DROP SCHEMA IF EXISTS x CASCADE of the current schema", (c, ws) -> {
            String s = fresh();
            exec(c, "CREATE SCHEMA " + s);
            exec(c, "DROP SCHEMA IF EXISTS " + s + " CASCADE");
        });
        try (Connection c = TestBackends.of(DatabaseType.Snowflake).openWorkspace();
                Statement st = c.createStatement();
                ResultSet rs = st.executeQuery("SHOW PARAMETERS LIKE '%SCHEMA%' IN SESSION")) {
            while (rs.next()) {
                System.out.println("PARAMETER " + rs.getString("key") + " = " + rs.getString("value"));
            }
        }
        // clean up: only the schemas this run named
        try (Connection c = TestBackends.of(DatabaseType.Snowflake).openSystem()) {
            for (String n : MADE) {
                exec(c, "DROP SCHEMA IF EXISTS " + n + " CASCADE");
            }
            System.out.println("cleanup: dropped " + MADE);
        }
        System.exit(0);
    }
}
