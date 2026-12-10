package com.legend.warehouse;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.legend.testing.Runfile;
import com.legend.warehouse.server.Statements;
import com.legend.warehouse.server.WarehouseServer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * {@code --import DIR} IS THE FENCE (A2b, 2026-12-10; the landing audit's S4): a server started with a named import
 * folder reads a file inside it, through a catalog's own connection, and refuses one in what would have been its
 * default folder ({@code <data>/import}) and one outside both -- the named folder replaces the default, never widens
 * it.
 */
class WarehouseImportFolderTest {

    @Test
    void theNamedFolderIsReadAndTheDefaultAndElsewhereAreNot() throws Exception {
        Path root = Files.createTempDirectory("warehouse-import");
        Path data = root.resolve("data");
        Path drop = Files.createDirectories(root.resolve("drop"));
        Path inDrop = Files.writeString(drop.resolve("in.csv"), "a\n1\n");
        Path inDefault = Files.writeString(Files.createDirectories(data.resolve("import")).resolve("old.csv"), "a\n2\n");
        Path outside = Files.writeString(root.resolve("outside.csv"), "a\n3\n");
        WarehouseServer s = new WarehouseServer(new WarehouseServer.Config(0, data, List.of("main"),
                List.<String[]>of(new String[] {"alice", "alice-pw"}), null, Duration.ofMinutes(5),
                new Statements.Limits(2, 10, 1000, Duration.ofMinutes(1))).withOwners(List.of("alice"))
                .withImportDir(drop)
                .withDuckdbLibrary(Runfile.property("warehouse.duckdb.library")));
        try (Connection c = DriverManager.getConnection("jdbc:warehouse:http://127.0.0.1:" + s.port()
                + "/main?user=alice&password=alice-pw"); Statement st = c.createStatement()) {
            try (ResultSet rs = st.executeQuery("SELECT sum(a) FROM read_csv('" + inDrop + "')")) {
                org.junit.jupiter.api.Assertions.assertTrue(rs.next());
                assertEquals(1L, rs.getLong(1));
            }
            for (Path refused : List.of(inDefault, outside)) {
                assertThrows(SQLException.class, () -> st.executeQuery("SELECT * FROM read_csv('" + refused + "')"),
                        refused.toString());
            }
        } finally {
            s.close();
        }
    }
}
