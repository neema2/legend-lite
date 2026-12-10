package com.legend.warehouse.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.testing.Runfile;
import com.legend.warehouse.server.duck.DuckLibrary;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * {@code --import DIR}: the one folder a catalog reads files from, named at startup (the heavy-failures program's A2b,
 * the user's "A2b okay", 2026-12-10), in place of {@code <data>/import}; refused by name where it would fence nothing or
 * fence the server's own files in (the A2b audit's 1 and 2).
 */
class ImportFolderTest {

    @Test
    void theFlagNamesTheFolderAndWithoutItThereIsNone() throws Exception {
        assertEquals(Path.of("/srv/drop"), WarehouseServer.parse(new String[] {"--import", "/srv/drop"}).importDir());
        assertNull(WarehouseServer.parse(new String[] {}).importDir());
    }

    @Test
    void aNamedFolderIsTheCatalogsImportFolderAndTheDefaultIsInsideTheData() throws Exception {
        DuckLibrary.load(Runfile.property("warehouse.duckdb.library"));
        Path root = Files.createTempDirectory("import-folder");
        Path data = root.resolve("data");
        Path drop = Files.createDirectories(root.resolve("drop"));
        try (Catalogs named = new Catalogs(data, List.of("main"), Map.of(), null, drop)) {
            assertEquals(drop.toAbsolutePath().normalize(), named.importDir());
        }
        Path data2 = root.resolve("data2");
        try (Catalogs byDefault = new Catalogs(data2, List.of("main"), Map.of(), null, null)) {
            assertEquals(data2.resolve("import"), byDefault.importDir());
            assertTrue(Files.isDirectory(data2.resolve("import")));
        }
    }

    @Test
    void aFolderThatIsOrHoldsTheDataIsMissingOrIsTheRootIsRefusedByName() throws Exception {
        Path root = Files.createTempDirectory("import-refused");
        Path data = Files.createDirectories(root.resolve("data"));
        Path file = Files.writeString(root.resolve("a-file"), "x");
        for (Path bad : List.of(root, data, root.resolve("missing"), file, Path.of("/"))) {
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> Catalogs.fenced(bad, data),
                    bad.toString());
            assertTrue(e.getMessage().startsWith("--import " + bad), e.getMessage());
        }
        // a folder inside the data directory is the default's own shape: allowed
        Path inside = Files.createDirectories(data.resolve("import"));
        assertEquals(inside.toAbsolutePath().normalize(), Catalogs.fenced(inside, data));
        // never made: a typo is refused, not created
        assertTrue(Files.notExists(root.resolve("missing")));
    }
}
