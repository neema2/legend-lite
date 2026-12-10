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
        // each refusal says which (A2b's follow-up, 1 and 2): a file is not "no such directory"
        assertTrue(assertThrows(IllegalArgumentException.class, () -> Catalogs.fenced(file, data)).getMessage()
                .contains("is a file"));
        // a link named as the folder is refused, never followed: the fence would follow wherever it is pointed
        // (where the file system is POSIX: making a link on Windows needs a privilege the runner may not hold)
        Path real = Files.createDirectories(root.resolve("real-drop"));
        if (root.getFileSystem().supportedFileAttributeViews().contains("posix")) {
            Path link = Files.createSymbolicLink(root.resolve("drop-link"), real);
            IllegalArgumentException linked = assertThrows(IllegalArgumentException.class,
                    () -> Catalogs.fenced(link, data));
            assertTrue(linked.getMessage().contains("symbolic link"), linked.getMessage());
        }
        assertEquals(real.toAbsolutePath().normalize(), Catalogs.fenced(real, data));
        // the token key file is never inside the fence
        Path keyed = Files.createDirectories(root.resolve("keyed"));
        IllegalArgumentException key = assertThrows(IllegalArgumentException.class, () -> WarehouseServer.parse(
                new String[] {"--import", keyed.toString(), "--token-key-file", keyed.resolve("token.key").toString()}));
        assertTrue(key.getMessage().contains("token key file"), key.getMessage());
        // checked before the key is made: a refused start writes no key into the folder (the high audit's 1)
        assertTrue(Files.notExists(keyed.resolve("token.key")));
        // a missing --import beside a key file is refused by name, never a stack trace
        IllegalArgumentException missing = assertThrows(IllegalArgumentException.class, () -> WarehouseServer.parse(
                new String[] {"--import", root.resolve("dorp").toString(), "--token-key-file",
                        root.resolve("elsewhere.key").toString()}));
        assertTrue(missing.getMessage().contains("no such directory"), missing.getMessage());
        if (root.getFileSystem().supportedFileAttributeViews().contains("posix")) {
            // a link inside the folder to a key elsewhere: the fence reads the path as written, so it is refused
            // (the high audit's 2)
            Path keyElsewhere = Files.writeString(root.resolve("real.key"), "k".repeat(32));
            Path linkedKey = Files.createSymbolicLink(keyed.resolve("token.key"), keyElsewhere);
            assertThrows(IllegalArgumentException.class, () -> Catalogs.notHolding(keyed, linkedKey, "the token key file"));
            Files.delete(linkedKey);
            // a link ABOVE the folder (macOS's /var) is taken: only a link named as the folder itself is refused
            Path sub = Files.createDirectories(real.resolve("sub"));
            Path above = Files.createSymbolicLink(root.resolve("above-link"), real);
            assertEquals(above.resolve("sub").toAbsolutePath().normalize(), Catalogs.fenced(above.resolve("sub"), data));
            assertTrue(Files.isDirectory(sub));
            // a path whose ".." follows a link is the file system's to resolve, never trimmed as text first (the
            // landing audit's S1): <link to imp/sub>/../d is imp/d, inside the fence
            Path imp = Files.createDirectories(root.resolve("imp"));
            Path impSub = Files.createDirectories(imp.resolve("sub"));
            Path intoImp = Files.createSymbolicLink(root.resolve("into-imp"), impSub);
            Path dotted = Path.of(intoImp.toString(), "..", "d");
            assertThrows(IllegalArgumentException.class, () -> Catalogs.fenced(imp, dotted));
        }
        // without --import, the key is held off <data>/import too (the landing audit's S2), and none is written there
        Path plainData = Files.createDirectories(root.resolve("plain-data"));
        Path keyInDefault = plainData.resolve("import").resolve("token.key");
        IllegalArgumentException inDefault = assertThrows(IllegalArgumentException.class, () -> WarehouseServer.parse(
                new String[] {"--data", plainData.toString(), "--token-key-file", keyInDefault.toString()}));
        assertTrue(inDefault.getMessage().contains("token key file"), inDefault.getMessage());
        assertTrue(Files.notExists(keyInDefault));
        // a folder inside the data directory is the default's own shape: allowed
        Path inside = Files.createDirectories(data.resolve("import"));
        assertEquals(inside.toAbsolutePath().normalize(), Catalogs.fenced(inside, data));
        // never made: a typo is refused, not created
        assertTrue(Files.notExists(root.resolve("missing")));
    }
}
