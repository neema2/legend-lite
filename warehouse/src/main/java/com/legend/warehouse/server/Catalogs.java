package com.legend.warehouse.server;

import com.legend.base.Nullable;
import com.legend.warehouse.server.duck.Conn;
import com.legend.warehouse.server.duck.Database;
import com.legend.warehouse.server.duck.DuckException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * The warehouse's catalogs: in W1, one DuckDB database file per catalog,
 * owned by this process (W0 Q4: a writable file belongs to one process),
 * opened through DuckDB's C API. Behind this class so DuckLake (W0 Q5) can
 * take its place for on-demand readers without the API noticing.
 *
 * <p>An ATTACHED catalog ({@link Attachment}) is an in-memory DuckDB database with one other database
 * attached, READ_ONLY, before it is locked down. Both kinds share one namespace of names.
 *
 * <p>Every connection belongs to one principal: what
 * {@code system.main.authenticated_user()} answers on it, from outside SQL.
 */
public final class Catalogs implements AutoCloseable {

    private static final Pattern NAME = Pattern.compile("[a-z][a-z0-9_]{0,62}");

    private final Path dataDir;
    /** The one directory the catalogs read files from: {@code --import DIR}, or {@code <data>/import}. */
    private final Path importDir;
    private final Map<String, Database> databases = new TreeMap<>();
    private final Map<String, Attachment> attached = new HashMap<>();

    public Catalogs(Path dataDir, List<String> names) throws IOException, DuckException {
        this(dataDir, names, Map.of(), null, null);
    }

    /** An attached catalog's kind and the connection string it attaches with. */
    public record Attach(Attachment kind, String connection) {
    }

    /**
     * {@code attach}: the attached catalogs by name; {@code extensions}: the directory holding the DuckDB
     * extension each kind loads, required when there are any.
     */
    Catalogs(Path dataDir, List<String> names, Map<String, Attach> attach, @Nullable Path extensions,
            @Nullable Path importDir) throws IOException, DuckException {
        this.dataDir = dataDir;
        Files.createDirectories(dataDir);
        if (importDir == null) {
            this.importDir = dataDir.resolve("import");
            Files.createDirectories(this.importDir);
        } else {
            this.importDir = fenced(importDir, dataDir);
        }
        try {
            for (String n : names) open(n);
            for (Map.Entry<String, Attach> e : attach.entrySet()) {
                if (extensions == null) {
                    throw new IllegalArgumentException("an attached catalog needs --duckdb-extensions DIR"
                            + " (the directory holding " + e.getValue().kind().extensionFile + ")");
                }
                openAttached(e.getKey(), e.getValue().kind(), e.getValue().connection(), extensions);
            }
        } catch (IOException | DuckException | RuntimeException e) {
            close();
            throw e;
        }
    }

    /**
     * A named import folder ({@code --import DIR}), as the fence holds it (absolute, normalized), or refused by name:
     * <ul>
     *   <li>one that is itself a symbolic link or a Windows junction (A2b's follow-up, 1, 2026-12-10; the landing
     *   audit's S3): DuckDB fences the path as written, so
     *   the fence would follow wherever the link is pointed later -- name the folder itself. A link in a folder ABOVE
     *   it (macOS's {@code /var}, a link to {@code /private/var}) is taken: the path is the one the runner binds;</li>
     *   <li>a regular file, or nothing there (never made here: a typo is not a folder);</li>
     *   <li>the file system's root;</li>
     *   <li>one that is or holds the data directory (the catalogs' and the system database's files would be inside
     *   the fence -- the A2b audit's 1).</li>
     * </ul>
     * The default, {@code <data>/import}, is inside the data directory, never around it.
     */
    static Path fenced(Path importDir, Path dataDir) {
        Path given = folder(importDir);
        notHolding(importDir, dataDir, "the data directory");
        return given;
    }

    /** {@code importDir} as the fence holds it, refused by name unless an existing directory that is no link and not
     *  the root ({@link #fenced}'s first three rules); a path the file system cannot resolve, refused by name too. */
    private static Path folder(Path importDir) {
        Path given = importDir.toAbsolutePath().normalize();
        if (Files.isRegularFile(given, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            throw new IllegalArgumentException("--import " + importDir + " is a file, not a directory");
        }
        String linked = "--import " + importDir + " is a symbolic link (or a junction): name the folder itself, never a"
                + " link the fence would follow wherever it is pointed";
        if (Files.isSymbolicLink(given)) {
            throw new IllegalArgumentException(linked);   // a dangling one too: said as the link it is
        }
        if (!Files.isDirectory(given, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            throw new IllegalArgumentException("--import " + importDir + ": no such directory");
        }
        String who = "--import " + importDir;
        Path real = resolved(who, given);
        // a Windows junction, which isSymbolicLink does not see (the landing audit's S3): its real path leaves its real
        // parent. The name is compared ignoring letter case and Unicode form, which a case-insensitive file system
        // (macOS's APFS, Windows) may store otherwise than it was typed: such a folder is the folder itself (the
        // re-audit's 2)
        Path parent = given.getParent();
        Path name = java.util.Objects.requireNonNull(given.getFileName(), "a folder that is not the root has a name");
        if (parent != null && !(java.util.Objects.equals(real.getParent(), resolved(who, parent))
                && sameName(real.getFileName(), name))) {
            throw new IllegalArgumentException(linked);
        }
        if (real.getParent() == null) {
            throw new IllegalArgumentException("--import " + importDir + ": the file system's root fences nothing");
        }
        return given;
    }

    /** Whether two file names are one, ignoring letter case and Unicode normalization (NFC). */
    private static boolean sameName(@Nullable Path a, Path b) {
        return a != null && java.text.Normalizer.normalize(a.toString(), java.text.Normalizer.Form.NFC)
                .equalsIgnoreCase(java.text.Normalizer.normalize(b.toString(), java.text.Normalizer.Form.NFC));
    }

    /**
     * Refused by name where {@code importDir} is or holds {@code held} (the data directory, the token key file: a
     * file read through that name would be readable through the fence), and where the folder itself breaks
     * {@link #fenced}'s rules. Compared both as written -- the path DuckDB fences, which a link inside the folder would
     * otherwise slip past (the high audit's 2, 2026-12-10) -- and on real paths, the real path taken from {@code held}
     * as given, never text-normalized first (a {@code ..} after a link is the file system's to resolve: the landing
     * audit's S1); a {@code held} not made yet (a token key file made at start) by its nearest existing ancestor's
     * real path. This closes the named paths only: a link made inside the folder, to the key under another name, is
     * as readable as anything an owner puts there -- the folder is as safe as who can write it.
     */
    static void notHolding(Path importDir, Path held, String what) {
        Path given = folder(importDir);
        notInside("--import " + importDir, given, resolved("--import " + importDir, given), held, what);
    }

    /** {@code held}, refused by name where it lies inside {@code folder} (as written, or by real path: {@code real},
     *  the folder's own real path, or null for a folder not made yet); {@code who} names the folder in the refusal. */
    static void notInside(String who, Path folder, @Nullable Path real, Path held, String what) {
        // as written: both normalized as text, the path DuckDB fences; by real path: each resolved as given, a ".."
        // after a link the file system's to resolve (the landing audit's S1, and its re-audit's 1 for the folder)
        Path folderAsGiven = folder.toAbsolutePath();
        Path heldAsGiven = held.toAbsolutePath();
        Path heldNormal = heldAsGiven.normalize();
        boolean inside = heldNormal.startsWith(folderAsGiven.normalize()) || real != null && heldNormal.startsWith(real);
        if (!inside) {
            Path folderReal = real != null ? real
                    : Files.exists(folderAsGiven) ? resolved(who, folderAsGiven) : realOfAbsent(who, folderAsGiven);
            Path heldReal = Files.exists(heldAsGiven) ? resolved(who, heldAsGiven) : realOfAbsent(who, heldAsGiven);
            inside = folderReal != null && heldReal != null && heldReal.startsWith(folderReal);
        }
        if (inside) {
            throw new IllegalArgumentException(who + " is or holds " + what + " " + held
                    + ": it would be readable through the fence");
        }
    }

    /** {@code p}'s real path, or a refusal by name where the file system cannot resolve it (a loop, a part it cannot
     *  read: the landing audit's N4), never an I/O failure's stack trace; {@code who} names the flag. */
    static Path resolved(String who, Path p) {
        try {
            return p.toRealPath();
        } catch (IOException e) {
            throw new IllegalArgumentException(who + ": " + p + " cannot be resolved (" + e.getMessage() + ")", e);
        }
    }

    /** An absent path's real path: its nearest existing ancestor's (as given, its links and {@code ..} the file
     *  system's to resolve), with the rest as written; null where none exists. */
    private static @Nullable Path realOfAbsent(String who, Path absent) {
        Path ancestor = absent.getParent();
        while (ancestor != null && !Files.exists(ancestor)) {
            ancestor = ancestor.getParent();
        }
        return ancestor == null ? null : resolved(who, ancestor).resolve(ancestor.relativize(absent)).normalize();
    }

    public static boolean validName(String name) {
        return NAME.matcher(name).matches();
    }

    private void open(String name) throws DuckException {
        claim(name);
        Database db = Database.open(dataDir.resolve(name + ".duckdb"));
        db.lockDown(importDir());
        databases.put(name, db);
    }

    private void openAttached(String name, Attachment kind, String dsn, Path extensions) throws IOException, DuckException {
        claim(name);
        Path extension = extensions.resolve(kind.extensionFile);
        if (!Files.isRegularFile(extension)) {
            throw new IOException("DuckDB's " + kind.duckdbType + " extension is not at " + extension + " (--duckdb-extensions)");
        }
        // the connection string with the session contract pinned in it (the UTC zone)
        String connection = kind.connectionString(name, dsn);
        Database db = Database.open(null);
        try {
            db.attach(extension, connection, Attachment.ALIAS, kind.duckdbType);
            db.lockDown(null);
            try (Conn c = db.connect(Statements.SERVER)) {
                kind.requireSupported(name, c);
            }
        } catch (DuckException | IOException e) {
            db.close();
            // the DSN may carry a password: name the catalog, never echo the connection string
            String why = String.valueOf(e.getMessage()).replace(connection, "<dsn>").replace(dsn, "<dsn>");
            throw new AttachFailed(name, kind, why, kind.missingPassword(why));
        }
        databases.put(name, db);
        attached.put(name, kind);
    }

    /** An attached catalog that could not be attached, by name; whether it lacked a password a terminal could give. */
    public static final class AttachFailed extends IOException {
        public final String catalog;
        final Attachment kind;
        public final boolean missingPassword;

        AttachFailed(String catalog, Attachment kind, String why, boolean missingPassword) {
            super("could not attach " + kind.databaseType + " catalog " + catalog + ": " + why);
            this.catalog = catalog;
            this.kind = kind;
            this.missingPassword = missingPassword;
        }
    }

    private void claim(String name) {
        if (!validName(name)) throw new IllegalArgumentException("bad catalog name: " + name);
        if (databases.containsKey(name)) throw new IllegalArgumentException("catalog " + name + " is named twice");
    }

    /** A native catalog's database type, as a Pure connection names it: the warehouse's own tables are DuckDB's. */
    static final String NATIVE_DATABASE_TYPE = "DuckDB";

    /** {@code catalog}'s database type, as a Pure connection names it: the SQL its statements are written in. */
    public synchronized String databaseType(String catalog) {
        Attachment a = attached.get(catalog);
        return a == null ? NATIVE_DATABASE_TYPE : a.databaseType;
    }

    /** What {@code catalog} is attached to (its statements are that database's SQL, passed through); null when native. */
    public synchronized @Nullable Attachment attachment(String catalog) {
        return attached.get(catalog);
    }

    /** Where an owner puts files to load: the one directory a catalog may read files from. */
    public Path importDir() {
        return importDir;
    }

    public synchronized List<String> names() {
        return List.copyOf(databases.keySet());
    }

    /** A new connection to the catalog for {@code principal}, or null when there is no such catalog. */
    public @Nullable Conn connect(String catalog, String principal) throws DuckException {
        Database db;
        synchronized (this) {
            db = databases.get(catalog);
        }
        return db == null ? null : db.connect(principal);
    }

    @Override
    public synchronized void close() {
        for (Database db : databases.values()) db.close();
        databases.clear();
        attached.clear();
    }
}
