package com.legend.testing;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * The source files a static-analysis guard reads, as its test target DECLARES them (Bazel workplan P3-27): never a
 * walk of a directory. The BUILD file passes {@code -Dlegend.sources=$(rlocationpath :<name>_sources)}, a list written
 * by {@code file_list} (tools/jars/defs.bzl) with one runfiles path per line, and every file it names rides in the
 * test's runfiles. Each file is resolved through Bazel's runfiles library ({@link Runfile}), so this works the same
 * under a runfiles tree and under a manifest alone (Windows).
 *
 * <p>A guard asks for the files under a repository directory ({@link #under}) and reports a file by its path from
 * that directory ({@link #rel}), computed from the declared path, never from where the file happens to sit on disk.
 */
public final class SourceFiles {

    /** The system property the BUILD file sets. */
    public static final String PROPERTY = "legend.sources";

    private SourceFiles() {}

    private static final class Holder {
        /** repository path ({@code core/src/main/java/...}) -> the file */
        static final Map<String, Path> FILES;
        /** the file -> its repository path */
        static final Map<Path, String> PATHS;

        static {
            Path list = Runfile.property(PROPERTY);
            List<String> lines;
            try {
                lines = Files.readAllLines(list, StandardCharsets.UTF_8);
            } catch (IOException e) {
                throw new UncheckedIOException("cannot read the declared source list " + list, e);
            }
            Map<String, Path> files = new TreeMap<>();
            Map<Path, String> paths = new HashMap<>();
            for (String rlocationpath : lines) {
                if (rlocationpath.isBlank()) {
                    continue;
                }
                // <repository>/<path in it>: a guard reads the main repository's files by their repository paths
                String path = rlocationpath.substring(rlocationpath.indexOf('/') + 1);
                Path file = Runfile.of(rlocationpath);
                files.put(path, file);
                paths.put(file, path);
            }
            FILES = Collections.unmodifiableMap(files);
            PATHS = Collections.unmodifiableMap(paths);
        }
    }

    /** Every declared file under the repository directory {@code dir} ({@code core/src/main/java}), and under each of
     *  {@code more}, in path order within each. */
    public static List<Path> under(String dir, String... more) {
        List<Path> out = new ArrayList<>();
        for (String d : prepend(dir, more)) {
            String prefix = d.endsWith("/") ? d : d + "/";
            for (Map.Entry<String, Path> e : Holder.FILES.entrySet()) {
                if (e.getKey().startsWith(prefix)) {
                    out.add(e.getValue());
                }
            }
        }
        return out;
    }

    private static List<String> prepend(String first, String... more) {
        List<String> all = new ArrayList<>();
        all.add(first);
        all.addAll(List.of(more));
        return all;
    }

    /**
     * WHERE A ROOT'S FILES STAND SINCE THE MOVE (step 9's S5, 2026-11-30): the test runner left the core's folder for
     * {@code test-runner/}, and the tests' harness under the compatibility rules ({@code core/src/edge_harness}) for
     * {@code compatibility/test-runner} and {@code compatibility/test-harness}. Each row is an old root and the roots its
     * files went to.
     */
    private static final List<Map.Entry<String, List<String>>> MOVED = List.of(
            Map.entry("core/src/edge_harness/java", List.of("compatibility/test-runner/src/main/java",
                    "compatibility/test-harness/src/main/java")),
            // the harness's resources too (its services file): core/src/edge_harness held java/ and resources/, which
            // went to each tree's src/main (before this row "core/src" answered for it, wrongly; the S5 audit's nit)
            Map.entry("core/src/edge_harness", List.of("compatibility/test-runner/src/main",
                    "compatibility/test-harness/src/main")),
            Map.entry("core/src/main/java", List.of("test-runner/src/main/java")),
            // + the tests step 9's S7 moved beside their classes (2026-11-30; its audit's finding 3): the compatibility
            // test runner's four edge tests and the referee's backend
            Map.entry("core/src/test/java", List.of("test-runner/src/test/java", "compatibility/test-runner/src/test/java",
                    "compatibility/test-harness/src/test/java")),
            Map.entry("core/src/main", List.of("test-runner/src/main")),
            Map.entry("core/src", List.of("test-runner/src", "compatibility/test-runner/src",
                    "compatibility/test-harness/src")));

    /**
     * {@code root} and the roots its files moved to (step 9's S5, 2026-11-30; {@link #MOVED}, the longest old root that
     * holds it): what a guard rooted at the core's folder read before the move, so the move narrows no scan. Step 9's
     * S6 splits the guards by their subject, and a guard of the core alone then scans {@code root} alone.
     */
    public static List<String> withMoved(String root) {
        String r = root.endsWith("/") ? root.substring(0, root.length() - 1) : root;
        List<String> out = new ArrayList<>(List.of(r));
        for (Map.Entry<String, List<String>> m : MOVED) {
            if (r.equals(m.getKey()) || r.startsWith(m.getKey() + "/")) {
                for (String to : m.getValue()) {
                    out.add(to + r.substring(m.getKey().length()));
                }
                return out;
            }
        }
        return out;
    }

    /** Every declared file under {@code root} and each of {@code more}, and under where their files moved
     *  ({@link #withMoved}). */
    public static List<Path> underWithMoved(String root, String... more) {
        List<String> trees = new ArrayList<>();
        for (String r : prepend(root, more)) {
            trees.addAll(withMoved(r));
        }
        return under(trees.get(0), trees.subList(1, trees.size()).toArray(String[]::new));
    }

    /** {@code file}'s path ({@link #rel}'s form) from {@code root}, or from the root its files moved to that holds it. */
    public static String relWithMoved(String root, Path file) {
        String path = path(file);
        for (String tree : withMoved(root)) {
            if (path.startsWith(tree + "/")) {
                return rel(tree, file);
            }
        }
        throw new IllegalArgumentException(path + " is not under " + withMoved(root));
    }

    /** The declared file {@code relative} under {@code root} or under the one root its files moved to that holds it. */
    public static Path fileWithMoved(String root, String relative) {
        String r = relative.startsWith("/") ? relative.substring(1) : relative;
        List<String> found = new ArrayList<>();
        for (String tree : withMoved(root)) {
            if (has(tree + "/" + r)) {
                found.add(tree + "/" + r);
            }
        }
        if (found.size() != 1) {
            throw new IllegalArgumentException(r + " under " + withMoved(root) + ": " + found.size()
                    + " declared sources (-D" + PROPERTY + ")");
        }
        return file(found.get(0));
    }

    /** The repository path {@code path} from {@code root} (no leading '/'), or from the root its files moved to that
     *  holds it ({@link #withMoved}); empty when it is under none: a path-string guard's key, the same before and after
     *  the move. */
    public static java.util.Optional<String> relUnder(String root, String path) {
        for (String tree : withMoved(root)) {
            String prefix = tree.endsWith("/") ? tree : tree + "/";
            if (path.startsWith(prefix)) {
                return java.util.Optional.of(path.substring(prefix.length()));
            }
        }
        return java.util.Optional.empty();
    }

    /** Whether {@code relative} is a declared source under {@code root} or under a root its files moved to. */
    public static boolean hasWithMoved(String root, String relative) {
        String r = relative.startsWith("/") ? relative.substring(1) : relative;
        return withMoved(root).stream().anyMatch(tree -> has(tree + "/" + r));
    }

    /** The files directly in the repository directory {@code dir}, not in its subdirectories, in path order. */
    public static List<Path> in(String dir) {
        String prefix = dir.endsWith("/") ? dir : dir + "/";
        List<Path> out = new ArrayList<>();
        for (Map.Entry<String, Path> e : Holder.FILES.entrySet()) {
            if (e.getKey().startsWith(prefix) && e.getKey().indexOf('/', prefix.length()) < 0) {
                out.add(e.getValue());
            }
        }
        return out;
    }

    /** The declared file at the repository path {@code path}; fails when the test target does not declare it. */
    public static Path file(String path) {
        Path file = Holder.FILES.get(path);
        if (file == null) {
            throw new IllegalArgumentException(path + " is not a declared source (-D" + PROPERTY + ")");
        }
        return file;
    }

    /** Whether the repository path {@code path} is a declared source (a guard that a file stays deleted asks this). */
    public static boolean has(String path) {
        return Holder.FILES.containsKey(path);
    }

    /** {@code file}'s repository path ({@code core/src/main/java/com/legend/X.java}); fails for an undeclared file. */
    public static String path(Path file) {
        String path = Holder.PATHS.get(file);
        if (path == null) {
            throw new IllegalArgumentException(file + " is not a declared source (-D" + PROPERTY + ")");
        }
        return path;
    }

    /**
     * {@code file}'s path from the repository directory {@code dir}, with a leading '/' and '/' separators
     * ({@code /com/legend/X.java} from {@code core/src/main/java}): the form a path-string guard compares, the same
     * on every platform and wherever the checkout lives.
     */
    public static String rel(String dir, Path file) {
        String path = path(file);
        String prefix = dir.endsWith("/") ? dir : dir + "/";
        if (!path.startsWith(prefix)) {
            throw new IllegalArgumentException(path + " is not under " + dir);
        }
        return "/" + path.substring(prefix.length());
    }
}
