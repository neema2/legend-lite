import org.finos.legend.pure.m3.serialization.filesystem.repository.CodeRepositoryProviderHelper;
import org.finos.legend.pure.m3.serialization.filesystem.usercodestorage.classpath.ClassLoaderCodeStorage;
import org.finos.legend.pure.m3.serialization.filesystem.usercodestorage.composite.CompositeCodeStorage;
import org.finos.legend.pure.m3.serialization.runtime.Message;
import org.finos.legend.pure.m3.serialization.runtime.PureRuntime;
import org.finos.legend.pure.m3.serialization.runtime.PureRuntimeBuilder;
import org.finos.legend.pure.m4.exception.PureException;
import com.google.devtools.build.runfiles.Runfiles;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * The compile-all benchmark's legend-pure half (tools/compile-bench/README.md): model-2401 compiled by legend-pure's
 * own compiler (the interpreted PureRuntime, over the pinned jars' platform and functions; Pure compiles every body,
 * always). A measuring tool for a quiet machine, never a test.
 *
 * <pre>
 * bazel run //tools/reference:compile_all_bench -- [--flavor common|pure|nodeep] [--model FILE] [--runs N] [--audit]
 * </pre>
 *
 * The platform is loaded and compiled once (timed apart, {@code PLATFORM}); then, each run, the model is created as an
 * in-memory source and compiled (timed, {@code RESULT}), then deleted and compiled away (not timed). Every run reads a
 * distinct text. The phases are the runtime's own progress messages ("Parsing", "Binding", "Validating"...): each one
 * lasts until the next. {@code --audit}: compile, and on an element's error blank that element (its lines kept) and go
 * again, listing every element dropped and why.
 */
public final class PureCompileAllBench {

    private PureCompileAllBench() {}

    /** Each progress message's start, in order, while armed. */
    private static final class Phases extends Message {
        private final List<String> names = new ArrayList<>();
        private final List<Long> starts = new ArrayList<>();
        private volatile boolean armed;

        Phases() {
            super("");
        }

        @Override
        public void setMessage(String message) {
            super.setMessage(message);
            if (armed && message != null) {
                names.add(message);
                starts.add(System.nanoTime());
            }
        }

        void arm() {
            names.clear();
            starts.clear();
            armed = true;
        }

        /** The phases' durations in ms, keyed by the message without its numbers, each until the next, the last until
         *  {@code end}. */
        Map<String, Double> durations(long end) {
            armed = false;
            Map<String, Double> out = new LinkedHashMap<>();
            for (int i = 0; i < names.size(); i++) {
                long next = i + 1 < starts.size() ? starts.get(i + 1) : end;
                String key = names.get(i).replaceAll("[0-9/()%.,:]+", "").replaceAll("\\s+", " ").trim();
                out.merge(key.length() > 40 ? key.substring(0, 40) : key, (next - starts.get(i)) / 1e6, Double::sum);
            }
            return out;
        }
    }

    public static void main(String[] args) throws Exception {
        // the common model, by the runfiles path the BUILD file passes (the other flavors are beside it)
        Path model = Paths.get(Runfiles.preload().unmapped().rlocation(System.getProperty("compilebench.model")));
        int runs = 10;
        boolean audit = false;
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--flavor" -> model = model.resolveSibling(switch (args[++i]) {
                    case "common" -> "model-2401.pure";
                    case "pure" -> "model-2401-pure.pure";
                    case "nodeep" -> "model-2401-nodeep.pure";
                    default -> throw new IllegalArgumentException("no flavor " + args[i]);
                });
                case "--model" -> model = typed(args[++i]);
                case "--runs" -> runs = Integer.parseInt(args[++i]);
                case "--audit" -> audit = true;
                default -> throw new IllegalArgumentException("unknown argument " + args[i]);
            }
        }
        String text = Files.readString(model);
        System.out.println("MODEL " + model.getFileName() + " " + text.length() + " chars");

        Phases phases = new Phases();
        long t0 = System.nanoTime();
        PureRuntime runtime = new PureRuntimeBuilder(new CompositeCodeStorage(
                new ClassLoaderCodeStorage(CodeRepositoryProviderHelper.findCodeRepositories())))
                .withMessage(phases).build();
        runtime.loadAndCompileCore(phases);
        long t1 = System.nanoTime();
        runtime.loadAndCompileSystem(phases);
        long t2 = System.nanoTime();
        System.out.printf(Locale.ROOT, "PLATFORM pure core_ms=%.0f system_ms=%.0f%n", (t1 - t0) / 1e6, (t2 - t1) / 1e6);

        if (audit) {
            audit(runtime, text);
            return;
        }
        for (int r = 1; r <= runs; r++) {
            // a source id naming no repository, as legend-pure's own tests write theirs
            String id = "m2401_model" + r + ".pure";
            phases.arm();
            long a = System.nanoTime();
            String error = "";
            try {
                runtime.createInMemorySource(id, text + "\n// run " + r + "\n");
                runtime.compile();
            } catch (PureException e) {
                error = String.valueOf(e.getMessage()).replace('\n', ' ');
            }
            long b = System.nanoTime();
            System.out.printf(Locale.ROOT, "RESULT pure run=%d compile_ms=%.1f ok=%s phases=%s%n", r, (b - a) / 1e6,
                    error.isEmpty(), phases.durations(b));
            if (!error.isEmpty()) {
                System.out.println("  ERR " + clip(error));
                return;
            }
            runtime.delete(id);
            runtime.compile();
        }
    }

    private static void audit(PureRuntime runtime, String model) {
        String text = model;
        for (int round = 0; round < 1000; round++) {
            String id = "m2401_audit" + round + ".pure";
            try {
                runtime.createInMemorySource(id, text);
                runtime.compile();
                System.out.println("AUDIT pure: compiles after " + round + " dropped");
                return;
            } catch (PureException e) {
                String message = String.valueOf(e.getMessage()).replace('\n', ' ');
                var source = e.getSourceInformation();
                int line = source != null && id.equals(source.getSourceId()) ? source.getLine() : -1;
                runtime.delete(id);
                runtime.compile();
                String[] blanked = line < 1 ? null : blank(text, line);
                if (blanked == null) {
                    System.out.println("AUDIT pure: stuck at line " + line + ": " + clip(message));
                    return;
                }
                System.out.println("DROP line " + line + " | " + blanked[1] + " | " + clip(message));
                text = blanked[0];
            }
        }
        System.out.println("AUDIT pure: stopped after 1000 dropped");
    }

    private static boolean startsElement(String l) {
        return l.startsWith("Class ") || l.startsWith("function ") || l.startsWith("Enum ") || l.startsWith("Profile ");
    }

    /** {@code [0]} the text with the element holding {@code line} (1-based) blanked, every line kept; {@code [1]} its
     *  first line. Null when no element holds it. */
    private static String[] blank(String text, int line) {
        String[] lines = text.split("\n", -1);
        int s = Math.min(line - 1, lines.length - 1);
        while (s > 0 && !startsElement(lines[s])) {
            s--;
        }
        if (!startsElement(lines[s])) {
            return null;
        }
        int e = s + 1;
        while (e < lines.length && !startsElement(lines[e]) && !lines[e].startsWith("###")) {
            e++;
        }
        String head = clip(lines[s]);
        for (int k = s; k < e; k++) {
            lines[k] = "";
        }
        return new String[] {String.join("\n", lines), head};
    }

    /** A path as typed: under `bazel run`, relative to the caller's directory (BUILD_WORKING_DIRECTORY). */
    private static Path typed(String path) {
        Path p = Paths.get(path);
        String cwd = System.getenv("BUILD_WORKING_DIRECTORY");
        return cwd == null || p.isAbsolute() ? p : Paths.get(cwd).resolve(p);
    }

    private static String clip(String s) {
        return s.length() > 300 ? s.substring(0, 300) : s;
    }
}
