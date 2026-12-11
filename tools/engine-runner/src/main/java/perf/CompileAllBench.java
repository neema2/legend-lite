package perf;

import com.google.devtools.build.runfiles.Runfiles;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The compile-all benchmark's JVM half (tools/compile-bench/README.md): one model parsed and compiled whole, every
 * function body, qualified property, constraint and default value type-checked, by legend-lite on the JVM or by
 * legend-engine, in a fresh JVM each. A measuring tool for a quiet machine, never a test.
 *
 * <pre>
 * bazel run //tools/engine-runner:compile_all_bench -- SIDE [--flavor common|pure|nodeep] [--model FILE] [--runs N]
 * </pre>
 *
 * SIDE is one of:
 * <ul>
 *   <li>{@code lite}: legend-lite's steps one by one ({@code PmcdParser.parseDocument}, {@code Compiler.compileModel},
 *       {@code Compiler.compileFailures}, the {@code model/check} and {@code model/elements} operations, directly and
 *       through {@code planner.Boundary}, the members the WebAssembly module and the native library run);</li>
 *   <li>{@code litecheck}: {@code planner.Boundary.modelCheck} alone, so run 1 is a true first call;</li>
 *   <li>{@code engine}: legend-engine's {@code PureGrammarParser.parseModel}, then {@code Compiler.compile};</li>
 *   <li>{@code audit-lite}, {@code audit-engine}: compile, and on an element's error blank that element (its lines
 *       kept, so later line numbers hold) and compile again, listing every element dropped and why.</li>
 * </ul>
 *
 * Every run reads a distinct text (the model and a comment naming the run), so nothing keyed by the text answers a
 * later run from a cache. Run 1 is the cold one; each run prints one {@code RESULT} line,
 * tools/compile-bench/summarize.py's input.
 */
public final class CompileAllBench {

    private CompileAllBench() {}

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            throw new IllegalArgumentException("usage: SIDE [--flavor common|pure|nodeep] [--model FILE] [--runs N]");
        }
        String side = args[0];
        // the common model, by the runfiles path the BUILD file passes (the other flavors are beside it)
        Path model = Path.of(Runfiles.preload().unmapped().rlocation(System.getProperty("compilebench.model")));
        int runs = 10;
        for (int i = 1; i < args.length; i++) {
            switch (args[i]) {
                case "--flavor" -> model = model.resolveSibling(switch (args[++i]) {
                    case "common" -> "model-2401.pure";
                    case "pure" -> "model-2401-pure.pure";
                    case "nodeep" -> "model-2401-nodeep.pure";
                    default -> throw new IllegalArgumentException("no flavor " + args[i]);
                });
                case "--model" -> model = Cwd.of(args[++i]);
                case "--runs" -> runs = Integer.parseInt(args[++i]);
                default -> throw new IllegalArgumentException("unknown argument " + args[i]);
            }
        }
        String text = Files.readString(model);
        System.out.println("MODEL " + model.getFileName() + " " + text.length() + " chars");
        if (side.startsWith("audit-")) {
            audit(side.substring("audit-".length()), text);
            return;
        }
        for (int r = 1; r <= runs; r++) {
            String run = text + "\n// run " + r + "\n";
            System.out.println(switch (side) {
                case "lite" -> lite(run, r);
                case "litecheck" -> liteCheck(run, r);
                case "engine" -> engine(run, r);
                default -> throw new IllegalArgumentException("no side " + side);
            });
        }
    }

    private static String lite(String text, int r) {
        long t0 = System.nanoTime();
        Object document = com.legend.parser.PmcdParser.parseDocument(text);
        long t1 = System.nanoTime();
        var context = com.legend.Compiler.compileModel(text);
        long t2 = System.nanoTime();
        List<RuntimeException> failures = com.legend.Compiler.compileFailures(text,
                com.legend.compiler.spec.edition.Edition.LITE);
        long t3 = System.nanoTime();
        String check = com.legend.server.LiteV1Planning.modelCheck(text);
        long t4 = System.nanoTime();
        String elements = elementsOrFailure(() -> com.legend.server.LiteV1Planning.modelElements(text));
        long t5 = System.nanoTime();
        String request = "{\"model\":" + quote(text) + "}";
        long t6 = System.nanoTime();
        String boundaryCheck = planner.Boundary.modelCheck(request);
        long t7 = System.nanoTime();
        String boundaryElements = elementsOrFailure(() -> planner.Boundary.modelElements(request));
        long t8 = System.nanoTime();
        if (r == 1) {
            System.out.println("lite: " + context.functionFqns().size() + " function names, " + failures.size()
                    + " errors, model/check " + check.length() + " chars, " + document.getClass().getSimpleName());
            failures.stream().limit(50).forEach(e -> System.out.println("  ERR " + oneLine(e.getMessage())));
            if (!boundaryCheck.equals("{\"errors\":[]}")) {
                System.out.println("  model/check answered " + clip(boundaryCheck));
            }
            if (boundaryElements.startsWith("THREW")) {
                System.out.println("  model/elements " + clip(boundaryElements));
            }
        }
        return String.format(Locale.ROOT, "RESULT lite run=%d parse_ms=%.1f elements_AtoF_ms=%.1f compile_all_ms=%.1f "
                        + "model_check_ms=%.1f model_elements_ms=%.1f boundary_check_ms=%.1f boundary_elements_ms=%.1f "
                        + "errors=%d elements_ok=%s",
                r, ms(t0, t1), ms(t1, t2), ms(t2, t3), ms(t3, t4), ms(t4, t5), ms(t6, t7), ms(t7, t8), failures.size(),
                !elements.startsWith("THREW") && !boundaryElements.startsWith("THREW"));
    }

    private static String liteCheck(String text, int r) {
        String request = "{\"model\":" + quote(text) + "}";
        long t0 = System.nanoTime();
        String check = planner.Boundary.modelCheck(request);
        long t1 = System.nanoTime();
        return String.format(Locale.ROOT, "RESULT litecheck run=%d boundary_check_ms=%.1f ok=%s", r, ms(t0, t1),
                check.equals("{\"errors\":[]}"));
    }

    private static String engine(String text, int r) {
        long t0 = System.nanoTime();
        var pmcd = org.finos.legend.engine.language.pure.grammar.from.PureGrammarParser.newInstance().parseModel(text);
        long t1 = System.nanoTime();
        String error = "";
        try {
            org.finos.legend.engine.language.pure.compiler.Compiler.compile(pmcd,
                    org.finos.legend.engine.shared.core.deployment.DeploymentMode.TEST, null);
        } catch (RuntimeException e) {
            error = oneLine(e.getMessage());
        }
        long t2 = System.nanoTime();
        if (r == 1) {
            System.out.println("engine: " + pmcd.getElements().size() + " elements" + (error.isEmpty() ? "" : ", ERR " + clip(error)));
        }
        return String.format(Locale.ROOT, "RESULT engine run=%d parse_ms=%.1f compile_ms=%.1f total_ms=%.1f ok=%s",
                r, ms(t0, t1), ms(t1, t2), ms(t0, t2), error.isEmpty());
    }

    /** Compile; on an element's error, blank that element and go again, listing each one dropped. */
    private static void audit(String side, String model) {
        String text = model;
        for (int round = 0; round < 1000; round++) {
            String message;
            int line;
            try {
                if (side.equals("engine")) {
                    var pmcd = org.finos.legend.engine.language.pure.grammar.from.PureGrammarParser.newInstance().parseModel(text);
                    org.finos.legend.engine.language.pure.compiler.Compiler.compile(pmcd,
                            org.finos.legend.engine.shared.core.deployment.DeploymentMode.TEST, null);
                    System.out.println("AUDIT engine: compiles after " + round + " dropped");
                    return;
                }
                if (!side.equals("lite")) {
                    throw new IllegalArgumentException("no audit side " + side);
                }
                List<RuntimeException> failures = com.legend.Compiler.compileFailures(text,
                        com.legend.compiler.spec.edition.Edition.LITE);
                if (failures.isEmpty()) {
                    System.out.println("AUDIT lite: compiles after " + round + " dropped");
                    return;
                }
                RuntimeException first = failures.get(0);
                // an element's error stops the compile there, alone; body errors come all at once, never dropped
                int at = first instanceof com.legend.parser.ParseException pe ? pe.line()
                        : first instanceof com.legend.error.LegendCompileException lce && lce.position() != null
                        ? lineOf(lce.position()) : -1;
                if (failures.size() > 1 || at < 1) {
                    failures.forEach(e -> System.out.println("BODY " + oneLine(e.getMessage())));
                    System.out.println("AUDIT lite: " + failures.size() + " body errors after " + round + " dropped");
                    return;
                }
                message = String.valueOf(first.getMessage());
                line = at;
            } catch (org.finos.legend.engine.shared.core.operational.errorManagement.EngineException e) {
                message = String.valueOf(e.getMessage());
                line = e.getSourceInformation() == null ? -1 : e.getSourceInformation().startLine;
            }
            String[] blanked = line < 1 ? null : blank(text, line);
            if (blanked == null) {
                System.out.println("AUDIT " + side + ": stuck at line " + line + ": " + oneLine(message));
                return;
            }
            System.out.println("DROP line " + line + " | " + blanked[1] + " | " + clip(oneLine(message)));
            text = blanked[0];
        }
        System.out.println("AUDIT " + side + ": stopped after 1000 dropped");
    }

    private static boolean startsElement(String l) {
        return l.startsWith("Class ") || l.startsWith("function ") || l.startsWith("Enum ") || l.startsWith("Profile ");
    }

    /** {@code [0]} the text with the element holding {@code line} (1-based) blanked, every line kept; {@code [1]} its
     *  first line. Null when no element holds it. */
    static String[] blank(String text, int line) {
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

    /** The line a position names: "[69:1]", "69:1", "line:69". */
    private static int lineOf(String position) {
        Matcher m = Pattern.compile("(\\d+)").matcher(position);
        return m.find() ? Integer.parseInt(m.group(1)) : -1;
    }

    private interface Answer {
        String get();
    }

    /** model/elements refuses a model whose protocol JSON nests deeper than lite's JSON reader allows: kept a value. */
    private static String elementsOrFailure(Answer answer) {
        try {
            return answer.get();
        } catch (RuntimeException e) {
            return "THREW " + e;
        }
    }

    private static String quote(String s) {
        StringBuilder b = new StringBuilder(s.length() + s.length() / 8).append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> b.append("\\\"");
                case '\\' -> b.append("\\\\");
                case '\n' -> b.append("\\n");
                case '\r' -> b.append("\\r");
                case '\t' -> b.append("\\t");
                default -> {
                    if (c < 0x20) {
                        b.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
                    } else {
                        b.append(c);
                    }
                }
            }
        }
        return b.append('"').toString();
    }

    private static String oneLine(String s) {
        return String.valueOf(s).replace('\n', ' ');
    }

    private static String clip(String s) {
        return s.length() > 300 ? s.substring(0, 300) : s;
    }

    private static double ms(long a, long b) {
        return (b - a) / 1e6;
    }
}
