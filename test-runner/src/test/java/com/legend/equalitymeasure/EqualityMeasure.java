// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0
package com.legend.equalitymeasure;

import com.legend.Compiler;
import com.legend.testdoor.ExecuteOptions;
import com.legend.testdoor.TestExecution;
import com.legend.TypedQuery;
import com.legend.compiler.element.ModelContext;
import com.legend.error.AssertFailed;
import com.legend.exec.SessionSource;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.model.ImportScope;
import com.legend.protocol.spec.LambdaFunction;
import com.legend.protocol.spec.ValueSpecification;
import com.legend.result.Output;
import com.legend.testbackend.StorelessRuntime;
import com.legend.testbackend.TestBackends;
import com.legend.testexec.NoEdgeRun;
import com.legend.testplan.PlanningOptions.JudgeMode;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * THE EQUALITY MEASUREMENT (step 6.0 of the edition program; tooling, never a test, never product code): every body of
 * {@code bodies.tsv} (tools/equality-measure/collect.py) run as written and rewritten to its plain comparison, under
 * the host judge and the database judge, on every database the platform runs in-process (the test backends'
 * {@code TestBackends.inProcess()}), each outcome one row of {@code results.tsv}:
 * PASS, FAIL (an assert failed), UNJUDGED (the database judge declined), REFUSED (a compile or planning refusal),
 * ERROR (anything else), TIMEOUT. Then the product probes ({@code probes.tsv}): each expression's answer per database.
 *
 * <p>Args: {@code <bodies.tsv> <out dir> [<id regex>]}.
 */
public final class EqualityMeasure {

    /** The test backends measured: the in-process ones, in their order (the first takes the census); or those
     *  {@code -Dmeasure.backends} names by their lane names, comma-separated ({@code postgres}: a database lane's
     *  run, whose result the lane keeps -- the pin holds the in-process ones alone). A backend declares its own
     *  storeless runtime ({@code TestBackend.withStorelessRuntime}: a server's with the coordinates of the server
     *  this JVM starts), so the value matrix runs on any of them; the store matrix's rows are loaded the in-process
     *  way, so it runs on those alone. */
    private static final List<com.legend.testbackend.TestBackend> BACKENDS = backends();
    /** The databases asked: those named in {@code EQUALITY_DATABASES} (a comma-separated list) -- the inner loop of
     *  a step being written (the user, 2026-11-28: "just do quick iteration on duckdb only then we can add more
     *  backends") -- or, where none is named (the pin test), every one but SQLite, which is out of the equality
     *  work (the user, 2026-11-29: "we can skip sqllite for this whole thing"; its PCT lane still runs). */
    private static final List<DatabaseType> DATABASES = BACKENDS.stream()
            .map(com.legend.testbackend.TestBackend::type)
            .filter(t -> System.getenv("EQUALITY_DATABASES") == null ? !t.name().equals("SQLite")
                    : List.of(System.getenv("EQUALITY_DATABASES").split(",")).contains(t.name())).toList();

    private static List<com.legend.testbackend.TestBackend> backends() {
        String named = System.getProperty("measure.backends");
        return named == null ? TestBackends.inProcess()
                : java.util.Arrays.stream(named.split(",")).map(n -> TestBackends.named(n.strip())).toList();
    }
    private static final String NAMES = String.join("|", DATABASES.stream().map(DatabaseType::name).toList());
    private static final List<JudgeMode> JUDGES = List.of(JudgeMode.HOST, JudgeMode.DATABASE);
    private static final Pattern RUNTIME = Pattern.compile("(?m)^\\s*Runtime\\s+([\\w:]+)");
    private static final Pattern ONE_DATABASE = Pattern.compile("specification:\\s*(" + NAMES + ")\\s*\\{");
    /** One run's limit: the same for a run by hand and for the pin's (a limit that differed would pin a run one of
     *  them calls a timeout), and far below the pin test's own time. */
    private static final long TIMEOUT_SECONDS = Long.getLong("measure.timeout", 120);

    private EqualityMeasure() {
    }

    private record Body(String id, String status, List<String> imports, String model, String asWritten,
            String rewritten) {
    }

    private record Outcome(String kind, String detail) {
    }

    public static void main(String[] args) throws Exception {
        if (args.length >= 2 && args[0].equals("--positions")) {
            positions(Path.of(args[1]), workspaceFile("positions-model.txt"),
                    workspaceFile("positions-store-model.txt"), args.length > 2 ? Pattern.compile(args[2]) : null);
            System.exit(0);
        }
        if (args.length >= 2 && args[0].equals("--report")) {
            // the report of a run already made: its positions.tsv and positions-store.tsv read again
            PositionReport.write(Path.of(args[1]));
            System.exit(0);
        }
        if (args.length >= 2 && args[0].equals("--sql")) {
            // the product's SQL for one body over the position matrix's model, per database: probe, don't guess
            for (DatabaseType db : DATABASES) {
                String sql;
                try {
                    sql = typed(Compiler.compileModel(StorelessRuntime.with(
                            Files.readString(workspaceFile("positions-model.txt"), StandardCharsets.UTF_8), db)),
                            args[1], List.of())
                            .plan(StorelessRuntime.RUNTIME).sql();
                } catch (RuntimeException e) {
                    sql = e.getClass().getSimpleName() + ": " + e.getMessage();
                }
                System.out.println("@@ " + db.name() + "\n" + sql + "\n");
            }
            System.exit(0);
        }
        if (args.length >= 2 && (args[0].equals("--run") || args[0].equals("--store-run"))) {
            // one body's answer per database, over the position matrix's model (--run) or its store model
            // (--store-run): probe, don't guess
            boolean store = args[0].equals("--store-run");
            String text = Files.readString(workspaceFile(store ? "positions-store-model.txt" : "positions-model.txt"),
                    StandardCharsets.UTF_8);
            for (DatabaseType db : DATABASES) {
                Outcome o;
                try {
                    ModelContext ctx = Compiler.compileModel(store ? text.replace("%s", db.name())
                            : StorelessRuntime.with(text, db));
                    o = answer(ctx, args[1], db, store ? "t::RT" : StorelessRuntime.RUNTIME);
                } catch (RuntimeException e) {
                    o = new Outcome("MODEL", e.getClass().getSimpleName() + ": " + e.getMessage());
                }
                System.out.println("@@ " + db.name() + " " + o.kind() + " " + o.detail());
            }
            System.exit(0);
        }
        if (args.length >= 2 && args[0].equals("--assert-run")) {
            // one test body's outcome under each checker, per database: probe, don't guess
            String text = Files.readString(workspaceFile("positions-model.txt"), StandardCharsets.UTF_8);
            for (DatabaseType db : DATABASES) {
                for (JudgeMode judge : JUDGES) {
                    Outcome o;
                    try {
                        o = run(Compiler.compileModel(StorelessRuntime.with(text, db)), args[1], List.of(),
                                StorelessRuntime.RUNTIME, db, judge);
                    } catch (RuntimeException e) {
                        o = new Outcome("MODEL", e.getClass().getSimpleName() + ": " + e.getMessage());
                    }
                    System.out.println("@@ " + db.name() + " " + judge.name() + " " + o.kind() + " " + o.detail());
                }
            }
            System.exit(0);
        }
        if (args.length >= 2 && args[0].equals("--store-assert-run")) {
            // one test body over the store matrix's model (class t::R on table R), under each checker, per database
            String text = Files.readString(workspaceFile("positions-store-model.txt"), StandardCharsets.UTF_8);
            for (DatabaseType db : DATABASES) {
                for (JudgeMode judge : JUDGES) {
                    Outcome o;
                    try {
                        o = run(Compiler.compileModel(text.replace("%s", db.name())), args[1], List.of(), "t::RT", db,
                                judge);
                    } catch (RuntimeException e) {
                        o = new Outcome("MODEL", e.getClass().getSimpleName() + ": " + e.getMessage());
                    }
                    System.out.println("@@ " + db.name() + " " + judge.name() + " " + o.kind() + " " + o.detail());
                }
            }
            System.exit(0);
        }
        if (args.length >= 2 && args[0].equals("--store-sql")) {
            // the product's SQL for one body over the store matrix's model (class t::R on table R), per database
            String text = Files.readString(workspaceFile("positions-store-model.txt"), StandardCharsets.UTF_8);
            for (DatabaseType db : DATABASES) {
                String sql;
                try {
                    sql = typed(Compiler.compileModel(text.replace("%s", db.name())), args[1], List.of())
                            .plan("t::RT").sql();
                } catch (RuntimeException e) {
                    sql = e.getClass().getSimpleName() + ": " + e.getMessage();
                }
                System.out.println("@@ " + db.name() + "\n" + sql + "\n");
            }
            System.exit(0);
        }
        if (args.length >= 2 && args[0].equals("--assert-sql")) {
            // a test body's statements under the database judge, per database (its test plan's SQL texts, in the
            // plan's order): what an assert sends, to read beside --sql's product statement
            for (DatabaseType db : DATABASES) {
                String sent;
                try {
                    TypedQuery typed = typed(Compiler.compileModel(StorelessRuntime.with(
                            Files.readString(workspaceFile("positions-model.txt"), StandardCharsets.UTF_8), db)),
                            args[1], List.of());
                    String json = com.legend.testexecutionplan.TestPlanJson.write(TestExecution.planBody(typed,
                            StorelessRuntime.RUNTIME, ExecuteOptions.NONE.withJudgeMode(JudgeMode.DATABASE)));
                    StringBuilder b = new StringBuilder();
                    // (possessive: a statement of a hundred thousand characters overflowed the backtracking form)
                    Matcher m = Pattern.compile("\"(?:sql|statement)\"\\s*:\\s*\"((?:[^\"\\\\]++|\\\\.)*+)\"").matcher(json);
                    while (m.find()) {
                        b.append(unesc(m.group(1))).append("\n--\n");
                    }
                    sent = b.isEmpty() ? "(no statement) " + json : b.toString();
                } catch (RuntimeException e) {
                    sent = e.getClass().getSimpleName() + ": " + e.getMessage();
                }
                System.out.println("@@ " + db.name() + "\n" + sent + "\n");
            }
            System.exit(0);
        }
        Path in = Path.of(args[0]);
        Path out = Path.of(args[1]);
        Pattern only = args.length > 2 ? Pattern.compile(args[2]) : null;
        Files.createDirectories(out);
        List<Body> bodies = read(in);
        ExecutorService[] pool = {Executors.newSingleThreadExecutor(daemon())};
        Map<String, Object> contexts = new HashMap<>();
        long t0 = System.nanoTime();
        int done = 0;
        try (PrintWriter w = new PrintWriter(Files.newBufferedWriter(out.resolve("results.tsv"), StandardCharsets.UTF_8));
                PrintWriter census = new PrintWriter(Files.newBufferedWriter(out.resolve("census.tsv"),
                        StandardCharsets.UTF_8))) {
            w.println("id\tdatabase\tform\tjudge\toutcome\tdetail");
            census.println("id\tform\tcall\ttypes");
            for (Body b : bodies) {
                if (only != null && !only.matcher(b.id()).find()) {
                    continue;
                }
                if (!b.status().equals("rewritten") && !b.status().equals("unchanged")) {
                    continue;
                }
                for (DatabaseType db : DATABASES) {
                    String model = modelOn(b.model(), db);
                    String runtime = runtimeOf(b.model(), model);
                    Matcher only1 = ONE_DATABASE.matcher(b.model());
                    boolean skipped = only1.find() && !only1.group(1).equalsIgnoreCase(db.name());
                    Object ctx = skipped ? new Outcome("SKIPPED", "the model's connection is " + only1.group(1) + "'s")
                            : contexts.computeIfAbsent(model, m -> {
                        try {
                            return Compiler.compileModel(m);
                        } catch (Throwable t) {
                            return outcomeOf(t, "REFUSED");
                        }
                    });
                    for (String form : List.of("written", "rewritten")) {
                        String body = form.equals("written") ? b.asWritten() : b.rewritten();
                        if (db == DATABASES.get(0) && ctx instanceof ModelContext mc) {
                            Outcome typedSides = timed(pool, () -> {
                                StringBuilder sb = new StringBuilder();
                                for (com.legend.compiler.spec.typed.TypedSpec s : typed(mc, body, b.imports()).body()) {
                                    comparisons(s, sides -> census.println(b.id() + "\t" + form + "\t" + sides));
                                }
                                return new Outcome("OK", "");
                            });
                            if (!typedSides.kind().equals("OK")) {
                                census.println(b.id() + "\t" + form + "\t(untyped)\t" + typedSides.kind());
                            }
                        }
                        for (JudgeMode judge : JUDGES) {
                            Outcome o;
                            if (ctx instanceof Outcome refused) {
                                o = new Outcome(refused.kind(), refused.kind().equals("SKIPPED") ? refused.detail()
                                        : "model: " + refused.detail());
                            } else if (form.equals("rewritten") && b.status().equals("unchanged")) {
                                o = new Outcome("SAME", "unchanged body");
                            } else {
                                o = timed(pool, () -> run((ModelContext) ctx, body, b.imports(), runtime, db, judge));
                            }
                            w.println(String.join("\t", b.id(), db.name(), form, judge.name(), o.kind(),
                                    clean(o.detail())));
                        }
                    }
                }
                w.flush();
                if (++done % 50 == 0) {
                    System.err.printf("%d bodies, %.0f s%n", done, (System.nanoTime() - t0) / 1e9);
                }
            }
        }
        probes(out, pool);
        pool[0].shutdownNow();
        System.err.printf("done: %d bodies in %.0f s%n", done, (System.nanoTime() - t0) / 1e9);
        System.exit(0);
    }

    /** The product's own answers to the expressions of the brief's 4e, as the last statement of a body (the test
     *  planner plans a statement with no assert as a product query), per database. */
    private static void probes(Path out, ExecutorService[] pool) throws IOException {
        String model = "###Pure\nEnum t::E { A, B }\nClass t::P { n: Number[1]; d: Date[1]; }\n";
        List<String> exprs = List.of(
                "[1, 2]->contains(1.0)",
                "1.0->in([1, 2])",
                "['A', 'B']->indexOf(t::E.A)",
                "['A', 'B']->contains(t::E.A)",
                "[] == [1, 2]->filter(x | $x > 5)",
                "[1, 2]->filter(x | $x > 5) == []",
                "[1, 2] == [1.0, 2.0]",
                "[1.0D, 'a'] == [1.00D, 'a']",
                "1.0D == 1.00D",
                "pair(1, 1D) == pair(1, 1)",
                "%2020-01-01 == %2020-01-01T00:00:00",
                "[%2020-01-01] == [%2020-01-01T00:00:00]",
                "[%2020-01-01, 'a'] == [%2020-01-01T00:00:00, 'a']",
                "[%2020-01-01, %2021-01-01]->contains(%2020-01-01T00:00:00)",
                "%2020-01-01T10:00:00.000 == %2020-01-01T10:00:00",
                "1 == 1.0",
                "[1, 'a'] == [1.0, 'a']",
                "[1, 2.0]->max() == 2",
                // the same pairs with one side typed only at run time (Any): past the strict rule's compile check
                "[1, 2]->cast(@Any)->contains(1.0)",
                "1.0->cast(@Any)->in([1, 2]->cast(@Any))",
                "['A', 'B']->cast(@Any)->indexOf(t::E.A)",
                "['A', 'B']->cast(@Any)->contains(t::E.A)",
                "[1, 2]->cast(@Any) == [1.0, 2.0]->cast(@Any)",
                "1->cast(@Any) == 1.0->cast(@Any)",
                "%2020-01-01->cast(@Any) == %2020-01-01T00:00:00->cast(@Any)",
                "[%2020-01-01, %2021-01-01]->cast(@Any)->contains(%2020-01-01T00:00:00)",
                "[1, 2]->cast(@Number)->contains(1.0)",
                "%2020-01-01->cast(@Date) == %2020-01-01T00:00:00->cast(@Date)");
        try (PrintWriter w = new PrintWriter(Files.newBufferedWriter(out.resolve("probes.tsv"), StandardCharsets.UTF_8))) {
            w.println("expression\tdatabase\toutcome\tanswer");
            for (String e : exprs) {
                for (DatabaseType db : DATABASES) {
                    String m = StorelessRuntime.with(model, db);
                    StringWriter answer = new StringWriter();
                    Outcome o = timed(pool, () -> {
                        ModelContext ctx = Compiler.compileModel(m);
                        TypedQuery typed = typed(ctx, "{|" + e + "}", List.of());
                        TestExecution.runProgram(typed, StorelessRuntime.RUNTIME,
                                sessions(db, StorelessRuntime.RUNTIME), null, NoEdgeRun.NONE,
                                ExecuteOptions.NONE.withJudgeMode(JudgeMode.HOST), new Output.JsonRows(answer));
                        return new Outcome("ANSWER", answer.toString());
                    });
                    w.println(String.join("\t", e, db.name(), o.kind(), clean(o.detail())));
                }
            }
        }
    }

    /** One place a comparison can stand: the body it makes of the two sides' texts; whether the body answers the
     *  comparison's negation; whether the body is an assert (its outcome a verdict, under each judge). */
    private record Position(String id, boolean negated, boolean asserted,
            java.util.function.BinaryOperator<String> body) {
    }

    /** One comparison: its name, the answer the equality rule gives it ({@code T}, {@code F}; {@code N}: never
     *  true -- a compile error where the two types are written, false where they are known only when the query
     *  runs; {@code ?}: not plain from the rule, for the user; {@code F;generic=R}: false, and a compile error inside
     *  a function over one type variable, whose call gives it two types -- AGENTS.md, "Inside a function whose
     *  types the caller gives"), and its two sides, as Pure text. */
    private record Sides(String id, String expected, String left, String right) {
    }

    /** One KIND of value the grid asks ({@link #grid}): two writings of one value ({@code a}, {@code same}: equal,
     *  though written apart where the kind allows), and another value ({@code other}); {@code same} null where the
     *  kind has no second writing of one value (an object with no key is itself alone). */
    private record Kind(String name, String a, @com.legend.base.Nullable String same, String other) {
    }

    /** One CONTAINER the grid holds a value in: its name, whether what it builds is one value (so the other
     *  comparing functions are asked too), and the expression over a value's text. */
    private record Holder(String name, boolean single, java.util.function.UnaryOperator<String> of) {
    }

    private static final List<Kind> KINDS = List.of(
            new Kind("Integer", "1", "1", "2"),
            new Kind("Decimal", "1.0D", "1.00D", "1.5D"),
            new Kind("Float", "1.5", "1.5", "2.5"),
            new Kind("String", "'a'", "'a'", "'b'"),
            new Kind("Boolean", "true", "true", "false"),
            new Kind("enum", "t::E.A", "t::E.A", "t::E.B"),
            new Kind("day", "%2020-01-01", "%2020-01-01", "%2020-01-02"),
            new Kind("date-time", "%2020-01-01T10:00:00.000", "%2020-01-01T10:00:00", "%2020-01-01T10:00:01"),
            new Kind("year", "%2020", "%2020", "%2021"),
            new Kind("keyed object", "^t::Q(id=1, amt=1.0D, note='x')", "^t::Q(id=1, amt=1.00D, note='y')",
                    "^t::Q(id=2, amt=1.0D)"),
            new Kind("object with no key", "^t::K(id=1)", null, "^t::K(id=1)"),
            new Kind("child under its parent's type", "^t::Q2(id=1, extra='x')->cast(@t::Q)",
                    "^t::Q2(id=1, extra='y')->cast(@t::Q)", "^t::Q(id=1)"),
            new Kind("Pair", "pair(1, 1.0D)", "pair(1, 1.00D)", "pair(1, 1.5D)"),
            new Kind("object keyed by an object", "^t::N(q=^t::Q(id=1, amt=1.0D, note='x'), tag='t', note='a')",
                    "^t::N(q=^t::Q(id=1, amt=1.00D, note='y'), tag='t', note='b')",
                    "^t::N(q=^t::Q(id=2), tag='t')"),
            new Kind("object keyed by a date-time", "^t::D(on=%2020-01-01T10:00:00.000, note='a')",
                    "^t::D(on=%2020-01-01T10:00:00, note='b')", "^t::D(on=%2020-01-01T10:00:01)"),
            // (2026-11-28: a key that is itself a list, in every container -- asked alone until now, "objects: a
            // key of many values")
            new Kind("object keyed by a list", "^t::M(ids=[1, 2], note='a')", "^t::M(ids=[1, 2], note='b')",
                    "^t::M(ids=[2, 1])"));

    private static final List<Holder> HOLDERS = List.of(
            new Holder("a Pair's first", true, v -> "pair(" + v + ", 'k')"),
            new Holder("a Pair's second", true, v -> "pair('k', " + v + ")"),
            new Holder("a Pair in a Pair", true, v -> "pair(pair('j', " + v + "), 'k')"),
            new Holder("a map's value", true, v -> "newMap([pair('k', " + v + ")])"),
            new Holder("a map's key", true, v -> "newMap([pair(" + v + ", 'k')])"),
            new Holder("a list in a list", true, v -> "list([" + v + ", " + v + "])"),
            new Holder("a computed list", false, v -> "[" + v + ", " + v + "]->filter(e | true)"),
            new Holder("a computed list of Pairs", false, v -> "[pair(" + v + ", 'k'), pair(" + v
                    + ", 'j')]->filter(e | true)"),
            // CONTAINERS IN CONTAINERS (2026-11-28, before the whole-side forms are deleted; the user: "beef up
            // grid for all container stuff"): until these rows a value was asked one container deep, and two deep
            // only as a Pair in a Pair and a list in a list
            new Holder("a list in a list in a list", true, v -> "list([list([" + v + ", " + v + "])])"),
            new Holder("a list in a Pair", true, v -> "pair(list([" + v + ", " + v + "]), 'k')"),
            new Holder("a list as a map's value", true, v -> "newMap([pair('k', list([" + v + ", " + v + "]))])"),
            new Holder("a Pair as a map's value", true, v -> "newMap([pair('k', pair('j', " + v + "))])"),
            new Holder("a map in a map", true, v -> "newMap([pair('k', newMap([pair('j', " + v + ")]))])"),
            new Holder("a map in a Pair", true, v -> "pair(newMap([pair('j', " + v + ")]), 'k')"),
            new Holder("a written list", false, v -> "[" + v + ", " + v + "]"),
            new Holder("a computed list of lists", false, v -> "[list([" + v + "]), list([" + v + ", " + v
                    + "])]->filter(e | true)"),
            new Holder("a computed list of maps", false, v -> "[newMap([pair('k', " + v + ")]), newMap([pair('j', "
                    + v + ")])]->filter(e | true)"),
            new Holder("a mixed list", false, v -> "[" + v + ", 'zz', 7]->filter(e | true)"),
            new Holder("a list typed Any", false, v -> "[" + v + ", " + v + "]->cast(@Any)"));

    /** How a single value reaches the comparison ({@link #types}): its name and the expression over the value as
     *  written. {@code typedAs}: the type the source declares it, where that is filled in only when the query runs
     *  ({@code Number}, {@code Date}, {@code Any}); null where the value keeps its own type. */
    private record Source(String name, @com.legend.base.Nullable String typedAs,
            java.util.function.UnaryOperator<String> of) {
    }

    private static final List<Source> SOURCES = List.of(
            new Source("written", null, v -> v),
            new Source("computed", null, v -> "[" + v + "]->filter(z | true)->toOne()"),
            new Source("as Number", "Number", v -> v + "->cast(@Number)"),
            new Source("as Date", "Date", v -> v + "->cast(@Date)"),
            new Source("as Any", "Any", v -> v + "->cast(@Any)"));

    private static final java.util.Set<String> NUMBERS = java.util.Set.of("Integer", "Decimal", "Float");
    private static final java.util.Set<String> DATES = java.util.Set.of("day", "date-time", "year");

    /**
     * EVERY KIND OF SINGLE VALUE AGAINST EVERY KIND (step 6B part 2; the user, 2026-11-28: "Like even just for every
     * single-valued type/primitive not even in containers ... in product and judges and for every compare? Like is
     * that even guaranteed clean right now?" -- it was not: the single-valued rows were picked by hand). The nine
     * plain kinds of {@link #KINDS}, each ordered pair of them, from each {@link #SOURCES source}, with the answer
     * the rule gives:
     * <ul>
     *   <li>one kind: two writings of one value are equal, two values are not;</li>
     *   <li>a whole number and a Decimal: by their value;</li>
     *   <li>a year against a day or a date-time: never equal, an answer (a year is typed the abstract Date);</li>
     *   <li>any other two kinds: a compile error where the two types are written, false where a type is known
     *       only when the query runs ({@code N}); typed {@code Number}, {@code Date} or {@code Any}: false, and a
     *       compile error inside a function over one type variable.</li>
     * </ul>
     * Then ORDERING, as comparisons of an ordering's answer with a written Boolean, so every place asks it: for each
     * kind that has an order, {@code <}, {@code <=}, {@code >}, {@code >=} of a smaller and a larger value and of
     * two writings of one; a whole number against a Decimal by value; any other two kinds a compile error in every
     * place ({@code C}).
     */
    private static void types(List<Sides> out) {
        List<Kind> plain = KINDS.subList(0, 9);
        for (Source source : SOURCES) {
            for (Kind l : plain) {
                for (Kind r : plain) {
                    if (source.typedAs() != null && !(holds(source.typedAs(), l) && holds(source.typedAs(), r))) {
                        continue;
                    }
                    String name = "types: " + l.name() + " and " + r.name() + ", " + source.name();
                    boolean one = l.name().equals(r.name());
                    boolean exact = !one && !l.name().equals("Float") && !r.name().equals("Float")
                            && NUMBERS.contains(l.name()) && NUMBERS.contains(r.name());
                    boolean partial = !one && DATES.contains(l.name()) && DATES.contains(r.name())
                            && (l.name().equals("year") || r.name().equals("year"));
                    if (one || exact) {
                        // (a whole number against a Decimal: 1 and 1.0D are one value, 1 and 1.5D two)
                        String same = one ? java.util.Objects.requireNonNull(r.same()) : r.a();
                        out.add(new Sides(name + ", the same", "T", source.of().apply(l.a()),
                                source.of().apply(same)));
                        out.add(new Sides(name + ", another", "F", source.of().apply(l.a()),
                                source.of().apply(r.other())));
                    } else {
                        // (two kinds under Any are still a compile error inside a function over one type variable
                        // -- to become "compared when the query runs", the user's ruling of 2026-11-28, not built;
                        // under Number or Date the function's type variable is that one type, and the answer false)
                        // (a year against a kind that is no date: the year is typed the abstract Date, a family
                        // the other kind is not of -- a compile error, as a day against that kind is; the user,
                        // 2026-11-28: "For lite/product, the earlier issues caught the better I think")
                        out.add(new Sides(name, partial ? "F" : source.typedAs() == null ? "N"
                                : "F",
                                source.of().apply(l.a()), source.of().apply(r.a())));
                    }
                }
            }
        }
        // THE TWO SIDES ARRIVING DIFFERENT WAYS (2026-11-28, the clean equality's step 1 opens with the grid: until
        // these rows both sides of every comparison above came the same way). One side written, the other from
        // each other source that holds its kind, in both orders -- so a side typed Number or Date also meets every
        // kind outside its family. Two kinds: a compile error where both types are known (N; a number literal
        // against a computed number of the other family reads as that family or is refused), and false where one
        // side's type is known only when the query runs (F: an upcast the query writes is compared by what it
        // holds, the user's ruling of 2026-11-28, "false ... wherever it is written").
        for (Source source : SOURCES.subList(1, SOURCES.size())) {
            for (Kind typed : plain) {
                if (source.typedAs() != null && !holds(source.typedAs(), typed)) {
                    continue;
                }
                for (Kind written : plain) {
                    boolean one = typed.name().equals(written.name());
                    boolean exact = !one && !typed.name().equals("Float") && !written.name().equals("Float")
                            && NUMBERS.contains(typed.name()) && NUMBERS.contains(written.name());
                    boolean partial = !one && DATES.contains(typed.name()) && DATES.contains(written.name())
                            && (typed.name().equals("year") || written.name().equals("year"));
                    for (boolean typedFirst : new boolean[] {true, false}) {
                        String name = "sources: " + (typedFirst ? typed.name() + " " + source.name() + " and "
                                + written.name() + " written" : written.name() + " written and " + typed.name()
                                + " " + source.name());
                        String t = source.of().apply(typed.a());
                        if (one || exact) {
                            String same = one ? java.util.Objects.requireNonNull(written.same()) : written.a();
                            out.add(new Sides(name + ", the same", "T", typedFirst ? t : same, typedFirst ? same : t));
                            out.add(new Sides(name + ", another", "F", typedFirst ? t : written.other(),
                                    typedFirst ? written.other() : t));
                        } else {
                            // (a whole-number literal against a computed Float, a literal with a point
                            // against a computed Decimal: the literal reads as the other side's type, exactly,
                            // so the two are compared and differ -- the literal rule, AGENTS.md)
                            boolean read = source.typedAs() == null && (written.name().equals("Integer")
                                    && typed.name().equals("Float") || written.name().equals("Float")
                                    && typed.name().equals("Decimal"));
                            // (a side typed Number or Date against a kind outside that family: two types
                            // that can never be equal, a compile error however the side came by its type)
                            boolean outside = source.typedAs() != null && !source.typedAs().equals("Any")
                                    && !holds(source.typedAs(), written);
                            // (read: false where the literal stands against the value; through a let or a
                            // lambda's element it is a value of its own type and the two are a compile error -- two
                            // right answers by place, which one expected answer cannot say: "?")
                            out.add(new Sides(name, read ? "?" : !outside && (partial || source.typedAs() != null)
                                    ? "F" : "N",
                                    typedFirst ? t : written.a(),
                                    typedFirst ? written.a() : t));
                        }
                    }
                }
            }
        }
        // ordering: the smaller, a second writing of it, the larger
        List<Kind> ordered = List.of(new Kind("Integer", "1", "1", "2"), new Kind("Decimal", "1.0D", "1.00D", "1.5D"),
                new Kind("Float", "1.5", "1.5", "2.5"), new Kind("String", "'a'", "'a'", "'b'"),
                new Kind("Boolean", "false", "false", "true"), new Kind("day", "%2020-01-01", "%2020-01-01",
                        "%2020-01-02"),
                new Kind("date-time", "%2020-01-01T10:00:00.000", "%2020-01-01T10:00:00", "%2020-01-01T10:00:01"));
        for (Kind k : ordered) {
            String name = "order: " + k.name() + ", ";
            String lo = k.a();
            String same = java.util.Objects.requireNonNull(k.same());
            String hi = k.other();
            out.add(new Sides(name + "smaller < larger", "T", "(" + lo + " < " + hi + ")", "true"));
            out.add(new Sides(name + "larger < smaller", "F", "(" + hi + " < " + lo + ")", "true"));
            out.add(new Sides(name + "one value < itself", "F", "(" + lo + " < " + same + ")", "true"));
            out.add(new Sides(name + "one value <= itself", "T", "(" + lo + " <= " + same + ")", "true"));
            out.add(new Sides(name + "larger > smaller", "T", "(" + hi + " > " + lo + ")", "true"));
            out.add(new Sides(name + "smaller >= larger", "F", "(" + lo + " >= " + hi + ")", "true"));
            out.add(new Sides(name + "the larger is the max", "T", "[" + lo + ", " + hi + "]->max() == " + hi,
                    "true"));
            out.add(new Sides(name + "sorted, the smaller first", "T", "[" + hi + ", " + lo + "]->sort()->at(0) == "
                    + lo, "true"));
            out.add(new Sides(name + "the smaller is the min", "T", "[" + hi + ", " + lo + "]->min() == " + lo,
                    "true"));
            // PHASE 1 of the plan of 2026-11-29 (the record's B4): the ordering functions the matrix never asked,
            // and the law that two EQUAL values never order apart (one value in two writings: neither is before
            // the other, each is at most and at least the other, their comparison is zero)
            out.add(new Sides(name + "compare, smaller against larger, is negative", "T", "(" + lo + "->compare(" + hi
                    + ") < 0)", "true"));
            out.add(new Sides(name + "compare, larger against smaller, is positive", "T", "(" + hi + "->compare(" + lo
                    + ") > 0)", "true"));
            out.add(new Sides(name + "compare of one value in two writings is zero", "T", "(" + lo + "->compare("
                    + same + ") == 0)", "true"));
            out.add(new Sides(name + "one value >= itself in another writing", "T", "(" + lo + " >= " + same + ")",
                    "true"));
            out.add(new Sides(name + "one value > itself in another writing", "F", "(" + lo + " > " + same + ")",
                    "true"));
            out.add(new Sides(name + "the larger is the greatest", "T", "greatest([" + lo + ", " + hi + "]) == " + hi,
                    "true"));
            out.add(new Sides(name + "the smaller is the least", "T", "least([" + hi + ", " + lo + "]) == " + lo,
                    "true"));
            out.add(new Sides(name + "sorted descending, the larger first", "T", "[" + lo + ", " + hi
                    + "]->sort({a, b | $b->compare($a)})->at(0) == " + hi, "true"));
            out.add(new Sides(name + "sortBy, the smaller first", "T", "[" + hi + ", " + lo
                    + "]->sortBy(x | $x)->at(0) == " + lo, "true"));
        }
        // (an Integer and a Decimal of one value are equal, so they never order apart; either orders against a
        // larger one of the other type by value)
        out.add(new Sides("order: Integer and Decimal of one value, at most each other", "T",
                "((1 <= 1.0D) && (1.0D <= 1))", "true"));
        out.add(new Sides("order: Integer and Decimal of one value, neither before the other", "F",
                "((1 < 1.0D) || (1.0D < 1))", "true"));
        out.add(new Sides("order: Integer and Decimal of one value, compare is zero", "T", "(1->compare(1.0D) == 0)",
                "true"));
        out.add(new Sides("order: the max of an Integer and a larger Decimal", "T", "[1, 1.5D]->max() == 1.5D",
                "true"));
        for (int i = 0; i < ordered.size(); i++) {
            for (int j = 0; j < ordered.size(); j++) {
                if (i == j) {
                    continue;
                }
                Kind l = ordered.get(i);
                Kind r = ordered.get(j);
                boolean exact = !l.name().equals("Float") && !r.name().equals("Float")
                        && NUMBERS.contains(l.name()) && NUMBERS.contains(r.name());
                // (a whole number against a Decimal by value: 1 < 1.5D; any other two kinds have no order)
                out.add(new Sides("order: " + l.name() + " < " + r.name(), exact ? "T" : "C",
                        "(" + l.a() + " < " + r.other() + ")", "true"));
            }
        }
    }

    /**
     * OBJECTS, ONE VALUE EACH (step 6B part 2; the user, 2026-11-28: "Do we have similar thing for objects and
     * tables too in fast version? Should we build that up more"): every kind of object of {@link #KINDS} by itself
     * -- two writings of one, and another -- so the other comparing functions and the asserts are asked of each;
     * a key that holds many values; an object that is itself, read twice through a let; {@code eq}, which is
     * identity whatever keys a class declares; and, for every kind of value, a side that holds NO value: two empty
     * sides are equal, an empty side and a value are not.
     */
    private static void objects(List<Sides> out) {
        for (Kind k : KINDS.subList(9, KINDS.size())) {
            if (k.same() != null) {
                out.add(new Sides("objects: " + k.name() + ", the same", "T", k.a(), k.same()));
            }
            out.add(new Sides("objects: " + k.name() + ", another", "F", k.a(), k.other()));
        }
        out.add(new Sides("objects: a key of many values, the same", "T", "^t::M(ids=[1, 2], note='a')",
                "^t::M(ids=[1, 2], note='b')"));
        out.add(new Sides("objects: a key of many values, another order", "F", "^t::M(ids=[1, 2])",
                "^t::M(ids=[2, 1])"));
        out.add(new Sides("objects: a key of many values, one more", "F", "^t::M(ids=[1, 2])", "^t::M(ids=[1, 2, 3])"));
        out.add(new Sides("objects: eq of two keyed objects written alike", "F",
                "eq(^t::Q(id=1), ^t::Q(id=1))", "true"));
        out.add(new Sides("objects: eq of two whole numbers", "T", "eq(1, 1)", "true"));
        // (false: eq is the same TYPE and the same value -- the user's ruling of 2026-11-29, "Yes to all decision";
        // it answered true until then, and this row expected it)
        out.add(new Sides("objects: eq of a whole number and a Decimal", "F", "eq(1, 1.0D)", "true"));
        out.add(new Sides("objects: eq of two Strings that differ", "F", "eq('a', 'b')", "true"));
    }

    /** Each kind with no value on a side: two empty sides are equal, an empty side and a value are not (the empty-side
     *  rule). After the single-valued rows: nothing is in a list, an empty needle included, so {@code in} and {@code
     *  contains} are not asked of them. */
    private static void empties(List<Sides> out) {
        for (Kind k : KINDS) {
            String none = "[" + k.a() + "]->filter(z | false)->first()";
            out.add(new Sides("empty: " + k.name() + ", two sides with no value", "T", none, none));
            out.add(new Sides("empty: " + k.name() + ", no value and a value", "F", none,
                    "[" + k.a() + "]->filter(z | true)->first()"));
        }
        // EMPTY CONTAINERS: a List or a map that holds nothing, and a computed list of no object, map or Pair
        String noInts = "list([]->cast(@Integer))";
        String noEntries = "newMap([]->cast(@Pair<String, Integer>))";
        out.add(new Sides("empty: two Lists that hold nothing", "T", noInts, noInts));
        out.add(new Sides("empty: a List that holds nothing and one that holds a value", "F", noInts, "list([1])"));
        out.add(new Sides("empty: two maps of no entry", "T", noEntries, noEntries));
        out.add(new Sides("empty: a map of no entry and a map of one", "F", noEntries, "newMap([pair('k', 1)])"));
        for (String[] held : new String[][] {{"objects", "^t::Q(id=1)"}, {"maps", "newMap([pair('k', 1)])"},
                {"Pairs", "pair(1, 'a')"}, {"Lists", "list([1])"}}) {
            String none = "[" + held[1] + "]->filter(z | false)";
            out.add(new Sides("empty: two computed lists of no " + held[0], "T", none, none));
            out.add(new Sides("empty: a computed list of no " + held[0] + " and a list of one", "F", none,
                    "[" + held[1] + "]->filter(z | true)"));
            out.add(new Sides("empty: no " + held[0] + ", all distinct", "T", none + "->isDistinct()", "true"));
            out.add(new Sides("empty: no " + held[0] + ", none left without duplicates", "T",
                    none + "->removeDuplicates()->size()", "0"));
            out.add(new Sides("empty: no " + held[0] + ", the same elements as none", "T",
                    "hasSameElements(" + none + ", " + none + ")", "true"));
        }
    }

    /** A table of one typed column {@code v} beside {@code id}, its rows the cells given. */
    private static String table(String type, String... cells) {
        StringBuilder t = new StringBuilder("#TDS\n id:Integer, v:" + type + "\n");
        for (int i = 0; i < cells.length; i++) {
            t.append(" ").append(i + 1).append(", ").append(cells[i]).append("\n");
        }
        return t.append("#").toString();
    }

    /**
     * TABLES (step 6B part 2, the same question): {@code ==} of two tables compares their columns by name and their
     * rows in order; {@code hasSameElements} their rows in any order. Each kind of cell -- two writings of one
     * value, and another; an empty cell; then the table's shape: one more row, rows in another order, a row
     * twice, columns written in another order, a column's name, a whole-number column against a Decimal one (by
     * value) and against a Float or a String one (two types: refused where the comparison is compiled).
     */
    private static void tables(List<Sides> out) {
        String[][] cells = {{"Integer", "1", "1", "2"}, {"Decimal", "1.0", "1.00", "1.5"}, {"Float", "1.5", "1.5", "2.5"},
                {"String", "a", "a", "b"}, {"Boolean", "true", "true", "false"},
                {"StrictDate", "2020-01-01", "2020-01-01", "2020-01-02"},
                {"DateTime", "2020-01-01T10:00:00.000", "2020-01-01T10:00:00", "2020-01-01T10:00:01"}};
        for (String[] c : cells) {
            String name = "tables: a " + c[0] + " cell, ";
            out.add(new Sides(name + "the same", "T", table(c[0], c[1], c[3]), table(c[0], c[2], c[3])));
            out.add(new Sides(name + "another", "F", table(c[0], c[1], c[3]), table(c[0], c[3], c[3])));
            out.add(new Sides(name + "empty on both sides", "T", table(c[0], c[1], "null"), table(c[0], c[2], "null")));
            out.add(new Sides(name + "empty on one side", "F", table(c[0], c[1], "null"), table(c[0], c[1], c[3])));
            out.add(new Sides(name + "any order", "T", "hasSameElements(" + table(c[0], c[1], c[3]) + ", "
                    + table(c[0], c[3], c[2]).replace(" 1, ", " 9, ").replace(" 2, ", " 1, ").replace(" 9, ", " 2, ")
                    + ")", "true"));
        }
        String ab = "#TDS\n id, s\n 1, x\n 2, y\n#";
        out.add(new Sides("tables: one more row", "F", ab, "#TDS\n id, s\n 1, x\n 2, y\n 3, z\n#"));
        out.add(new Sides("tables: a row twice, on both sides", "T", "#TDS\n id, s\n 1, x\n 1, x\n#",
                "#TDS\n id, s\n 1, x\n 1, x\n#"));
        out.add(new Sides("tables: a row twice against once", "F", "#TDS\n id, s\n 1, x\n 1, x\n#",
                "#TDS\n id, s\n 1, x\n#"));
        out.add(new Sides("tables: columns written in another order", "?", ab, "#TDS\n s, id\n x, 1\n y, 2\n#"));
        out.add(new Sides("tables: rows in another order, any order asked", "T", "hasSameElements(" + ab
                + ", #TDS\n id, s\n 2, y\n 1, x\n#)", "true"));
        out.add(new Sides("tables: a cell differs, any order asked", "F", "hasSameElements(" + ab
                + ", #TDS\n id, s\n 2, z\n 1, x\n#)", "true"));
        out.add(new Sides("tables: a row twice against once, any order asked", "F",
                "hasSameElements(#TDS\n id, s\n 1, x\n 1, x\n#, #TDS\n id, s\n 1, x\n#)", "true"));
        out.add(new Sides("tables: a whole-number column and a Decimal column", "T", table("Integer", "1", "2"),
                table("Decimal", "1.0", "2.00")));
        out.add(new Sides("tables: a whole-number column and a Float column", "F", table("Integer", "1", "2"),
                table("Float", "1.0", "2.0")));
        out.add(new Sides("tables: a whole-number column and a String column", "F", table("Integer", "1", "2"),
                table("String", "1", "2")));
        out.add(new Sides("tables: a day column and a date-time column", "F", table("StrictDate", "2020-01-01"),
                table("DateTime", "2020-01-01T00:00:00")));
        out.add(new Sides("tables: computed, sorted, the same", "T", ab + "->sort(~id->ascending())", ab));
        out.add(new Sides("tables: computed, filtered to one row", "T", ab + "->filter(r | $r.id == 1)",
                "#TDS\n id, s\n 1, x\n#"));
    }

    /** Whether the declared type {@code typedAs} holds values of {@code kind}. */
    private static boolean holds(String typedAs, Kind kind) {
        return typedAs.equals("Any") || typedAs.equals("Number") && NUMBERS.contains(kind.name())
                || typedAs.equals("Date") && DATES.contains(kind.name());
    }

    /**
     * THE GRID (step 6B part 2; the user, 2026-11-28: "Do we have a full matrix of types and container types that we
     * should check each combination?"): every {@link #KINDS kind} of value in every {@link #HOLDERS container}, as
     * two comparisons -- two writings of one value, which are equal, and two values, which are not. Until it the
     * measure's rows were added as problems were found, and each bug of that day (a Pair holding an object, a child
     * among a list typed its parent's, {@code indexOf} at two scales) was a row nobody had written. A combination
     * the language does not type is refused where it is compiled, in every place: listed, and no failure.
     *
     * @param single the containers that build ONE value (asked of the other comparing functions too), or the lists
     */
    private static void grid(List<Sides> out, boolean single) {
        for (Holder h : HOLDERS) {
            if (h.single() != single) {
                continue;
            }
            for (Kind k : KINDS) {
                String name = "grid: " + k.name() + " in " + h.name();
                if (k.same() != null) {
                    out.add(new Sides(name + ", the same", "T", h.of().apply(k.a()), h.of().apply(k.same())));
                }
                out.add(new Sides(name + ", another", "F", h.of().apply(k.a()), h.of().apply(k.other())));
            }
        }
    }

    /** A file of {@code tools/equality-measure} in the workspace ({@code bazel run} names it:
     *  BUILD_WORKSPACE_DIRECTORY). The position matrix's two models are files there and no string literals of this
     *  class on purpose: the parser-equivalence corpus reads every Pure model written as a Java string in core's
     *  sources, and as a literal here the model failed {@code //parser-equivalence:parser_parity} (2026-11-27). The
     *  pin test reads the same files as its data. */
    private static Path workspaceFile(String name) {
        String workspace = System.getenv("BUILD_WORKSPACE_DIRECTORY");
        if (workspace == null) {
            throw new IllegalStateException("the position matrix reads tools/equality-measure/" + name
                    + " of the workspace: run it with `bazel run //core:equality_measure -- --positions <out dir>`");
        }
        return Path.of(workspace, "tools", "equality-measure", name);
    }

    private static final String ONE_ROW = "#TDS\n id\n 1\n#";

    private static List<Position> positionList() {
        // (each side in parentheses: `1 + 1 == 2` is read as `1 + (1 == 2)`)
        java.util.function.BinaryOperator<String> eq = (l, r) -> "(" + l + ") == (" + r + ")";
        return List.of(
                new Position("statement", false, false, (l, r) -> "{|" + eq.apply(l, r) + "}"),
                new Position("not", true, false, (l, r) -> "{|!(" + eq.apply(l, r) + ")}"),
                new Position("if", false, false, (l, r) -> "{|if(" + eq.apply(l, r) + ", |true, |false)}"),
                new Position("and", false, false,
                        (l, r) -> "{|(" + eq.apply(l, r) + ") && [1, 2]->filter(y | $y > 1)->isNotEmpty()}"),
                new Position("or", false, false,
                        (l, r) -> "{|(" + eq.apply(l, r) + ") || [1, 2]->filter(y | $y > 5)->isNotEmpty()}"),
                // C1 of the measure's review: != is the comparison's negation wherever it stands
                new Position("not-equal", true, false, (l, r) -> "{|(" + l + ") != (" + r + ")}"),
                new Position("lets", false, false, (l, r) -> "{|let a = " + l + "; let b = " + r + "; $a == $b;}"),
                new Position("kept-in-map", false, false,
                        (l, r) -> "{|[1]->map(x | " + eq.apply(l, r) + ")->at(0)}"),
                new Position("list-filter", false, false,
                        (l, r) -> "{|[1]->filter(x | " + eq.apply(l, r) + ")->isNotEmpty()}"),
                new Position("list-exists", false, false, (l, r) -> "{|[1]->exists(x | " + eq.apply(l, r) + ")}"),
                new Position("list-forAll", false, false, (l, r) -> "{|[1]->forAll(x | " + eq.apply(l, r) + ")}"),
                new Position("reads-element", false, false,
                        // (BOTH sides read the element: with one side left as written, a number literal there read
                        // as the other side's type -- the literal rule -- and `1 == 1.0`, a compile error wherever
                        // two literals stand, answered true by rule in this place alone; 2026-11-28)
                        (l, r) -> "{|[0]->map(x | (" + l + ")->filter(e | $x > -1) == (" + r
                                + ")->filter(e | $x > -1))->at(0)}"),
                new Position("function-any", false, false, (l, r) -> "{|t::sameAny(" + l + ", " + r + ")}"),
                new Position("function-generic", false, false, (l, r) -> "{|t::sameT(" + l + ", " + r + ")}"),
                new Position("table-filter", false, false,
                        (l, r) -> "{|" + ONE_ROW + "->filter(row | " + eq.apply(l, r) + ")}"),
                new Position("table-column", false, false,
                        (l, r) -> "{|" + ONE_ROW + "->extend(~same: row | " + eq.apply(l, r) + ")->select(~same)}"),
                new Position("assertEquals", false, true, (l, r) -> "{|assertEquals(" + l + ", " + r + ")}"),
                new Position("assertNotEquals", true, true, (l, r) -> "{|assertNotEquals(" + l + ", " + r + ")}"),
                new Position("assert", false, true, (l, r) -> "{|assert(" + eq.apply(l, r) + ")}"));
    }

    private static List<Sides> sidesList() {
        String ab = "#TDS\n id, s\n 1, x\n 2, y\n#";
        List<Sides> out = new ArrayList<>();
        // single values of one type
        out.add(new Sides("int same", "T", "1", "1"));
        out.add(new Sides("int differ", "F", "1", "2"));
        out.add(new Sides("int computed", "T", "1 + 1", "2"));
        out.add(new Sides("float same", "T", "1.5", "1.5"));
        out.add(new Sides("string same", "T", "'a'", "'a'"));
        out.add(new Sides("string differ", "F", "'a'", "'b'"));
        out.add(new Sides("boolean same", "T", "true", "true"));
        out.add(new Sides("enum same", "T", "t::E.A", "t::E.A"));
        out.add(new Sides("enum differ", "F", "t::E.A", "t::E.B"));
        out.add(new Sides("boolean differ", "F", "true", "false"));
        out.add(new Sides("string case differs", "F", "'a'", "'A'"));
        out.add(new Sides("string trailing space", "F", "'a'", "'a '"));
        out.add(new Sides("enum and string", "N", "t::E.A", "'A'"));
        out.add(new Sides("float sum not exact", "F", "0.1 + 0.2", "0.3"));
        out.add(new Sides("float differ", "F", "1.5", "2.5"));
        out.add(new Sides("integers past 2^53 differ", "F", "9007199254740993", "9007199254740992"));
        // (phase 1, 2026-11-29: the kinds never asked -- a time of day, and a type as a value. A byte has no
        // writing in lite, a unit of measure no lowering, and a query's own parameter no road through this
        // measure: recorded in the burn-down record as not asked)
        out.add(new Sides("time same", "T", "%10:00:00", "%10:00:00"));
        out.add(new Sides("time written to another precision", "T", "%10:00:00", "%10:00:00.000"));
        out.add(new Sides("time differ", "F", "%10:00:00", "%10:00:01"));
        out.add(new Sides("time and date-time", "N", "%10:00:00", "%2020-01-01T10:00:00"));
        out.add(new Sides("time and string", "N", "%10:00:00", "'10:00:00'"));
        out.add(new Sides("type same", "T", "Integer", "Integer"));
        out.add(new Sides("type differ", "F", "Integer", "String"));
        out.add(new Sides("class as a value, same", "T", "t::Q", "t::Q"));
        out.add(new Sides("class as a value, differ", "F", "t::Q", "t::K"));
        out.add(new Sides("enumeration as a value, same", "T", "t::E", "t::E"));
        out.add(new Sides("int and decimal differ", "F", "1", "1.5D"));
        out.add(new Sides("decimal differ", "F", "1.0D", "1.5D"));
        out.add(new Sides("decimal sum exact", "T", "0.1D + 0.2D", "0.3D"));
        out.add(new Sides("day differ", "F", "%2020-01-01", "%2020-01-02"));
        out.add(new Sides("date-time a millisecond apart", "F", "%2020-01-01T10:00:00.001", "%2020-01-01T10:00:00.002"));
        out.add(new Sides("pairs differ", "F", "pair(1, 'a')", "pair(1, 'b')"));
        // step 6B part 2, objects: a Pair by its two values, a keyed class by its keys (a Decimal key by its number,
        // an empty key the same as an empty key) -- single values, so the other comparing functions are asked too
        out.add(new Sides("pairs, Integer and Decimal", "T", "pair(1, 1D)", "pair(1, 1.0D)"));
        out.add(new Sides("keyed instances, a key written at two scales", "T", "^t::Q(id=1, amt=1.0D, note='x')",
                "^t::Q(id=1, amt=1.00D)"));
        out.add(new Sides("keyed instances, an empty key", "T", "^t::Q(id=2, note='x')", "^t::Q(id=2)"));
        out.add(new Sides("keyed instances, a key differs", "F", "^t::Q(id=1, amt=1.0D)", "^t::Q(id=1, amt=1.5D)"));
        out.add(new Sides("keyed instances, a key differs at two scales", "F", "^t::Q(id=1, amt=1.25D)",
                "^t::Q(id=1, amt=1.3D)"));
        // the class an instance actually is, under the class it is declared: a child is never its parent's equal,
        // and is another child's with its keys (the user, 2026-11-28: "Does it work for polymorphic at runtime too?")
        out.add(new Sides("a child under its parent's type, and a parent", "F", "^t::Q2(id=1)->cast(@t::Q)",
                "^t::Q(id=1)"));
        out.add(new Sides("two children under their parent's type", "T", "^t::Q2(id=1, extra='x')->cast(@t::Q)",
                "^t::Q2(id=1, extra='y')->cast(@t::Q)"));
        out.add(new Sides("a child under its parent's type, and the child", "T", "^t::Q2(id=1)->cast(@t::Q)",
                "^t::Q2(id=1, extra='y')"));
        // exact numbers of two types and two scales
        out.add(new Sides("int and decimal", "T", "1", "1D"));
        out.add(new Sides("decimal two scales", "T", "1.0D", "1.00D"));
        out.add(new Sides("decimal computed two scales", "T", "1.0D + 1.0D", "2.00D"));
        out.add(new Sides("int and float", "N", "1", "1.0"));
        // dates
        out.add(new Sides("day same", "T", "%2020-01-01", "%2020-01-01"));
        out.add(new Sides("day and date-time", "N", "%2020-01-01", "%2020-01-01T00:00:00"));
        out.add(new Sides("date-time two written precisions", "T", "%2020-01-01T10:00:00.000", "%2020-01-01T10:00:00"));
        out.add(new Sides("date-time hour and minute", "T", "%2020-01-01T10", "%2020-01-01T10:00"));
        out.add(new Sides("date-times built to the hour and to the minute", "T", "date(2020, 1, 1, 10)",
                "date(2020, 1, 1, 10, 0)"));
        out.add(new Sides("date-times built to the hour, another hour", "F", "date(2020, 1, 1, 10)",
                "date(2020, 1, 1, 11, 0)"));
        out.add(new Sides("year same", "T", "%2020", "%2020"));
        out.add(new Sides("year and computed year", "T", "%2020", "date(2020)"));
        out.add(new Sides("year-month same", "T", "%2020-01", "%2020-01"));
        out.add(new Sides("year and year-month", "F", "%2020", "%2020-01"));
        out.add(new Sides("built to the hour and literal", "T", "date(2015, 4, 16, 14)", "%2015-04-16T14:00:00"));
        out.add(new Sides("day computed", "T", "%2020-01-01->adjust(1, DurationUnit.DAYS)", "%2020-01-02"));
        // a type known only when the query runs
        out.add(new Sides("Number same", "T", "1->cast(@Number)", "1->cast(@Number)"));
        // (in a function over one type variable too: the query's own upcast says "compared by the type it holds",
        // so the call gives the function two values of ONE declared type and the answer is false when the query
        // runs, as where the two are written -- the user's ruling of 2026-11-28 on a literal the query upcasts,
        // "false against an Integer wherever it is written". Until then the upcast was folded off the literal
        // before the call was checked, and the call was the compile error two bare literals are)
        out.add(new Sides("Number int and float", "F", "1->cast(@Number)", "1.0->cast(@Number)"));
        out.add(new Sides("Number int and decimal", "T", "1->cast(@Number)", "1D->cast(@Number)"));
        out.add(new Sides("Any same", "T", "1->cast(@Any)", "1->cast(@Any)"));
        out.add(new Sides("Any int and string", "F", "1->cast(@Any)", "'1'->cast(@Any)"));
        out.add(new Sides("Any day and date-time", "F", "%2020-01-01->cast(@Any)", "%2020-01-01T00:00:00->cast(@Any)"));
        // (as "Number int and float" above: the query's own upcast, compared when the query runs)
        out.add(new Sides("Date day and date-time", "F", "%2020-01-01->cast(@Date)", "%2020-01-01T00:00:00->cast(@Date)"));
        out.add(new Sides("max of a mixed list", "T", "[1, 2.0]->max()", "2.0"));
        // (every comparison above is of two SINGLE values: the ones the other comparing functions are asked,
        // functionPositions)
        // -- rows no comparison above reaches (docs/records/edition-homework/step-6b/measure-gaps-2026-11-28.md) --
        // a value typed at run time whose kind the query's text does not name
        // (both sides computed: a literal under an upcast arrives as the literal, which the literal rule reads as
        // the other side's family -- `... == 1.0->cast(@Number)` answers true, one of the cases to rule,
        // measure-gaps-2026-11-28.md, "To rule, not to guess")
        out.add(new Sides("Number value from a sorted list, and a Float", "F",
                "[2, 1]->cast(@Number)->sort()->at(0)", "[1.0, 2.0]->cast(@Number)->sort()->at(0)"));
        out.add(new Sides("Number value from a sorted list, and an upcast Float literal", "?",
                "[2, 1]->cast(@Number)->sort()->at(0)", "1.0->cast(@Number)"));
        out.add(new Sides("raising single value, two families", "E", "[1, 2]->at(5)->cast(@Number)",
                "1.0->cast(@Number)"));
        // (inside a function over one type variable: false too, when the query runs -- a year's own type is the
        // abstract Date, which the rule lists among the types known only then)
        out.add(new Sides("year and string through Any", "F", "%2020->cast(@Any)", "'2020'->cast(@Any)"));
        // an enumeration's value under Any against the String of its name: two types, never equal (found by
        // AssertBarTest on H2, 2026-11-29: the database's assert passed)
        out.add(new Sides("enum through Any and the String of its name", "F", "t::E.A->cast(@Any)", "'A'"));
        out.add(new Sides("the String of an enum's name and the enum through Any", "F", "'A'", "t::E.A->cast(@Any)"));
        out.add(new Sides("enum and the String of its name, both through Any", "F", "t::E.A->cast(@Any)",
                "'A'->cast(@Any)"));
        // a Variant equals nothing of another type, an upcast value too (AssertBarTest on H2, 2026-11-29: the
        // database's assert read the upcast side's kind column alone)
        out.add(new Sides("an upcast Integer and a Variant of its text", "F", "1->cast(@Any)", "'1'->fromJson()"));
        // the literal rule against a computed value
        out.add(new Sides("computed Float and whole literal", "T@F;moved=R;generic=R", "1.5 + 0.5", "2"));
        out.add(new Sides("computed Decimal and Float literal", "T@F;moved=R;generic=R", "0.1D + 0.2D", "0.3"));
        out.add(new Sides("computed Integer and fraction literal", "N", "1 + 1", "2.5"));
        out.add(new Sides("computed Float and Decimal literal", "N", "1.5 + 0.5", "2D"));
        out.add(new Sides("Integer literal past 2^53 against a Float", "N", "0.5 + 0.5", "9007199254740993"));
        out.add(new Sides("signed literal", "T@F;moved=R;generic=R", "1 - 2", "-1.0"));
        out.add(new Sides("Decimal arithmetic with a Float literal", "T", "1.0D * 0.1", "0.1D"));
        // types inside pairs and lists; dates
        out.add(new Sides("pairs, Integer and Float", "N", "pair(1, 'a')", "pair(1.0, 'a')"));
        // the second audit's findings (2026-11-29), each a comparison the matrix did not ask: a Decimal a table's
        // column holds (its root prints it as a text; t::decimalColumn, t::decimalCell in the model), a List of
        // plain values held in a mixed list, a cast that raises
        out.add(new Sides("a table's Decimal column, the same value", "T", "1.5D", "t::decimalCell()"));
        out.add(new Sides("a table's Decimal column, another value", "F", "1.7D", "t::decimalCell()"));
        out.add(new Sides("a table's Decimal column as a list, the same", "T", "[1.5D, 2D]", "t::decimalColumn()"));
        out.add(new Sides("a table's Decimal column as a list, another", "F", "[1.5D, 2.1D]", "t::decimalColumn()"));
        out.add(new Sides("a List of a String and of an Integer, each in a mixed list", "F", "[list(['1']), 'x']",
                "[list([1]), 'x']"));
        out.add(new Sides("a List of one Decimal at two scales, each in a mixed list", "T", "[list([1.0D]), 7]",
                "[list([1.00D]), 7]"));
        out.add(new Sides("a day cast to Number, and an Integer", "E", "1", "%2020-01-01->cast(@Number)"));
        out.add(new Sides("built to the hour, sides swapped", "T", "%2015-04-16T14:00:00", "date(2015, 4, 16, 14)"));
        out.add(new Sides("year and day", "F", "%2020", "%2020-01-01"));
        out.add(new Sides("date-time with a time zone", "T", "%2020-01-01T10:00:00+0100", "%2020-01-01T09:00:00"));
        out.add(new Sides("date-time fraction at two precisions", "T", "%2020-01-01T10:00:00.5",
                "%2020-01-01T10:00:00.500"));
        // an empty side as an operand, a Boolean, a text
        out.add(new Sides("a comparison with an empty side, as an operand", "T",
                "[1, 2]->filter(x | $x > 5)->first() == 1", "false"));
        out.add(new Sides("38-digit Decimals differ", "F", "99999999999999999999999999999999999999D",
                "99999999999999999999999999999999999998D"));
        out.add(new Sides("a toOne over many", "E", "[1, 2]->toOne()", "1"));
        grid(out, true);
        types(out);
        objects(out);
        singleValued = out.size();
        tables(out);
        empties(out);
        // -- the same record's rows of lists and whole sides --
        // (a side that may hold NO value: not asked of in and contains, whose answer for an empty needle is their
        // own -- nothing is in a list -- and not =='s)
        out.add(new Sides("two optional enums both empty", "T", "[t::E.A]->filter(e | $e == t::E.B)->first()",
                "[t::E.B]->filter(e | $e == t::E.A)->first()"));
        // (inside a function over one type variable: true too -- the caller upcast both to Any, so the call gives
        // the function one type, and the comparison is the run-time one, where two empty sides are equal. A LITERAL
        // under such an upcast is refused at the call ("Any int and string"): the upcast of a literal is the
        // literal again by then. Recorded for the user, measure-gaps-2026-11-28.md)
        out.add(new Sides("two optionals of two kinds via Any, both empty", "T",
                "[1]->filter(x | $x > 5)->first()->cast(@Any)", "['a']->filter(s | $s == 'b')->first()->cast(@Any)"));
        out.add(new Sides("two optionals of two families, both empty", "N@T", "[1]->filter(x | $x > 5)->first()",
                "[1.5]->filter(x | $x > 5.0)->first()"));
        out.add(new Sides("true and an empty optional Boolean", "F", "true", "[true]->filter(b | !$b)->first()"));
        out.add(new Sides("Number list through sort, and Floats", "F", "[2, 1]->cast(@Number)->sort()",
                "[1.0, 2.0]->cast(@Number)"));
        out.add(new Sides("optional one and a computed list of one", "T", "[1, 2]->filter(x | $x > 1)->first()",
                "[1, 2]->filter(x | $x > 1)"));
        out.add(new Sides("optional none and a computed empty list", "T", "[1, 2]->filter(x | $x > 5)->first()",
                "[1, 2]->filter(x | $x > 5)"));
        out.add(new Sides("Date lists: years and date-times", "F", "[%2020, %2021]->cast(@Date)",
                "[%2020-01-01T00:00:00, %2021-01-01T00:00:00]->cast(@Date)"));
        out.add(new Sides("removeDuplicates keeps its order", "T", "[2, 1, 2]->removeDuplicates()", "[2, 1]"));
        out.add(new Sides("Float lists computed", "T", "[1.5, 2.5]->filter(x | $x > 0.0)", "[1.5, 2.5]"));
        out.add(new Sides("enum lists computed", "T", "[t::E.A, t::E.B]->filter(e | true)", "[t::E.A, t::E.B]"));
        out.add(new Sides("String lists, a trailing space", "F", "['a ', 'b']->filter(s | true)", "['a', 'b']"));
        out.add(new Sides("written lists, Integer and Decimal", "T", "[1, 2]", "[1D, 2.00D]"));
        out.add(new Sides("built to the hour against a held list", "T", "date(2015, 4, 16, 14)",
                "[%2015-04-16T14:00:00]->filter(d | true)"));
        out.add(new Sides("a year through a filter", "T", "[%2020]->filter(d | true)", "%2020"));
        out.add(new Sides("empty string and the empty list", "F", "''", "[]"));
        out.add(new Sides("an empty list forced to one, and the empty list", "E", "[]->toOne()", "[]"));
        out.add(new Sides("lists inside lists, Integer and Decimal", "T", "list([1, 2])", "list([1D, 2D])"));
        out.add(new Sides("an empty slot through a second map", "T",
                "[1, 2]->map(x | if($x == 1, |1, |[]))->map(y | if($y > 0, |'a', |'b'))", "['a']"));
        out.add(new Sides("list decimal differs", "F", "[1.0D, 10.125D]->filter(x | $x > 0D)", "[1.0D, 10.5D]"));
        // hasSameElements, asked wherever a value stands: its answer against the Boolean the rule gives (slice 5: of
        // two list values it is the "same values" instruction in any order, as == is the instruction in order)
        out.add(new Sides("hasSameElements: another order", "T",
                "hasSameElements([1, 2]->filter(e | true), [2, 1]->filter(e | true))", "true"));
        out.add(new Sides("hasSameElements: duplicates counted", "T",
                "hasSameElements([1, 2, 2]->filter(e | true), [2, 1, 1]->filter(e | true))", "false"));
        out.add(new Sides("hasSameElements: Integers and Decimals", "T",
                "hasSameElements([1, 2]->filter(e | true), [2D, 1.0D]->filter(e | true))", "true"));
        out.add(new Sides("hasSameElements: Strings, a trailing space", "T",
                "hasSameElements(['a ', 'b']->filter(e | true), ['b', 'a']->filter(e | true))", "false"));
        out.add(new Sides("hasSameElements: date-times to the hour and to the minute", "T",
                "hasSameElements([date(2015, 4, 16, 14), date(2015, 4, 16, 15)]->filter(e | true),"
                        + " [date(2015, 4, 16, 15, 0), date(2015, 4, 16, 14, 0)]->filter(e | true))", "true"));
        out.add(new Sides("hasSameElements: an empty computed list and the written empty list", "T",
                "hasSameElements([1]->filter(e | $e > 5), [])", "true"));
        out.add(new Sides("hasSameElements: a list with an empty slot", "T",
                "hasSameElements([1, 2]->map(y | if($y == 1, |1, |[])), [1]->filter(e | true))", "true"));
        out.add(new Sides("hasSameElements: written Strings in an if", "T",
                "if(['a', 'b']->hasSameElements(['b', 'a']), |1, |0)", "1"));
        out.add(new Sides("membership past a take", "T",
                "[1, 2]->cast(@Number)->take(1)->contains([1.0, 2.0]->cast(@Number)->at(0))", "false"));
        out.add(new Sides("hasSameElements: Booleans", "T",
                "hasSameElements([true, false]->filter(e | true), [false, true]->filter(e | true))", "true"));
        // empty sides
        out.add(new Sides("empty and empty", "T", "[]", "[]"));
        out.add(new Sides("empty and value", "F", "[]", "1"));
        // (E: the first side raises, as Pure does, wherever the comparison stands -- a first cut of slice 3's rule
        // for a side typed Nil took the type for "holds nothing" and answered false; review 4, blocker 2)
        out.add(new Sides("empty forced to one value, and a value", "E", "[]->toOne()", "1"));
        // (review 5 of slice 3, blockers 2 and 3: two computed lists that write one instant at two precisions, and
        // the same under sides declared the abstract Date)
        out.add(new Sides("date-time lists hour and minute", "T", "[date(2015, 4, 16, 14), date(2015, 4, 16, 15)]->filter(d | true)",
                "[date(2015, 4, 16, 14, 0), date(2015, 4, 16, 15, 0)]->filter(d | true)"));
        out.add(new Sides("Date lists built and written", "T", "[date(2015, 4, 16, 14), date(2015, 4, 16, 15)]->cast(@Date)",
                "[%2015-04-16T14:00:00, %2015-04-16T15:00:00]->cast(@Date)"));
        // (review 6 of slice 3, and slice 1's own miss: a list's empty slot -- an element a map's function answered
        // nothing for -- is no element)
        out.add(new Sides("list with an empty slot", "T", "[1, 2]->map(x | if($x == 1, |1, |[]))", "[1]"));
        out.add(new Sides("list of empty slots and written empty", "T", "[1, 2]->map(x | if($x > 5, |1, |[]))", "[]"));
        out.add(new Sides("boolean list with an empty slot", "T", "[1, 2]->map(x | if($x == 1, |true, |[]))", "[true]"));
        // (review 7 of slice 3: one date-time written as its text against a computed list of such texts)
        out.add(new Sides("built to the hour and a list built to the minute", "T", "date(2015, 4, 16, 14)",
                "[date(2015, 4, 16, 14, 0), date(2015, 4, 16, 15, 0)]->take(1)"));
        out.add(new Sides("computed empty and written empty", "T", "[1, 2]->filter(x | $x > 5)", "[]"));
        out.add(new Sides("two computed empties", "T", "[1, 2]->filter(x | $x > 5)", "[3]->filter(x | $x > 5)"));
        out.add(new Sides("computed empty and value", "F", "[1, 2]->filter(x | $x > 5)", "1"));
        out.add(new Sides("optional none and value", "F", "[1, 2]->filter(x | $x > 5)->first()", "1"));
        out.add(new Sides("two optionals none", "T", "[1, 2]->filter(x | $x > 5)->first()",
                "[3]->filter(x | $x > 5)->first()"));
        out.add(new Sides("optional one and value", "T", "[1, 2]->filter(x | $x > 1)->first()", "2"));
        // lists
        out.add(new Sides("written lists same", "T", "[1, 2]", "[1, 2]"));
        out.add(new Sides("written lists other order", "F", "[1, 2]", "[2, 1]"));
        out.add(new Sides("computed list same", "T", "[1, 2]->map(x | $x + 1)", "[2, 3]"));
        out.add(new Sides("computed list other order", "F", "[1, 2]->map(x | $x + 1)", "[3, 2]"));
        out.add(new Sides("two computed lists", "T", "[1, 2]->map(x | $x + 1)", "[2, 3]->filter(x | $x > 0)"));
        out.add(new Sides("computed list shorter", "F", "[1, 2]->filter(x | $x > 1)", "[1, 2]"));
        out.add(new Sides("list int and decimal", "T", "[1, 2]->filter(x | $x > 0)", "[1.0D, 2.00D]"));
        out.add(new Sides("list decimal two scales", "T", "[1.0D, 10.125D]->filter(x | $x > 0D)", "[1.000D, 10.125D]"));
        out.add(new Sides("written list decimal two scales", "T", "[1.0D, 10.125D]", "[1.000D, 10.125D]"));
        out.add(new Sides("list strings computed", "T", "['a', 'b']->map(s | $s + 'x')", "['ax', 'bx']"));
        out.add(new Sides("list date-times two precisions", "T", "[%2020-01-01T10:00:00.000]->filter(d | true)",
                "[%2020-01-01T10:00:00]"));
        out.add(new Sides("list days computed", "T", "[%2020-01-01, %2020-01-02]->filter(d | true)",
                "[%2020-01-01, %2020-01-02]"));
        // (the review of slice 1, S5 and N4: an element that is empty is no element; a comparison held in a let)
        out.add(new Sides("list joined from an empty value", "T",
                "[1, 2]->filter(x | $x > 5)->first()->concatenate([1])", "[1]"));
        out.add(new Sides("string lists differ in case", "F", "['a', 'b']->filter(s | true)", "['A', 'b']"));
        out.add(new Sides("one value and list of one", "T", "1", "[1, 2]->filter(x | $x < 2)"));
        out.add(new Sides("mixed list written same", "T", "[1, 'a']", "[1, 'a']"));
        out.add(new Sides("mixed list int and float", "F", "[1, 'a']", "[1.0, 'a']"));
        out.add(new Sides("mixed list decimal two scales", "T", "[1.0D, 'a']", "[1.00D, 'a']"));
        out.add(new Sides("mixed list computed", "T", "[1, 'a']->filter(x | true)", "[1, 'a']"));
        out.add(new Sides("mixed list with dates", "F", "[%2020-01-01, 'a']", "[%2020-01-01T00:00:00, 'a']"));
        out.add(new Sides("Number lists int and float", "F", "[1, 2]->cast(@Number)", "[1.0, 2.0]->cast(@Number)"));
        out.add(new Sides("Number lists int and decimal", "T", "[1, 2]->cast(@Number)", "[1D, 2D]->cast(@Number)"));
        out.add(new Sides("Any lists same", "T", "[1, 2]->cast(@Any)", "[1, 2]->cast(@Any)"));
        out.add(new Sides("nested lists", "T", "list([1, 2])", "list([1, 2])"));
        // maps, pairs, instances
        out.add(new Sides("maps same order", "T", "newMap([pair('a', 1), pair('b', 2)])",
                "newMap([pair('a', 1), pair('b', 2)])"));
        out.add(new Sides("maps other order", "T", "newMap([pair('a', 1), pair('b', 2)])",
                "newMap([pair('b', 2), pair('a', 1)])"));
        out.add(new Sides("maps a value differs", "F", "newMap([pair('a', 1), pair('b', 2)])",
                "newMap([pair('a', 1), pair('b', 3)])"));
        out.add(new Sides("pairs same", "T", "pair(1, 'a')", "pair(1, 'a')"));
        out.add(new Sides("pairs int and decimal", "T", "pair(1, 1D)", "pair(1, 1)"));
        out.add(new Sides("list of pairs computed", "T", "[pair(1, 'a'), pair(2, 'b')]->filter(p | true)",
                "[pair(1, 'a'), pair(2, 'b')]"));
        out.add(new Sides("instances written alike", "F", "^t::K(id=1, name='a')", "^t::K(id=1, name='a')"));
        // step 6B part 2, objects: a keyed class by its keys (a Decimal key by its number, an empty key the same as
        // an empty key), lists of them, lists of Pairs by value
        out.add(new Sides("lists of keyed instances", "T",
                "[^t::Q(id=1, amt=1.0D, note='x'), ^t::Q(id=2, note='y')]->filter(q | true)",
                "[^t::Q(id=1, amt=1.00D), ^t::Q(id=2)]"));
        out.add(new Sides("lists of keyed instances, other order", "F",
                "[^t::Q(id=1, amt=1.0D), ^t::Q(id=2)]->filter(q | true)", "[^t::Q(id=2), ^t::Q(id=1, amt=1.0D)]"));
        out.add(new Sides("lists of a child and a parent, against two parents", "F",
                "[^t::Q2(id=1), ^t::Q(id=2)]->filter(q | true)", "[^t::Q(id=1), ^t::Q(id=2)]"));
        // the class an object IS, whatever it is declared (the audit of 2026-11-29, H2)
        out.add(new Sides("a list of a child declared its parent's type, and the child declared its own", "T",
                "[^t::Q2(id=1, extra='x')]->cast(@t::Q)->filter(q | true)", "[^t::Q2(id=1, extra='y')]"));
        out.add(new Sides("a Pair holding a child declared its parent's type, and its own", "T",
                "pair('k', ^t::Q2(id=1, extra='x')->cast(@t::Q))", "pair('k', ^t::Q2(id=1, extra='y'))"));
        out.add(new Sides("lists of a child and a parent, the same", "T",
                "[^t::Q2(id=1), ^t::Q(id=2)]->filter(q | true)", "[^t::Q2(id=1, extra='z'), ^t::Q(id=2)]"));
        out.add(new Sides("lists of pairs, Integer and Decimal", "T", "[pair(1, 1D), pair(2, 2.00D)]->filter(p | true)",
                "[pair(1, 1), pair(2, 2)]"));
        // tables
        out.add(new Sides("tables same", "T", ab, ab));
        out.add(new Sides("tables rows other order", "F", ab, "#TDS\n id, s\n 2, y\n 1, x\n#"));
        out.add(new Sides("tables a cell differs", "F", ab, "#TDS\n id, s\n 1, x\n 2, z\n#"));
        grid(out, false);
        out.add(new Sides("tables a column's name differs", "F;generic=R", "#TDS\n id\n 1\n#", "#TDS\n ix\n 1\n#"));
        return out;
    }

    /**
     * THE POSITION MATRIX (step 6B's measure, 2026-11-27): one comparison, {@code L == R}, asked in every place a
     * comparison can stand -- a query's answer, under {@code !}, an {@code if}'s condition, an operand of
     * {@code &&} and {@code ||}, over two lets, a kept value and a condition inside a list's lambda, a side that
     * reads the lambda's element, inside a function whose parameters are typed when it is called, a table's filter
     * and a table's column, and a test's {@code assertEquals} and {@code assert} under each judge -- per in-process
     * database. {@code positions.tsv} holds every outcome as it came; {@link PositionReport} reads it and says, per
     * comparison and database, whether every place gave the answer the equality rule gives. Run: {@code bazel run
     * //core:equality_measure -- --positions <out dir> [<comparison name regex>]}. {@code model} and {@code
     * storeModel} are the matrix's two models (tools/equality-measure/positions-model.txt and
     * positions-store-model.txt). The answer is the report's pin lines ({@link EqualityPositionsPinTest}).
     */
    static List<String> positions(Path out, Path model, Path storeModel, @com.legend.base.Nullable Pattern only)
            throws IOException {
        ExecutorService[] pool = {Executors.newSingleThreadExecutor(daemon())};
        try {
            valuePositions(out, pool, Files.readString(model, StandardCharsets.UTF_8), only);
            functionPositions(out, pool, Files.readString(model, StandardCharsets.UTF_8), only);
            storePositions(out, pool, Files.readString(storeModel, StandardCharsets.UTF_8), only);
            tablePositions(out, Files.readString(storeModel, StandardCharsets.UTF_8), only);
        } finally {
            pool[0].shutdownNow();
        }
        return PositionReport.write(out);
    }

    /** How many of {@link #sidesList}'s comparisons, from its first, are of two single values. */
    private static int singleValued;

    /** The places ANOTHER comparing function asks the comparison of two single values {@code L} and {@code R}: each
     *  holds to the one equality rule (AGENTS.md: "{@code ==}, {@code !=}, {@code in}, {@code contains},
     *  {@code indexOf} ... all hold to it"), so each must answer as {@code L == R} does. */
    private static List<Position> functionPositionList() {
        return List.of(
                new Position("in", false, false, (l, r) -> "{|(" + l + ")->in([" + r + "])}"),
                new Position("in-of-two", false, false, (l, r) -> "{|(" + l + ")->in([" + r + ", " + r + "])}"),
                // (a list of TWO: a written list of one text is that text, and `contains` and `indexOf` over a text
                // and a text are the STRING functions -- a substring's test, another question; probed 2026-11-28,
                // ['a ']->contains('a') is true by that function, on legend-pure too by its signatures)
                new Position("contains", false, false, (l, r) -> "{|[" + r + ", " + r + "]->contains(" + l + ")}"),
                new Position("not-contains", true, false,
                        (l, r) -> "{|!([" + r + ", " + r + "]->contains(" + l + "))}"),
                // (both sides computed: against a computed list a written number reads as the list's type, the
                // literal rule, which is another comparison than the one the row names)
                new Position("contains-computed", false, false, (l, r) -> "{|[(" + r + ")]->filter(e | true)->contains([("
                        + l + ")]->filter(e | true)->toOne())}"),
                new Position("indexOf", false, false,
                        (l, r) -> "{|[" + r + ", " + r + "]->indexOf(" + l + ") >= 0}"),
                new Position("in-inside-a-list-function", false, false,
                        (l, r) -> "{|[0]->map(x | (" + l + ")->in([" + r + "]))->at(0)}"),
                // (step 6B part 2, the grid: the other operations built on the one equality -- two values are one
                // after a deduplication, and not distinct, exactly where they are equal; two lists of them hold the
                // same elements exactly where they are equal)
                new Position("removeDuplicates", false, false,
                        (l, r) -> "{|[(" + r + "), (" + l + ")]->removeDuplicates()->size() == 1}"),
                new Position("isDistinct", true, false, (l, r) -> "{|[(" + r + "), (" + l + ")]->isDistinct()}"),
                new Position("hasSameElements", false, false, (l, r) -> "{|hasSameElements([(" + l + "), (" + l
                        + ")], [(" + r + "), (" + r + ")])}"),
                new Position("assertSameElements", false, true, (l, r) -> "{|assertSameElements([(" + l + "), (" + l
                        + ")], [(" + r + "), (" + r + ")])}"),
                new Position("assertContains", false, true,
                        (l, r) -> "{|assertContains([" + r + ", " + r + "], " + l + ")}"),
                // PHASE 1 of the plan of 2026-11-29: the functions the matrix never asked, each of which decides
                // "are these two the same" and so must answer as L == R does (the record's part B: B1, B3)
                new Position("eq", false, false, (l, r) -> "{|eq((" + l + "), (" + r + "))}"),
                new Position("distinct", false, false,
                        (l, r) -> "{|[(" + r + "), (" + l + ")]->distinct()->size() == 1}"),
                new Position("removeDuplicatesBy", false, false,
                        (l, r) -> "{|[(" + r + "), (" + l + ")]->removeDuplicatesBy(x | $x)->size() == 1}"),
                new Position("removeDuplicates-by-a-function", false, false, (l, r) -> "{|[(" + r + "), (" + l
                        + ")]->removeDuplicates({a, b | $a == $b})->size() == 1}"),
                new Position("union", false, false,
                        (l, r) -> "{|[(" + l + ")]->union([(" + r + ")])->size() == 1}"),
                new Position("map-key-found", false, false,
                        (l, r) -> "{|newMap([pair((" + l + "), 1)])->get((" + r + "))->isNotEmpty()}"),
                new Position("map-keys-are-one", false, false, (l, r) -> "{|newMap([pair((" + l + "), 1), pair(("
                        + r + "), 2)])->keys()->size() == 1}"),
                new Position("assertEq", false, true, (l, r) -> "{|assertEq((" + l + "), (" + r + "))}"),
                new Position("assertNotEq", true, true, (l, r) -> "{|assertNotEq((" + l + "), (" + r + "))}"),
                new Position("assertNotContains", true, true,
                        (l, r) -> "{|assertNotContains([" + r + ", " + r + "], " + l + ")}"));
    }

    /** THE POSITION MATRIX OVER THE OTHER COMPARING FUNCTIONS (step 6B's slice 5, its measure): each comparison of
     *  two single values asked through {@code in}, {@code contains}, {@code indexOf} and {@code assertContains}.
     *  {@code positions-functions.tsv} holds each outcome; the report judges it against the same expected answer as
     *  the comparison's own. */
    private static void functionPositions(Path out, ExecutorService[] pool, String model,
            @com.legend.base.Nullable Pattern only) throws IOException {
        Contexts contexts = new Contexts(db -> TestBackends.of(db).withStorelessRuntime(model));
        Batch batch = new Batch();
        long t0 = System.nanoTime();
        int runs = 0;
        List<Sides> all = sidesList();
        try (PrintWriter w = new PrintWriter(Files.newBufferedWriter(out.resolve("positions-functions.tsv"),
                StandardCharsets.UTF_8))) {
            w.println("comparison\texpected\tleft\tright\tposition\tnegated\tdatabase\tjudge\toutcome\tanswer");
            for (Sides s : all.subList(0, singleValued)) {
                if (only != null && !only.matcher(s.id()).find()) {
                    continue;
                }
                for (Position p : functionPositionList()) {
                    String body = p.body().apply(s.left(), s.right());
                    for (DatabaseType db : DATABASES) {
                        for (JudgeMode judge : p.asserted() ? JUDGES : List.of(JudgeMode.HOST)) {
                            batch.ask(() -> {
                                ModelContext ctx = contexts.of(db);
                                return p.asserted() ? run(ctx, body, List.of(), StorelessRuntime.RUNTIME, db, judge)
                                        : answer(ctx, body, db);
                            }, o -> String.join("\t", s.id(), s.expected(), clean(s.left()), clean(s.right()), p.id(),
                                    String.valueOf(p.negated()), db.name(), p.asserted() ? judge.name() : "-",
                                    o.kind(), clean(o.detail())));
                            runs++;
                        }
                    }
                }
            }
            batch.writeTo(w);
        }
        System.err.printf("function positions: %d runs in %.0f s%n", runs, (System.nanoTime() - t0) / 1e9);
    }

    private static void valuePositions(Path out, ExecutorService[] pool, String model,
            @com.legend.base.Nullable Pattern only) throws IOException {
        Files.createDirectories(out);
        Contexts contexts = new Contexts(db -> TestBackends.of(db).withStorelessRuntime(model));
        Batch batch = new Batch();
        long t0 = System.nanoTime();
        int runs = 0;
        try (PrintWriter w = new PrintWriter(Files.newBufferedWriter(out.resolve("positions.tsv"),
                StandardCharsets.UTF_8))) {
            w.println("comparison\texpected\tleft\tright\tposition\tnegated\tdatabase\tjudge\toutcome\tanswer");
            for (Sides s : sidesList()) {
                if (only != null && !only.matcher(s.id()).find()) {
                    continue;
                }
                for (Position p : positionList()) {
                    String body = p.body().apply(s.left(), s.right());
                    for (DatabaseType db : DATABASES) {
                        for (JudgeMode judge : p.asserted() ? JUDGES : List.of(JudgeMode.HOST)) {
                            batch.ask(() -> {
                                ModelContext ctx = contexts.of(db);
                                return p.asserted() ? run(ctx, body, List.of(), StorelessRuntime.RUNTIME, db, judge)
                                        : answer(ctx, body, db);
                            }, o -> String.join("\t", s.id(), s.expected(), clean(s.left()), clean(s.right()), p.id(),
                                    String.valueOf(p.negated()), db.name(), p.asserted() ? judge.name() : "-",
                                    o.kind(), clean(o.detail())));
                            runs++;
                        }
                    }
                }
            }
            batch.writeTo(w);
        }
        System.err.printf("positions: %d runs in %.0f s%n", runs, (System.nanoTime() - t0) / 1e9);
    }

    /** One comparison over a store's row {@code $r}: its name, the ids of the rows it is true for by the equality
     *  rule (of rows 1 to 5; {@code N}: never true; {@code a@b}: {@code a}, but {@code b} inside a function whose
     *  parameters are {@code Any} -- a number literal reads as the column's type only where it is written against
     *  the column), and its two sides. */
    private record StoreSides(String id, String expected, String left, String right) {
    }

    /** One place a row's comparison can stand: the body it makes of the two sides' texts; whether it answers the
     *  comparison's negation. Every body answers rows that hold a row's id, and for {@code value} places the
     *  comparison's answer beside it. */
    private record StorePosition(String id, boolean negated, java.util.function.BinaryOperator<String> body) {
    }

    private static List<StoreSides> storeSidesList() {
        // the rows (positions-store-model.txt): 1 = (i 1, i2 1, d 1.00, f 1.0, s a, s2 a, day 2020-01-01, at that
        // midnight); 2 = (1, 2, 1.50, 1.5, a, b, 2020-01-01, 10:00 that day); 3 = (none, 1, 1.00, none, none, a,
        // none, none); 4 = (1, none, none, 1.0, a, none, 2020-01-02, none); 5 = every value none
        List<StoreSides> out = new ArrayList<>(List.of(
                new StoreSides("two integer columns", "1,5", "$r.i", "$r.i2"),
                new StoreSides("integer column and literal", "1,2,4", "$r.i", "1"),
                new StoreSides("integer and decimal columns", "1,5", "$r.i", "$r.d"),
                new StoreSides("decimal column and literal at another scale", "1,3", "$r.d", "1D"),
                // (N@3,5: a compile error where the two columns are written against one another; inside a function whose
                // parameters are Any, compared when the query runs, never equal -- but two EMPTY sides are equal, as
                // Pure says, so the rows where both hold nothing, 3 and 5)
                new StoreSides("integer and float columns", "N@3,5", "$r.i", "$r.f"),
                new StoreSides("float column and literal", "1,4", "$r.f", "1.0"),
                new StoreSides("two string columns", "1,5", "$r.s", "$r.s2"),
                new StoreSides("string column and literal", "1,2,4", "$r.s", "'a'"),
                new StoreSides("day column and literal", "1,2", "$r.day", "%2020-01-01"),
                new StoreSides("date-time column and literal", "2", "$r.at", "%2020-01-01T10:00:00"),
                new StoreSides("day and date-time columns", "N@3,5", "$r.day", "$r.at"),
                new StoreSides("float column and whole-number literal", "1,4@", "$r.f", "1"),
                new StoreSides("decimal column and whole-number literal", "1,3", "$r.d", "1"),
                new StoreSides("integer column and literal with a fraction", "N", "$r.i", "1.5"),
                new StoreSides("date-time column and day literal", "N", "$r.at", "%2020-01-01"),
                new StoreSides("date-time column and literal to the hour", "2", "$r.at", "%2020-01-01T10"),
                new StoreSides("column and the empty list", "3,5", "$r.i", "[]"),
                new StoreSides("computed column value and literal", "1,2,4", "$r.i->map(x | $x + 1)", "2"),
                // (review 5 of slice 3, blocker 1: a conditional's SQL type is a promotion of its branches', not
                // the kind of the value it holds: the Integer 1 it answers here equals the Integer column)
                new StoreSides("conditional number and integer column", "1,2,4", "if($r.id > 0, |1, |2.5)", "$r.i")));
        storeColumnPairs(out);
        // (phase 1, 2026-11-29: the sized column types -- TI TINYINT 1, 2, none, 1, none; F4 REAL 1.0, 2.5, none,
        // 1.0, none; C5 CHAR(5) a, b, none, a, none; N4 NUMERIC(12, 4) 1.0000, 1.5001, 1.0000, none, none. A CHAR's
        // value is its characters as written or as the database pads them: not plain from the rule, to rule)
        out.add(new StoreSides("sized: tinyint and integer columns", "1,3,4,5", "$r.ti", "$r.i"));
        out.add(new StoreSides("sized: tinyint column and literal", "1,4", "$r.ti", "1"));
        out.add(new StoreSides("sized: real and double columns", "1,3,4,5", "$r.f4", "$r.f"));
        out.add(new StoreSides("sized: real column and literal", "1,4", "$r.f4", "1.0"));
        out.add(new StoreSides("sized: numeric columns of two scales", "1,3,4,5", "$r.n4", "$r.d"));
        out.add(new StoreSides("sized: numeric column and literal at another scale", "1,3", "$r.n4", "1D"));
        out.add(new StoreSides("sized: tinyint and numeric columns", "1,5", "$r.ti", "$r.n4"));
        out.add(new StoreSides("sized: char and varchar columns", "?", "$r.c5", "$r.s"));
        out.add(new StoreSides("sized: char column and literal", "?", "$r.c5", "'a'"));
        // (the same day: an enumeration mapped from a column's values, compared with the enumeration's value --
        // the mapping writes the match of the column against the source values 1 and 2, or 'a' and 'b'. An
        // Integer source value against a Float column is the mapping's own comparison: to rule)
        out.add(new StoreSides("mapped enumeration over an integer column", "1,2,4", "$r.e_i", "t::Num.ONE"));
        out.add(new StoreSides("mapped enumeration over a decimal column", "1,3", "$r.e_d", "t::Num.ONE"));
        out.add(new StoreSides("mapped enumeration over a string column", "1,2,4", "$r.e_s", "t::Num.ONE"));
        out.add(new StoreSides("mapped enumeration over a float column", "?", "$r.e_f", "t::Num.ONE"));
        // a column's value sought in a written list, asked as "the membership is true" so every place asks it: by
        // value within a family (a whole-number column among Decimals, a Decimal column among whole numbers or
        // Decimals at another scale), a date-time by its instant; a row whose column holds nothing is in no list
        out.add(new StoreSides("member: integer column in whole numbers", "1,2,4", "$r.i->in([1, 5])", "true"));
        out.add(new StoreSides("member: integer column in Decimals", "1,2,4", "$r.i->in([1.0D, 5.0D])", "true"));
        out.add(new StoreSides("member: decimal column in whole numbers", "1,3", "$r.d->in([1, 5])", "true"));
        out.add(new StoreSides("member: decimal column in Decimals at another scale", "2", "$r.d->in([1.5D, 7D])",
                "true"));
        out.add(new StoreSides("member: float column in Floats", "1,4", "$r.f->in([1.0, 2.0])", "true"));
        out.add(new StoreSides("member: string column in Strings", "1,2,4", "$r.s->in(['a', 'z'])", "true"));
        out.add(new StoreSides("member: day column in days", "1,2", "$r.day->in([%2020-01-01, %2019-01-01])",
                "true"));
        out.add(new StoreSides("member: date-time column in date-times", "2",
                "$r.at->in([%2020-01-01T10:00:00, %2019-01-01T10:00:00])", "true"));
        out.add(new StoreSides("member: date-time column in date-times written to the hour", "2",
                "$r.at->in([%2020-01-01T10, %2019-01-01T10])", "true"));
        out.add(new StoreSides("member: a column in a list of a column and a literal", "1,2,4",
                "$r.i->in([$r.id, 1])", "true"));
        return out;
    }

    /**
     * EVERY PAIR OF COLUMN KINDS (step 6B part 2, the store's grid): a whole-number, a Decimal, a Float, a String, a
     * day and a date-time column, each against each other. A whole number against a Decimal is by value; any other
     * two kinds are a compile error where the columns are written against one another, and inside a function whose
     * parameters are {@code Any} never equal -- but for the rows where both hold nothing, which are. The rows each
     * pair is true for are computed from the table's five rows (positions-store-model.txt).
     */
    private static void storeColumnPairs(List<StoreSides> out) {
        storeColumnPairs(out, false);
    }

    /** {@code member}: the pair's sides are the two columns' names, and an exact pair's expected rows carry {@code
     *  ;member=} and the rows a MEMBERSHIP is true for (the equality's, less the rows where both hold nothing: a
     *  value that is not there is in no table). */
    private static void storeColumnPairs(List<StoreSides> out, boolean member) {
        String[] names = {"i", "d", "f", "s", "day", "at"};
        String[] kinds = {"Integer", "Decimal", "Float", "String", "day", "date-time"};
        // (each column's five values, as numbers or texts that are equal where the values are; null: none)
        String[][] rows = {
                {"1", "1", null, "1", null}, {"1", "1.5", "1", null, null}, {"1", "1.5", null, "1", null},
                {"a", "a", null, "a", null}, {"d1", "d1", null, "d2", null}, {"t0", "t10", null, null, null}};
        for (int a = 0; a < names.length; a++) {
            for (int b = 0; b < names.length; b++) {
                if (a == b) {
                    continue;
                }
                boolean exact = a < 2 && b < 2;
                List<String> same = new ArrayList<>();
                List<String> bothNone = new ArrayList<>();
                for (int row = 0; row < 5; row++) {
                    String l = rows[a][row];
                    String r = rows[b][row];
                    if (l == null && r == null) {
                        bothNone.add(String.valueOf(row + 1));
                        same.add(String.valueOf(row + 1));
                    } else if (l != null && l.equals(r)) {
                        same.add(String.valueOf(row + 1));
                    }
                }
                List<String> held = new ArrayList<>(same);
                held.removeAll(bothNone);
                String expected = exact ? String.join(",", same) + (member ? ";member=" + String.join(",", held) : "")
                        : "N@" + String.join(",", bothNone);
                out.add(new StoreSides("columns: " + kinds[a] + " and " + kinds[b], expected,
                        member ? names[a] : "$r." + names[a], member ? names[b] : "$r." + names[b]));
            }
        }
    }

    private static List<StorePosition> storePositionList() {
        java.util.function.BinaryOperator<String> eq = (l, r) -> "(" + l + ") == (" + r + ")";
        String all = "t::R.all()";
        return List.of(
                new StorePosition("filter", false,
                        (l, r) -> "{|" + all + "->filter(r | " + eq.apply(l, r) + ")->project([r | $r.id], ['id'])}"),
                new StorePosition("filter-not", true,
                        (l, r) -> "{|" + all + "->filter(r | !(" + eq.apply(l, r) + "))->project([r | $r.id], ['id'])}"),
                new StorePosition("filter-not-equal", true,
                        (l, r) -> "{|" + all + "->filter(r | (" + l + ") != (" + r + "))->project([r | $r.id], ['id'])}"),
                new StorePosition("filter-and", false, (l, r) -> "{|" + all + "->filter(r | (" + eq.apply(l, r)
                        + ") && ($r.id > 0))->project([r | $r.id], ['id'])}"),
                new StorePosition("filter-if", false, (l, r) -> "{|" + all + "->filter(r | if(" + eq.apply(l, r)
                        + ", |true, |false))->project([r | $r.id], ['id'])}"),
                new StorePosition("filter-function-any", false,
                        (l, r) -> "{|" + all + "->filter(r | t::sameAny(" + l + ", " + r + "))->project([r | $r.id], ['id'])}"),
                new StorePosition("value", false, (l, r) -> "{|" + all + "->project([r | $r.id, r | " + eq.apply(l, r)
                        + "], ['id', 'same'])}"),
                new StorePosition("value-not", true, (l, r) -> "{|" + all + "->project([r | $r.id, r | !("
                        + eq.apply(l, r) + ")], ['id', 'same'])}"),
                new StorePosition("value-if", false, (l, r) -> "{|" + all + "->project([r | $r.id, r | if("
                        + eq.apply(l, r) + ", |true, |false)], ['id', 'same'])}"));
    }

    /** THE POSITION MATRIX OVER A STORE'S ROWS: a comparison that reads the row it stands in ({@code $r.i == $r.i2},
     *  a column against a literal, an empty value on either side), asked as a filter's condition and as a kept value,
     *  plain, negated, under {@code &&}, under {@code if} and inside a function, per database. {@code
     *  positions-store.tsv} holds each outcome; the report compares, per comparison, the rows each place says it is
     *  true for with one another and with the rows the rule gives. */
    private static void storePositions(Path out, ExecutorService[] pool, String text,
            @com.legend.base.Nullable Pattern only) throws IOException {
        long t0 = System.nanoTime();
        int runs = 0;
        Contexts contexts = new Contexts(db -> text.replace("%s", db.name()));
        Batch batch = new Batch();
        try (PrintWriter w = new PrintWriter(Files.newBufferedWriter(out.resolve("positions-store.tsv"),
                StandardCharsets.UTF_8))) {
            w.println("comparison\texpected\tleft\tright\tposition\tnegated\tdatabase\toutcome\tanswer");
            for (DatabaseType db : DATABASES) {
                if (!TestBackends.of(db).inProcess()) {
                    System.err.println("store positions: not run on " + db.name() + " (its rows are loaded the"
                            + " in-process way)");
                    continue;
                }
                for (StoreSides s : storeSidesList()) {
                    if (only != null && !only.matcher(s.id()).find()) {
                        continue;
                    }
                    for (StorePosition p : storePositionList()) {
                        String body = p.body().apply(s.left(), s.right());
                        batch.ask(() -> answer(contexts.of(db), body, db, "t::RT"),
                                o -> String.join("\t", s.id(), s.expected(), clean(s.left()), clean(s.right()), p.id(),
                                        String.valueOf(p.negated()), db.name(), o.kind(), clean(o.detail())));
                        runs++;
                    }
                }
            }
            batch.writeTo(w);
        }
        System.err.printf("store positions: %d runs in %.0f s%n", runs, (System.nanoTime() - t0) / 1e9);
    }

    /**
     * THE TABLE OPERATIONS (phase 1, 2026-11-29; the burn-down list's B2 and N5): two COLUMNS of the store's table
     * compared by an operation over tables, each body answering the ids of the rows the two columns are the same
     * in. Three kinds of place: a comparison WRITTEN over two tables' rows (a join's and an asOfJoin's condition); a
     * MEMBERSHIP of one column's value in the other's table ({@code in}, {@code equalAny}, {@code tdsContains} --
     * true for the same rows, less those where both hold nothing); and the two columns UNITED into one
     * ({@code concatenate}) and then grouped, deduplicated, partitioned or ranked, where the rule answers as it
     * does for values typed when the query runs. A pivot's keys are not asked: its answer's columns are data.
     */
    private static List<StoreSides> tableSidesList() {
        List<StoreSides> out = new ArrayList<>(List.of(
                new StoreSides("columns: two Integers", "1,5;member=1", "i", "i2"),
                new StoreSides("columns: two Strings", "1,5;member=1", "s", "s2")));
        storeColumnPairs(out, true);
        return out;
    }

    private static List<StorePosition> tablePositionList() {
        java.util.function.UnaryOperator<String> left = l -> "t::R.all()->project(~[id: r|$r.id, l: r|$r." + l + "])";
        java.util.function.UnaryOperator<String> right =
                r -> "t::R.all()->project(~[id2: r|$r.id, r: r|$r." + r + "])";
        java.util.function.BinaryOperator<String> united = (l, r) -> "t::R.all()->project(~[id: r|$r.id, v: r|$r." + l
                + "])->concatenate(t::R.all()->project(~[id: r|$r.id, v: r|$r." + r + "]))";
        java.util.function.BinaryOperator<String> ofItsRow =
                (r, column) -> right.apply(r) + "->filter(b|$b.id2 == $a.id)->select(~" + column + ")";
        String on = "{a, b | ($a.id == $b.id2) && ($a.l == $b.r)}";
        String ranked = "->groupBy(~id, ~m: x|$x.k : y|$y->max())->filter(x|$x.m == 1)->select(~id)}";
        return List.of(
                new StorePosition("table-join", false, (l, r) -> "{|" + left.apply(l) + "->join(" + right.apply(r)
                        + ", JoinKind.INNER, " + on + ")->select(~id)}"),
                // (over the table itself: a class's query under an asOfJoin is refused by name)
                new StorePosition("table-asof-join", false, (l, r) -> "{|#>{t::DB.R}#->select(~[ID, "
                        + l.toUpperCase(Locale.ROOT) + "])->rename(~ID, ~id)->rename(~" + l.toUpperCase(Locale.ROOT)
                        + ", ~l)->asOfJoin(#>{t::DB.R}#->select(~[ID, " + r.toUpperCase(Locale.ROOT)
                        + "])->rename(~ID, ~id2)->rename(~" + r.toUpperCase(Locale.ROOT) + ", ~r), {a, b | $a.id >= $b.id2}, "
                        + on + ")->filter(x | $x.id2->isNotEmpty())->select(~id)}"),
                new StorePosition("table-in", false, (l, r) -> "{|" + left.apply(l) + "->filter(a | $a.l->in("
                        + ofItsRow.apply(r, "r") + "))->select(~id)}"),
                new StorePosition("table-equalAny", false, (l, r) -> "{|" + left.apply(l)
                        + "->filter(a | $a.l->equalAny(" + ofItsRow.apply(r, "r") + "))->select(~id)}"),
                new StorePosition("table-tdsContains", false, (l, r) -> "{|t::R.all()->filter(r | $r->tdsContains([r | $r."
                        + l + "], t::R.all()->filter(x | $x.id == $r.id)->project([x|$x." + r
                        + "],['v'])))->project([r|$r.id],['id'])}"),
                new StorePosition("table-group-key", false, (l, r) -> "{|" + united.apply(l, r)
                        + "->groupBy(~[id, v], ~n: x|$x.id : y|$y->count())->filter(x|$x.n == 2)->select(~id)}"),
                new StorePosition("table-distinct", false, (l, r) -> "{|" + united.apply(l, r)
                        + "->distinct()->groupBy(~id, ~n: x|$x.id : y|$y->count())->filter(x|$x.n == 1)->select(~id)}"),
                new StorePosition("table-partition", false, (l, r) -> "{|" + united.apply(l, r)
                        + "->extend(over(~[id, v]), ~n:{p,w,r|$r.id}:y|$y->count())->filter(x|$x.n == 2)->select(~id)"
                        + "->distinct()}"),
                new StorePosition("table-rank-tie", false, (l, r) -> "{|" + united.apply(l, r)
                        + "->extend(over(~id, ~v->ascending()), ~k:{p,w,r|$p->rank($w,$r)})" + ranked),
                new StorePosition("table-dense-rank-tie", false, (l, r) -> "{|" + united.apply(l, r)
                        + "->extend(over(~id, ~v->ascending()), ~k:{p,w,r|$p->denseRank($w,$r)})" + ranked));
    }

    /**
     * THE COMPARISONS A MAPPING WRITES (phase 1, 2026-11-29; the burn-down list's B5): a mapping's join and a
     * mapping's filter over two columns of the store's table, written in the store's own language ({@code R.I =
     * R.F}), each asked as the ids of the rows it holds for. Two columns of one kind, or an Integer and a Decimal:
     * the rows the equality is true for, less those where both hold nothing (the database's own comparison). Two
     * kinds that are never equal by the rule are the mapping author's comparison in the database's language: not
     * plain from the rule, to rule. Not asked: a milestoned class's date filter, a graph fetch's parent-to-child
     * match and an object compared by its primary key (each needs a store of its own).
     */
    private static List<StoreSides> mappedSidesList() {
        String[][] pairs = {{"i_i2", "two Integer columns", "1"}, {"i_d", "an Integer and a Decimal column", "1"},
                {"s_s2", "two String columns", "1"}, {"i_f", "an Integer and a Float column", "?"},
                {"day_at", "a day and a date-time column", "?"}};
        String[] filtered = {"Fii", "Fid", "Fss", "Fif", "Fda"};
        List<StoreSides> out = new ArrayList<>();
        for (int i = 0; i < pairs.length; i++) {
            out.add(new StoreSides("mapping join: " + pairs[i][1], pairs[i][2], "{|t::R.all()->filter(r | $r.j_"
                    + pairs[i][0] + "->isNotEmpty())->project([r | $r.id], ['id'])}", ""));
            out.add(new StoreSides("mapping filter: " + pairs[i][1], pairs[i][2], "{|t::" + filtered[i]
                    + ".all()->project([r | $r.id], ['id'])}", ""));
        }
        return out;
    }

    private static void tablePositions(Path out, String text, @com.legend.base.Nullable Pattern only)
            throws IOException {
        long t0 = System.nanoTime();
        int runs = 0;
        Contexts contexts = new Contexts(db -> text.replace("%s", db.name()));
        runs += storeSection(out.resolve("positions-tables.tsv"), contexts, tableSidesList(), tablePositionList(),
                only);
        runs += storeSection(out.resolve("positions-mapped.tsv"), contexts, mappedSidesList(),
                List.of(new StorePosition("mapped", false, (l, r) -> l)), only);
        System.err.printf("table and mapped positions: %d runs in %.0f s%n", runs, (System.nanoTime() - t0) / 1e9);
    }

    private static int storeSection(Path file, Contexts contexts, List<StoreSides> sides,
            List<StorePosition> positions, @com.legend.base.Nullable Pattern only) throws IOException {
        int runs = 0;
        Batch batch = new Batch();
        try (PrintWriter w = new PrintWriter(Files.newBufferedWriter(file, StandardCharsets.UTF_8))) {
            w.println("comparison\texpected\tleft\tright\tposition\tnegated\tdatabase\toutcome\tanswer");
            for (DatabaseType db : DATABASES) {
                if (!TestBackends.of(db).inProcess()) {
                    continue;
                }
                for (StoreSides s : sides) {
                    if (only != null && !only.matcher(s.id()).find()) {
                        continue;
                    }
                    for (StorePosition p : positions) {
                        String body = p.body().apply(s.left(), s.right());
                        batch.ask(() -> answer(contexts.of(db), body, db, "t::RT"),
                                o -> String.join("\t", s.id(), s.expected(), clean(s.left()), clean(s.right()), p.id(),
                                        String.valueOf(p.negated()), db.name(), o.kind(), clean(o.detail())));
                        runs++;
                    }
                }
            }
            batch.writeTo(w);
        }
        return runs;
    }

    /** {@code body}'s answer on {@code db}: a body with no assert, which the test planner plans as a product query
     *  (as {@link #probes} runs its expressions). A refusal where it is planned is {@code REFUSED}. */
    private static Outcome answer(ModelContext ctx, String body, DatabaseType db) {
        return answer(ctx, body, db, StorelessRuntime.RUNTIME);
    }

    private static Outcome answer(ModelContext ctx, String body, DatabaseType db, String runtime) {
        // planned once: a refusal where it is planned is REFUSED, and that same plan is the one run, on a session this
        // measure opens (its judges are HOST or DATABASE, never BOTH: one session a plan); until 2026-12-08 runProgram
        // planned it again
        com.legend.testexecutionplan.TestPlan plan;
        try {
            plan = TestExecution.planBody(typed(ctx, body, List.of()), runtime,
                    ExecuteOptions.NONE.withJudgeMode(JudgeMode.HOST));
        } catch (Throwable t) {
            return outcomeOf(t, "REFUSED");
        }
        StringWriter answer = new StringWriter();
        try {
            try (var session = sessions(db, runtime).open(plan.session())) {
                TestExecution.runBody(plan, session,
                        null, NoEdgeRun.NONE, ExecuteOptions.NONE.withJudgeMode(JudgeMode.HOST),
                        new Output.JsonRows(answer));
            }
        } catch (Throwable t) {
            return outcomeOf(t, "ERROR");
        }
        return new Outcome("ANSWER", answer.toString());
    }

    private static final java.util.Set<String> COMPARING = java.util.Set.of("assertEquals", "assertNotEquals",
            "assertSameElements", "assertEq", "assertNotEq", "assertIs", "assertIsNot", "assertContains",
            "assertNotContains", "assertEqWithinTolerance", "equal", "eq", "is", "contains", "in", "indexOf");

    /** Each comparing call under {@code n} (an assert of a pair, or the product's {@code ==}, {@code eq},
     *  {@code contains}, {@code in}): its name and its two compared sides' static types. */
    private static void comparisons(com.legend.compiler.spec.typed.TypedSpec n,
            java.util.function.Consumer<String> sink) {
        String name = null;
        List<com.legend.compiler.spec.typed.TypedSpec> args = List.of();
        if (n instanceof com.legend.compiler.spec.typed.TypedNativeCall c) {
            name = c.callee().qualifiedName();
            args = c.args();
        } else if (n instanceof com.legend.compiler.spec.typed.TypedUserCall c) {
            name = c.callee().qualifiedName();
            args = c.args();
        }
        if (name != null) {
            String simple = name.substring(name.lastIndexOf(':') + 1);
            if (COMPARING.contains(simple) && args.size() >= 2) {
                sink.accept(simple + "\t" + args.get(0).info().type().typeName() + " | "
                        + args.get(1).info().type().typeName());
            }
        }
        for (com.legend.compiler.spec.typed.TypedSpec c : n.children()) {
            comparisons(c, sink);
        }
    }

    private static Outcome run(ModelContext ctx, String body, List<String> imports, String runtime, DatabaseType db,
            JudgeMode judge) {
        ExecuteOptions options = ExecuteOptions.NONE.withJudgeMode(judge);
        // planned once, as answer(...) above
        com.legend.testexecutionplan.TestPlan plan;
        try {
            plan = TestExecution.planBody(typed(ctx, body, imports), runtime, options);
        } catch (Throwable t) {
            return outcomeOf(t, "REFUSED");
        }
        int[] verdicts = {0, 0};
        try {
            try (var session = sessions(db, runtime).open(plan.session())) {
                TestExecution.runBody(plan, session,
                        new com.legend.testexecutionplan.AssertListener() {
                            @Override
                            public void verdict(String name, boolean pass, @com.legend.base.Nullable String detail) {
                                verdicts[pass ? 0 : 1]++;
                            }
                        }, NoEdgeRun.NONE, options, new Output.JsonRows(new StringWriter()));
            }
        } catch (Throwable t) {
            return outcomeOf(t, "ERROR");
        }
        return verdicts[0] == 1 && verdicts[1] == 0 ? new Outcome("PASS", "1 verdict")
                : new Outcome("ODD", verdicts[0] + " passing and " + verdicts[1] + " failing verdicts, no failure raised");
    }

    private static TypedQuery typed(ModelContext ctx, String body, List<String> imports) {
        ValueSpecification parsed = Compiler.parseQuery(body);
        List<ValueSpecification> statements = parsed instanceof LambdaFunction lf && lf.parameters().isEmpty()
                ? lf.body() : List.of(parsed);
        return Compiler.queryResolved(ctx, Compiler.resolveQuery(statements,
                new ImportScope(imports), ctx));
    }

    private static Outcome outcomeOf(Throwable t, String otherwise) {
        if (t instanceof AssertFailed f) {
            return f.unjudgedReason() != null ? new Outcome("UNJUDGED", f.unjudgedReason() + " | " + f.getMessage())
                    : new Outcome("FAIL", String.valueOf(f.getMessage()));
        }
        return new Outcome(otherwise, t.getClass().getSimpleName() + ": " + t.getMessage());
    }

    /** Whether a worker keeps ONE session for each database across its runs ({@code -Dmeasure.reuse=true}; the fast
     *  run): a storeless body loads nothing and leaves nothing, and opening a database for every run was most of a
     *  run's time (sampled 2026-11-28: the workers stood in DuckDB's start-up). A body that reads a store's tables
     *  always gets a database of its own. */
    private static final boolean REUSE = Boolean.getBoolean("measure.reuse");
    private static final ThreadLocal<Map<DatabaseType, com.legend.exec.Sessions.Session>> HELD = new ThreadLocal<>();

    private static SessionSource sessions(DatabaseType db, String runtime) {
        if (!REUSE || !runtime.equals(StorelessRuntime.RUNTIME)) {
            return new SessionSource.Fresh(TestBackends.of(db)::open);
        }
        // (each worker's own map, made at its first run; the sessions live as long as the measure's process)
        Map<DatabaseType, com.legend.exec.Sessions.Session> held = HELD.get();
        if (held == null) {
            held = new HashMap<>();
            HELD.set(held);
        }
        return SessionSource.given(held.computeIfAbsent(db,
                d -> com.legend.exec.Sessions.open(TestBackends.of(d)::open)));
    }

    /** How many runs go at once ({@code -Dmeasure.threads}; one unless said): with {@code -Dmeasure.backends=DuckDB}
     *  the fast run -- one database, every worker busy (the user, 2026-11-28: "Can we build a super fast one that
     *  runs in seconds against duckdb?"). The outcomes are written in the order they were asked, whatever the
     *  number of workers. */
    private static final int THREADS = Integer.getInteger("measure.threads", 1);

    /** A model compiled once for each database AND each worker: a compiled model is one worker's own. */
    private static final class Contexts {
        private final java.util.function.Function<DatabaseType, String> text;
        private final ThreadLocal<Map<DatabaseType, ModelContext>> mine = ThreadLocal.withInitial(HashMap::new);

        Contexts(java.util.function.Function<DatabaseType, String> text) {
            this.text = text;
        }

        ModelContext of(DatabaseType db) {
            return mine.get().computeIfAbsent(db, d -> Compiler.compileModel(text.apply(d)));
        }
    }

    /** Runs asked in an order and written in it, each under the one limit, {@link #THREADS} at a time. */
    private static final class Batch {
        private final ExecutorService workers = Executors.newFixedThreadPool(THREADS, daemon());
        private final List<Future<Outcome>> asked = new ArrayList<>();
        private final List<java.util.function.Function<Outcome, String>> lines = new ArrayList<>();

        void ask(java.util.concurrent.Callable<Outcome> work, java.util.function.Function<Outcome, String> line) {
            asked.add(workers.submit(work));
            lines.add(line);
        }

        void writeTo(PrintWriter w) {
            for (int i = 0; i < asked.size(); i++) {
                Outcome o;
                try {
                    o = asked.get(i).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                } catch (TimeoutException e) {
                    asked.get(i).cancel(true);
                    o = new Outcome("TIMEOUT", TIMEOUT_SECONDS + " s");
                } catch (java.util.concurrent.ExecutionException e) {
                    o = outcomeOf(e.getCause(), "ERROR");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    o = new Outcome("ERROR", "interrupted");
                }
                w.println(lines.get(i).apply(o));
            }
            w.flush();
            workers.shutdownNow();
        }
    }

    private static Outcome timed(ExecutorService[] pool, java.util.concurrent.Callable<Outcome> work) {
        Future<Outcome> f = pool[0].submit(work);
        try {
            return f.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            f.cancel(true);
            pool[0].shutdownNow();
            pool[0] = Executors.newSingleThreadExecutor(daemon());
            return new Outcome("TIMEOUT", TIMEOUT_SECONDS + " s");
        } catch (java.util.concurrent.ExecutionException e) {
            return outcomeOf(e.getCause(), "ERROR");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new Outcome("ERROR", "interrupted");
        }
    }

    private static java.util.concurrent.ThreadFactory daemon() {
        return r -> {
            Thread t = new Thread(r, "measure");
            t.setDaemon(true);
            return t;
        };
    }

    private static String modelOn(String model, DatabaseType db) {
        if (model.contains("%s")) {
            return model.replace("%s", db.name()).replace("%%", "%");
        }
        if (RUNTIME.matcher(model).find()) {
            // a model whose connection names one in-process database: run on each of the three
            return model.replaceAll("type:\\s*(" + NAMES + ")\\s*;", "type: " + db.name() + ";");
        }
        return StorelessRuntime.with(model.isBlank() ? "###Pure\n" : model, db);
    }

    private static String runtimeOf(String declared, String model) {
        Matcher m = RUNTIME.matcher(declared);
        return m.find() ? m.group(1) : StorelessRuntime.RUNTIME;
    }

    private static String clean(@com.legend.base.Nullable String s) {
        String t = String.valueOf(s).replace("\t", " ").replace("\r", "").replace("\n", "\\n");
        return t.length() > 400 ? t.substring(0, 400) + "..." : t;
    }

    private static List<Body> read(Path in) throws IOException {
        List<Body> out = new ArrayList<>();
        List<String> lines = Files.readAllLines(in, StandardCharsets.UTF_8);
        for (String line : lines.subList(1, lines.size())) {
            String[] f = line.split("\t", -1);
            out.add(new Body(f[0], f[2], f[3].isEmpty() ? List.of() : List.of(f[3].split(",")), unesc(f[4]),
                    unesc(f[5]), unesc(f[6])));
        }
        return out;
    }

    private static String unesc(String s) {
        StringBuilder b = new StringBuilder();
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '\\' && i + 1 < s.length()) {
                char n = s.charAt(++i);
                b.append(n == 'n' ? '\n' : n == 't' ? '\t' : n);
            } else {
                b.append(c);
            }
        }
        return b.toString();
    }
}
