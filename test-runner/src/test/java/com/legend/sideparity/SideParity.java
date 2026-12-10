// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.sideparity;

import com.legend.TypedQuery;
import com.legend.base.Nullable;
import com.legend.builtin.NativeFn;
import com.legend.compiler.spec.AssertLift;
import com.legend.compiler.spec.AssertMessages;
import com.legend.compiler.spec.typed.Calls;
import com.legend.compiler.spec.typed.FreeVars;
import com.legend.compiler.spec.typed.Lets;
import com.legend.compiler.spec.typed.TypedCBoolean;
import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedJudgedAtEdge;
import com.legend.compiler.spec.typed.TypedLet;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedPrinted;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedSubst;
import com.legend.compiler.spec.typed.TypedUserCall;
import com.legend.executionplan.ExecutionPlan;
import com.legend.executionplan.PlanJson;
import com.legend.json.Json;
import com.legend.model.FunctionId;
import com.legend.planner.QueryDoor;
import com.legend.testdoor.ExecuteOptions;
import com.legend.testdoor.TestExecution;
import com.legend.testexecutionplan.TestPlan;
import com.legend.testexecutionplan.TestPlanJson;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Measures whether a test sends the product's own statement for each side of its asserts.
 *
 * <p>A side is an argument of an assert that stands at a statement's root of a test body, its failure message left
 * out. Each side is planned twice. Once inside the body, as the test door plans it
 * ({@link TestExecution#planBody}). Once alone, as a product query: the lets the side reads, then the side as the
 * query's answer ({@link TypedQuery#executionPlan}). The product's answering statement is then looked for among the
 * statements the test plan holds.
 *
 * <p>A body may run an {@code execute(...)} at a let and assert on what it answered. The product's query door plans
 * no such program: a query reads an {@code execute(...)} inline ({@link QueryDoor.TestOnly#LET_EXECUTE}). So the
 * product is asked the side as its door takes it: the run's {@code execute(...)} written where the side reads the
 * let ({@link TypedSubst}). The statement the test sends at the let itself is not measured: the product has no
 * statement of its own to compare it with.
 *
 * <p>Planning only: it opens no session and sends nothing. It judges nothing: a side that is not
 * {@link Verdict#IDENTICAL} is a measurement, never a failure.
 *
 * <p>Its limits. An assert inside a branch or a function is not read, nor is one that is neither judged at the edge
 * nor of a {@link NativeFn.Verdict} family (an {@code assertError}). A side the host judge splits further before it
 * reads it (the two operands of a condition's {@code ==}) is measured whole. A statement is matched by its text
 * alone, so two plans that send the same text to different targets count as the same statement. A side the product
 * answers with a value its plan wrote is compared with the values the test plan wrote, by type and cells, and never
 * with a statement the test plan may send for it.
 */
public final class SideParity {

    private SideParity() {
    }

    /** What the search for the product's statement found. */
    public enum Verdict {
        /** The test plan holds the product's statement, character for character. */
        IDENTICAL,
        /**
         * The test plan holds the product's statement once both number their instances from one. A planner numbers the
         * instances a program makes in the program's order, and the side alone is a shorter program than the body.
         */
        RENUMBERED,
        /** The product's statement is a part of a longer statement of the test plan. */
        CONTAINED,
        /** The product plans a statement that the test plan holds nowhere. */
        DIFFERENT,
        /**
         * The product sends no statement for the side: its plan wrote the value (a String or a Boolean the program
         * wrote, or one the compiler folded an expression to), and the test plan holds the same value, written.
         */
        CONSTANT_IDENTICAL,
        /** The product's plan wrote the side's value and the test plan holds no such written value. */
        CONSTANT_DIFFERENT,
        /** The product's plan for the side answers nothing. Not compared. */
        NO_ANSWER,
        /** The product's planner refuses the side. */
        PRODUCT_REFUSES,
        /** The test door refuses the body, so there is no test plan to search. */
        TEST_REFUSES,
        /** No statement at the body's root is an assert this measure reads: one row for the body. Not compared. */
        NO_SIDE
    }

    /**
     * One side's measurement.
     *
     * @param test      the test's name
     * @param statement the assert's place in the body, from 0; -1 for a body's one row ({@link Verdict#TEST_REFUSES},
     *                  {@link Verdict#NO_SIDE})
     * @param family    the assert's function, by its bare name; with {@link #AT_THE_EDGE} after it for an assert a
     *                  compatibility door judges at the edge
     * @param side      the side's place among the assert's arguments, from 0
     * @param type      the side's type, as the type-checker names its kind
     * @param shape     the side's root node in the typed tree
     * @param readsARun whether the side reads a run at a let, so the product was asked it with the run inline
     * @param note      a refusal's first line, where the nearest statement of the test plan parts from the product's,
     *                  or the root statements of a body with no side
     */
    public record Side(String test, int statement, String family, int side, String type, String shape,
            boolean readsARun, Verdict verdict, String note) {

        /** This side as one tab-separated line. */
        public String line() {
            String n = note.replace('\n', ' ').replace('\t', ' ');
            return String.join("\t", test, Integer.toString(statement), family, Integer.toString(side), type, shape,
                    readsARun ? "reads a run" : "-", verdict.name(),
                    n.length() > 300 ? n.substring(0, 300) + "..." : n);
        }
    }

    /** What follows the name of an assert that a compatibility door judges at the edge, in {@link Side#family}. */
    public static final String AT_THE_EDGE = " at the edge";

    /** The note of a constant side that the program wrote as a literal. */
    public static final String WRITTEN = "a literal the program wrote";

    /** What starts the note of a constant side the compiler folded an expression to; the expression's root follows. */
    public static final String FOLDED = "the compiler folded ";

    /** A value a plan wrote, with nothing sent: its type and its cells as the plan's written form holds them. */
    private record Constant(Json.Node type, Json.Node cells) {
    }

    /**
     * Every side of {@code body}'s root asserts, measured on {@code runtime} under {@code options}' judge. Never empty:
     * a body the test door refuses, or one with no side, is one row.
     */
    public static List<Side> measure(String test, TypedQuery body, @Nullable String runtime, ExecuteOptions options) {
        TestPlan plan;
        try {
            plan = TestExecution.planBody(body, runtime, options);
        } catch (RuntimeException e) {
            return List.of(refused(test, e));
        }
        Json.Node written = Json.parse(TestPlanJson.write(plan), DEEP);
        Set<String> sent = new LinkedHashSet<>();
        Set<Constant> constants = new HashSet<>();
        held(written, sent, constants);
        List<Side> out = new ArrayList<>();
        for (Asked asked : asked(body, runtime)) {
            out.add(measured(test, asked, body, runtime, options, sent, constants));
        }
        return out.isEmpty() ? List.of(new Side(test, -1, "", -1, "", "", false, Verdict.NO_SIDE, rootsOf(body)))
                : out;
    }

    /** What stands at each root statement of {@code body}: a call's function by its bare name, or the node's kind. */
    private static String rootsOf(TypedQuery body) {
        Set<String> roots = new LinkedHashSet<>();
        for (TypedSpec statement : AssertLift.lift(body.body())) {
            roots.add(named(Lets.bare(statement)));
        }
        return "at its root: " + String.join(", ", roots);
    }

    /** {@code root} by name: a call's function by its bare name, or the node's kind. */
    private static String named(TypedSpec root) {
        FunctionId callee = Calls.calleeIdOf(root);
        if (callee == null) {
            return root.getClass().getSimpleName();
        }
        String name = callee.qualified().substring(callee.qualified().lastIndexOf(':') + 1);
        return name.contains("_") ? name.substring(0, name.indexOf('_')) : name;
    }

    /** One side the product is asked to plan alone, with the lets it reads; {@code runs} names those of the lets that
     *  are runs. */
    private record Asked(int at, String family, int side, TypedSpec spec, List<TypedLet> lets, Set<String> runs) {

        /** The product's query: the lets that are no run, then the spec, each run written where its let is read. */
        List<TypedSpec> program() {
            Map<String, TypedSpec> inline = new HashMap<>();
            List<TypedSpec> program = new ArrayList<>();
            for (TypedLet let : lets) {
                TypedSpec value = TypedSubst.apply(let.value(), inline);
                if (runs.contains(let.name())) {
                    inline.put(let.name(), value);
                } else {
                    program.add(new TypedLet(let.name(), value, let.info()));
                }
            }
            program.add(TypedSubst.apply(spec, inline));
            return program;
        }
    }

    private static List<Asked> asked(TypedQuery body, @Nullable String runtime) {
        QueryDoor.Scan scan = new QueryDoor.Scan(body, runtime);
        List<TypedSpec> statements = AssertLift.lift(body.body());
        Set<String> runs = new HashSet<>();
        List<Asked> out = new ArrayList<>();
        for (int at = 0; at < statements.size(); at++) {
            List<TypedSpec> before = statements.subList(0, at);
            if (statements.get(at) instanceof TypedLet let
                    && scan.kinds(let).contains(QueryDoor.TestOnly.LET_EXECUTE)) {
                runs.add(let.name());
                continue;
            }
            TypedSpec root = Lets.bare(statements.get(at));
            List<TypedSpec> sides = sidesOf(root, body);
            for (int s = 0; s < sides.size(); s++) {
                out.add(asked(at, familyOf(root), s, sides.get(s) instanceof TypedPrinted p ? p.operand()
                        : sides.get(s), before, runs));
            }
        }
        return out;
    }

    private static Asked asked(int at, String family, int side, TypedSpec spec, List<TypedSpec> before,
            Set<String> runs) {
        List<TypedLet> lets = letsReadBy(spec, before);
        Set<String> read = new HashSet<>();
        for (TypedLet let : lets) {
            if (runs.contains(let.name())) {
                read.add(let.name());
            }
        }
        return new Asked(at, family, side, spec, lets, read);
    }

    /**
     * {@code body}'s test plan and the product's statement for each side, in full: what {@link #measure} compared, for
     * a reader who wants to see why a side is not {@link Verdict#IDENTICAL}.
     */
    public static String explain(String test, TypedQuery body, @Nullable String runtime, ExecuteOptions options) {
        StringBuilder out = new StringBuilder("== ").append(test).append('\n');
        TestPlan plan;
        try {
            plan = TestExecution.planBody(body, runtime, options);
        } catch (RuntimeException e) {
            return out.append("the test door refuses it: ").append(firstLine(e)).append('\n').toString();
        }
        for (Asked asked : asked(body, runtime)) {
            out.append("-- ").append(asked.family()).append(" at statement ").append(asked.at()).append(", side ")
                    .append(asked.side()).append(", the product's plan:\n");
            try {
                out.append(PlanJson.write(productPlan(asked, body, runtime, options)));
            } catch (RuntimeException e) {
                out.append("the product refuses it: ").append(firstLine(e));
            }
            out.append('\n');
        }
        return out.append("-- the test plan:\n").append(TestPlanJson.write(plan)).append('\n').toString();
    }

    private static ExecutionPlan productPlan(Asked asked, TypedQuery body, @Nullable String runtime,
            ExecuteOptions options) {
        return body.withBody(asked.program()).withOptions(options.planning().options())
                .executionPlan(runtime, options.planning().features());
    }

    /** The one row of a body that has no test plan: the test door, or a door before it, refused it with {@code e}. */
    public static Side refused(String test, RuntimeException e) {
        return new Side(test, -1, "", -1, "", "", false, Verdict.TEST_REFUSES, firstLine(e));
    }

    private static Side measured(String test, Asked asked, TypedQuery body, @Nullable String runtime,
            ExecuteOptions options, Set<String> sent, Set<Constant> constants) {
        Verdict verdict;
        String note = "";
        try {
            ExecutionPlan product = productPlan(asked, body, runtime, options);
            if (!product.answers()) {
                verdict = Verdict.NO_ANSWER;
            } else if (!product.sendsTheAnswer()) {
                Set<Constant> wrote = new HashSet<>();
                held(Json.parse(PlanJson.write(product), DEEP), new HashSet<>(), wrote);
                verdict = constants.containsAll(wrote) ? Verdict.CONSTANT_IDENTICAL : Verdict.CONSTANT_DIFFERENT;
                note = asked.spec() instanceof TypedCString || asked.spec() instanceof TypedCBoolean ? WRITTEN
                        : FOLDED + named(asked.spec());
            } else {
                String statement = product.answerSql().statement();
                verdict = found(statement, sent);
                note = verdict == Verdict.DIFFERENT ? partingFrom(statement, sent) : "";
            }
        } catch (RuntimeException e) {
            verdict = Verdict.PRODUCT_REFUSES;
            note = firstLine(e);
        }
        return new Side(test, asked.at(), asked.family(), asked.side(),
                asked.spec().info().type().getClass().getSimpleName(), asked.spec().getClass().getSimpleName(),
                !asked.runs().isEmpty(), verdict, note);
    }

    /**
     * What looking for {@code statement}, the product's, among {@code held}, a test plan's statements, finds:
     * {@link Verdict#IDENTICAL}, {@link Verdict#RENUMBERED}, {@link Verdict#CONTAINED} or {@link Verdict#DIFFERENT},
     * the first that holds.
     */
    public static Verdict found(String statement, Set<String> held) {
        if (held.contains(statement)) {
            return Verdict.IDENTICAL;
        }
        String renumbered = renumbered(statement);
        for (String each : held) {
            if (renumbered(each).equals(renumbered)) {
                return Verdict.RENUMBERED;
            }
        }
        for (String each : held) {
            if (each.contains(statement)) {
                return Verdict.CONTAINED;
            }
        }
        return Verdict.DIFFERENT;
    }

    /** An instance's number as a statement carries it: the planner writes instance {@code n} as the text
     *  {@code 'o<n>'}. */
    private static final Pattern INSTANCE_NUMBER = Pattern.compile("'o(\\d+)'");

    /** {@code statement} with the numbers its instances carry ({@code 'o3'}) replaced by their order of appearance. */
    private static String renumbered(String statement) {
        Map<String, Integer> order = new HashMap<>();
        Matcher numbers = INSTANCE_NUMBER.matcher(statement);
        StringBuilder out = new StringBuilder();
        while (numbers.find()) {
            numbers.appendReplacement(out, "'o#" + order.computeIfAbsent(numbers.group(1), k -> order.size() + 1)
                    + "'");
        }
        return numbers.appendTail(out).toString();
    }

    /** The sides of the assert at {@code root}: its arguments without its failure message; none where {@code root} is
     *  no assert. */
    private static List<TypedSpec> sidesOf(TypedSpec root, TypedQuery body) {
        if (root instanceof TypedJudgedAtEdge judged) {
            return judged.compared();
        }
        Optional<NativeFn.Verdict> fn = NativeFn.Verdict.of(Calls.calleeIdOf(root));
        if (fn.isEmpty() || fn.get() == NativeFn.Verdict.TO_CSV) {
            return List.of();
        }
        AssertMessages.Split split = AssertMessages.split(root, body.specs());
        TypedSpec base = split == null ? root : split.base();
        if (base instanceof TypedUserCall user) {
            return user.args();
        }
        if (base instanceof TypedNativeCall call) {
            return call.args();
        }
        throw new IllegalStateException("an assert that is no call: " + base.getClass().getSimpleName());
    }

    private static String familyOf(TypedSpec root) {
        if (root instanceof TypedJudgedAtEdge judged) {
            return judged.name().substring(judged.name().lastIndexOf(':') + 1) + AT_THE_EDGE;
        }
        return NativeFn.Verdict.of(Calls.calleeIdOf(root)).map(NativeFn.Verdict::bareName).orElse("");
    }

    /** The lets of {@code before} that {@code spec} reads, directly or through another let, in the body's order. */
    private static List<TypedLet> letsReadBy(TypedSpec spec, List<TypedSpec> before) {
        Set<String> reads = new HashSet<>(FreeVars.of(spec));
        List<TypedLet> lets = new ArrayList<>();
        for (int i = before.size() - 1; i >= 0; i--) {
            if (before.get(i) instanceof TypedLet let && reads.contains(let.name())) {
                lets.add(0, let);
                reads.addAll(FreeVars.of(let.value()));
            }
        }
        return lets;
    }

    private static final Json.Config DEEP = new Json.Config(4096);

    /** Everything a plan's written form holds, wherever it holds it: each {@code statement} field into
     *  {@code statements}, and each constant node (its first column's type, its cells) into {@code constants}. */
    private static void held(Json.Node node, Set<String> statements, Set<Constant> constants) {
        if (node instanceof Json.Obj object) {
            if (object.fields().get("_type") instanceof Json.Str kind && kind.value().equals("constant")
                    && object.fields().get("columns") instanceof Json.Arr columns && !columns.items().isEmpty()
                    && columns.items().get(0) instanceof Json.Obj column) {
                constants.add(new Constant(column.fields().get("type"), object.fields().get("cells")));
            }
            object.fields().forEach((name, value) -> {
                if (name.equals("statement") && value instanceof Json.Str text) {
                    statements.add(text.value());
                } else {
                    held(value, statements, constants);
                }
            });
        } else if (node instanceof Json.Arr array) {
            array.items().forEach(each -> held(each, statements, constants));
        }
    }

    /** Where the statement of {@code held} that shares the longest start with {@code statement} parts from it: the
     *  two texts around that place, the product's first. */
    private static String partingFrom(String statement, Set<String> held) {
        String nearest = "";
        int shared = -1;
        for (String each : held) {
            int at = sharedStart(statement, each);
            if (at > shared) {
                shared = at;
                nearest = each;
            }
        }
        if (shared <= 0) {
            return "no statement of the test plan starts as the product's does: " + cut(statement, 0);
        }
        return "at " + shared + ": " + cut(statement, shared) + " | " + cut(nearest, shared);
    }

    private static int sharedStart(String a, String b) {
        int at = 0;
        while (at < Math.min(a.length(), b.length()) && a.charAt(at) == b.charAt(at)) {
            at++;
        }
        return at;
    }

    private static String cut(String text, int at) {
        int from = Math.max(0, at - 40);
        return (from > 0 ? "..." : "") + text.substring(from, Math.min(text.length(), at + 80));
    }

    private static String firstLine(RuntimeException e) {
        String message = String.valueOf(e.getMessage());
        int end = message.indexOf('\n');
        return e.getClass().getSimpleName() + ": " + (end < 0 ? message : message.substring(0, end));
    }

    /** The bodies measured and those with a {@link Verdict#DIFFERENT} row; the counts of {@code sides} by verdict,
     *  apart for the sides that read a run; then by family and verdict; the constant sides, by what the compiler
     *  folded; then the refusals by reason. */
    public static String summary(List<Side> sides) {
        Map<Verdict, Integer> plain = new EnumMap<>(Verdict.class);
        Map<Verdict, Integer> readingARun = new EnumMap<>(Verdict.class);
        Map<String, Integer> byFamily = new TreeMap<>();
        Map<String, Integer> refusals = new TreeMap<>();
        Set<String> tests = new HashSet<>();
        Set<String> differing = new HashSet<>();
        Map<String, Integer> folded = new TreeMap<>();
        Map<String, int[]> sent = new HashMap<>();
        int refused = 0;
        int sideless = 0;
        int literals = 0;
        for (Side side : sides) {
            tests.add(side.test());
            refused += side.verdict() == Verdict.TEST_REFUSES ? 1 : 0;
            sideless += side.verdict() == Verdict.NO_SIDE ? 1 : 0;
            boolean constant = side.verdict() == Verdict.CONSTANT_IDENTICAL
                    || side.verdict() == Verdict.CONSTANT_DIFFERENT;
            if (side.statement() >= 0) {
                int[] counts = sent.computeIfAbsent(side.test(), k -> new int[2]);
                counts[constant ? 0 : 1]++;
            }
            if (constant && side.note().startsWith(FOLDED)) {
                folded.merge(side.note().substring(FOLDED.length()), 1, Integer::sum);
            } else if (constant) {
                literals++;
            }
            (side.readsARun() ? readingARun : plain).merge(side.verdict(), 1, Integer::sum);
            byFamily.merge(side.family() + "\t" + side.verdict(), 1, Integer::sum);
            if (side.verdict() == Verdict.DIFFERENT) {
                differing.add(side.test());
            }
            if (side.verdict() == Verdict.PRODUCT_REFUSES || side.verdict() == Verdict.TEST_REFUSES) {
                String reason = side.note().length() > 110 ? side.note().substring(0, 110) : side.note();
                refusals.merge(side.verdict() + "\t" + reason, 1, Integer::sum);
            }
        }
        StringBuilder out = new StringBuilder();
        out.append("bodies=").append(tests.size()).append(" refused whole=").append(refused)
                .append(" with no side=").append(sideless).append(" sides=")
                .append(sides.size() - refused - sideless).append(" bodies with a DIFFERENT side=")
                .append(differing.size()).append('\n');
        plain.forEach((k, n) -> out.append(k).append('\t').append(n).append('\n'));
        out.append("-- of the sides that read a run\n");
        readingARun.forEach((k, n) -> out.append(k).append('\t').append(n).append('\n'));
        out.append("-- by family\n");
        byFamily.forEach((k, n) -> out.append(k).append('\t').append(n).append('\n'));
        out.append("-- constant sides: ").append(literals).append(" literals the program wrote, ")
                .append(folded.values().stream().mapToInt(Integer::intValue).sum())
                .append(" the compiler folded; bodies whose every side is a constant=")
                .append(sent.values().stream().filter(c -> c[1] == 0).count())
                .append("; folded, by the expression's root\n");
        folded.entrySet().stream().sorted((a, b) -> b.getValue() - a.getValue())
                .forEach(e -> out.append(e.getValue()).append('\t').append(e.getKey()).append('\n'));
        out.append("-- refusals by reason\n");
        refusals.entrySet().stream().sorted((a, b) -> b.getValue() - a.getValue())
                .forEach(e -> out.append(e.getValue()).append('\t').append(e.getKey()).append('\n'));
        return out.toString();
    }
}
