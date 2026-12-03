// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import static org.junit.jupiter.api.Assertions.assertFalse;

import com.tngtech.archunit.core.domain.JavaAccess;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaField;
import com.tngtech.archunit.core.domain.JavaModifier;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * THE ONE-SEAM SCOREBOARD, A SPIKE (the one-seam goal's amendment, AGENTS.md, 2026-12-03; the user: "yes to both"): the
 * number the amended goal is proven by, measured from the compiled classes -- for every hook type, the calls into it
 * FROM OUTSIDE ITS PLACE -- beside what the first guard ({@link OneSeamLedgerTest}) could not see (its independent
 * audit, {@code docs/records/edition-homework/handoff-2026-12-03/audit-batch-a-2026-12-03.md}): the concrete types the
 * edge subclasses, a call through a method reference, the function values the edge hands the core and the test runner,
 * where a hook is carried and passed along, and how many ways lead into each place.
 *
 * <p>It PINS NOTHING and asserts nothing of the product: it writes its measure (the test's undeclared outputs,
 * {@code one-seam-scoreboard.txt}, and the log). What it measures becomes the guard once the user rules on the
 * definition it shows to work.
 */
class OneSeamScoreboardTest {

    /** The five places of the goal's table. */
    enum Place { TYPE_CHECKER, DOOR_INPUT, PRESENTER, AFTER_INLINING, HARNESS }

    /** A hook type's place: which of the five, and the ONE class that may call it. */
    record Placed(Place place, String placeClass) {
    }

    /** THE PROPOSAL this spike measures (nothing here is ruled): each hook type that has a place, with the one class
     *  that calls it there. A hook type not listed has no place yet: every call into it is from outside. */
    static final Map<String, Placed> PLACES = Map.ofEntries(
            // the type-checker: its reader reads the edition rows; the typer applies the comparison rule
            Map.entry("com.legend.compiler.spec.edition.EditionRows",
                    new Placed(Place.TYPE_CHECKER, "com.legend.compiler.spec.edition.EditionRules")),
            Map.entry("com.legend.compiler.spec.CrossTypeRule",
                    new Placed(Place.TYPE_CHECKER, "com.legend.compiler.spec.Typer")),
            // the planner's one step after inlining
            Map.entry("com.legend.planner.AfterInlining",
                    new Placed(Place.AFTER_INLINING, "com.legend.planner.StepAfterInlining")),
            // the presenter: the product's streaming writer, called where rows are batched to it; an error's words
            Map.entry("com.legend.result.ResultSink", new Placed(Place.PRESENTER, "com.legend.result.Batcher")),
            Map.entry("com.legend.error.ErrorRecord$Words", new Placed(Place.PRESENTER, "com.legend.error.ErrorRecord")),
            // the door: which doors a server serves
            Map.entry("com.legend.server.LegendHttpServer$Mount",
                    new Placed(Place.DOOR_INPUT, "com.legend.server.LegendHttpServer")),
            Map.entry("com.legend.server.LegendHttpServer$Routes",
                    new Placed(Place.DOOR_INPUT, "com.legend.server.LegendHttpServer")),
            Map.entry("com.legend.server.MountProvider",
                    new Placed(Place.DOOR_INPUT, "com.legend.server.LegendHttpServer")),
            // the harness's door table, at the test runner's run entry
            Map.entry("com.legend.test.Audience", new Placed(Place.HARNESS, "com.legend.test.PureTestRunner")));

    static boolean inEdge(String name) {
        return OneSeamLedgerTest.inEdge(name);
    }

    static boolean ours(String name) {
        return name.startsWith("com.legend.") || name.startsWith("planner.");
    }

    /** One call into a hook: where it is written, what it calls, and how (a call, or a method reference). */
    record Site(String callerClass, String caller, int line, String target, boolean reference) {
        String text() {
            return callerClass + "#" + caller + ":" + line + " -> " + target + (reference ? " (a method reference)" : "");
        }
    }

    /** The hook types the first guard finds, and the CONCRETE types outside the edge that an edge class extends (the
     *  first guard counts an abstract superclass alone: {@code compat.HarnessText}'s subclasses of the product's DuckDB
     *  and Postgres writers were unseen). */
    static Map<String, String> hookTypes(JavaClasses classes, Map<String, ConstantPools.Pool> pools) {
        Map<String, String> out = new TreeMap<>();
        for (String h : OneSeamLedgerTest.hooks(classes, pools)) {
            out.put(h, "implemented by the edge");
        }
        for (JavaClass c : classes) {
            if (!inEdge(c.getName())) {
                continue;
            }
            for (JavaClass sup : c.getAllRawSuperclasses()) {
                if (sup.getName().startsWith("com.legend.") && !inEdge(sup.getName())
                        && !sup.getModifiers().contains(JavaModifier.ABSTRACT)) {
                    out.merge(sup.getName(), "a concrete type the edge subclasses (" + c.getSimpleName() + ")",
                            (a, b) -> a.contains("concrete") ? a : a + "; " + b);
                }
            }
        }
        return out;
    }

    /** Every call and method reference written outside the edge to a method of a hook type (the type's own
     *  implementers' calls to themselves left out, as the first guard leaves them). */
    static Map<String, List<Site>> sites(JavaClasses classes, Set<String> hooks) {
        Map<String, List<Site>> out = new TreeMap<>();
        hooks.forEach(h -> out.put(h, new ArrayList<>()));
        for (JavaClass c : classes) {
            if (inEdge(c.getName()) || !ours(c.getName())) {
                continue;
            }
            List<JavaAccess<?>> all = new ArrayList<>(c.getMethodCallsFromSelf());
            int calls = all.size();
            all.addAll(c.getMethodReferencesFromSelf());
            for (int i = 0; i < all.size(); i++) {
                JavaAccess<?> a = all.get(i);
                String owner = a.getTargetOwner().getName();
                if (hooks.contains(owner) && !c.getName().equals(owner) && !c.isAssignableTo(owner)) {
                    out.get(owner).add(new Site(c.getName(), a.getOrigin().getName(), a.getLineNumber(), a.getName(),
                            i >= calls));
                }
            }
        }
        return out;
    }

    /** The methods of {@code placeClass} that reach {@code hook}: those that call it, and those of the same class that
     *  call one of those (to a fixed point). */
    static Set<String> reaching(JavaClasses classes, String placeClass, String hook) {
        Set<String> out = new TreeSet<>();
        if (!classes.contain(placeClass)) {
            return out;
        }
        JavaClass p = classes.get(placeClass);
        // (lambdas and inner classes of the place are the place's own code)
        List<JavaClass> own = new ArrayList<>();
        for (JavaClass c : classes) {
            if (c.getName().equals(placeClass) || c.getName().startsWith(placeClass + "$")) {
                own.add(c);
            }
        }
        boolean grew = true;
        while (grew) {
            grew = false;
            for (JavaClass c : own) {
                List<JavaAccess<?>> all = new ArrayList<>(c.getMethodCallsFromSelf());
                all.addAll(c.getMethodReferencesFromSelf());
                for (JavaAccess<?> a : all) {
                    String target = a.getTargetOwner().getName() + "#" + a.getName();
                    boolean reaches = a.getTargetOwner().getName().equals(hook) || out.contains(target);
                    if (reaches && out.add(a.getOrigin().getOwner().getName() + "#" + a.getOrigin().getName())) {
                        grew = true;
                    }
                }
            }
        }
        return out;
    }

    /** The ways into a place: the calls written in ANOTHER class (outside the edge) to a method of the place that
     *  reaches the hook. */
    static List<Site> waysIn(JavaClasses classes, String placeClass, Set<String> reaching) {
        List<Site> out = new ArrayList<>();
        for (JavaClass c : classes) {
            if (inEdge(c.getName()) || !ours(c.getName()) || c.getName().equals(placeClass)
                    || c.getName().startsWith(placeClass + "$")) {
                continue;
            }
            List<JavaAccess<?>> all = new ArrayList<>(c.getMethodCallsFromSelf());
            int calls = all.size();
            all.addAll(c.getMethodReferencesFromSelf());
            for (int i = 0; i < all.size(); i++) {
                JavaAccess<?> a = all.get(i);
                if (reaching.contains(a.getTargetOwner().getName() + "#" + a.getName())) {
                    out.add(new Site(c.getName(), a.getOrigin().getName(), a.getLineNumber(),
                            a.getTargetOwner().getSimpleName() + "." + a.getName(), i >= calls));
                }
            }
        }
        return out;
    }

    /** THROUGH A WRAPPER, as the first guard counts it: a static method outside the edge and outside the hook's place
     *  that calls the hook is a gate ({@code EngineTextGates.isRoot}); each call of it from ANOTHER class is a place
     *  where behaviour differs, so it is a call from outside too. One level, static only -- the first guard's rule,
     *  kept so the two measures compare. */
    static List<Site> throughWrappers(JavaClasses classes, String hook, @com.legend.base.Nullable String placeClass) {
        Set<String> wrappers = new TreeSet<>();
        for (JavaClass c : classes) {
            if (inEdge(c.getName()) || !ours(c.getName()) || atPlace(c.getName(), placeClass)
                    || c.getName().equals(hook) || c.isAssignableTo(hook)) {
                continue;
            }
            for (JavaAccess<?> a : c.getMethodCallsFromSelf()) {
                if (a.getTargetOwner().getName().equals(hook)
                        && a.getOrigin() instanceof com.tngtech.archunit.core.domain.JavaMethod m
                        && m.getModifiers().contains(JavaModifier.STATIC)) {
                    wrappers.add(m.getFullName());
                }
            }
        }
        List<Site> out = new ArrayList<>();
        for (JavaClass c : classes) {
            if (inEdge(c.getName()) || !ours(c.getName()) || atPlace(c.getName(), placeClass)) {
                continue;
            }
            for (JavaAccess<?> a : c.getMethodCallsFromSelf()) {
                if (a.getTarget() instanceof com.tngtech.archunit.core.domain.AccessTarget.CodeUnitAccessTarget t
                        && wrappers.contains(t.getFullName()) && !a.getTargetOwner().getName().equals(c.getName())) {
                    out.add(new Site(c.getName(), a.getOrigin().getName(), a.getLineNumber(),
                            a.getTargetOwner().getSimpleName() + "." + a.getName() + " (a wrapper)", false));
                }
            }
        }
        return out;
    }

    static boolean atPlace(String callerClass, @com.legend.base.Nullable String placeClass) {
        return placeClass != null && (callerClass.equals(placeClass) || callerClass.startsWith(placeClass + "$"));
    }

    private static boolean functionType(String name) {
        return name.startsWith("java.util.function.") || name.equals("java.lang.Runnable")
                || name.equals("java.util.concurrent.Callable");
    }

    /** FUNCTION VALUES THE EDGE HANDS OVER: each method or constructor of the core or the test runner that takes a
     *  {@code java.util.function} value and that an edge class calls -- a function-typed parameter the edge fills is a
     *  hook by the goal's definition, and no type of ours names it. By its signature, with the edge's calls. */
    static Map<String, Set<String>> functionDoors(JavaClasses classes) {
        Map<String, Set<String>> out = new TreeMap<>();
        for (JavaClass c : classes) {
            if (!inEdge(c.getName())) {
                continue;
            }
            List<JavaAccess<?>> all = new ArrayList<>(c.getMethodCallsFromSelf());
            all.addAll(c.getConstructorCallsFromSelf());
            for (JavaAccess<?> a : all) {
                String owner = a.getTargetOwner().getName();
                if (!owner.startsWith("com.legend.") || inEdge(owner)) {
                    continue;
                }
                if (a.getTarget() instanceof com.tngtech.archunit.core.domain.AccessTarget.CodeUnitAccessTarget t
                        && t.getRawParameterTypes().stream().anyMatch(p -> functionType(p.getName()))) {
                    out.computeIfAbsent(t.getFullName(), k -> new TreeSet<>())
                            .add(c.getName() + "#" + a.getOrigin().getName() + ":" + a.getLineNumber());
                }
            }
        }
        return out;
    }

    /** WHERE A HOOK IS CARRIED AND PASSED ALONG outside the edge: the fields typed as it, and the calls of a method
     *  that takes one (an install point, or a hand-on). Not calls of the hook: its plumbing. */
    static Map<String, List<String>> carried(JavaClasses classes, Set<String> hooks) {
        Map<String, List<String>> out = new TreeMap<>();
        for (JavaClass c : classes) {
            if (inEdge(c.getName()) || !ours(c.getName())) {
                continue;
            }
            for (JavaField f : c.getFields()) {
                String t = f.getRawType().getName();
                if (hooks.contains(t)) {
                    out.computeIfAbsent(t, k -> new ArrayList<>()).add("field " + c.getName() + "#" + f.getName());
                }
            }
            List<JavaAccess<?>> all = new ArrayList<>(c.getMethodCallsFromSelf());
            all.addAll(c.getConstructorCallsFromSelf());
            for (JavaAccess<?> a : all) {
                if (a.getTarget() instanceof com.tngtech.archunit.core.domain.AccessTarget.CodeUnitAccessTarget t
                        && ours(a.getTargetOwner().getName()) && !inEdge(a.getTargetOwner().getName())) {
                    for (JavaClass p : t.getRawParameterTypes()) {
                        if (hooks.contains(p.getName())) {
                            out.computeIfAbsent(p.getName(), k -> new ArrayList<>()).add("passed " + c.getName() + "#"
                                    + a.getOrigin().getName() + ":" + a.getLineNumber() + " -> "
                                    + a.getTargetOwner().getSimpleName() + "." + a.getName());
                        }
                    }
                }
            }
        }
        return out;
    }

    @Test
    void theScoreboard() {
        JavaClasses classes = OneEditionFinishLineTest.imported();
        Map<String, String> types = hookTypes(classes, OneEditionFinishLineTest.pools());
        Set<String> hooks = types.keySet();
        Map<String, List<Site>> sites = sites(classes, hooks);
        Map<String, List<String>> carried = carried(classes, hooks);
        Set<String> flags = OneSeamLedgerTest.whatAmI(classes, hooks);

        StringBuilder detail = new StringBuilder();
        Map<String, int[]> table = new LinkedHashMap<>();   // hook -> {inside, outside, waysIn, references}
        int outside = 0;
        int inside = 0;
        int ways = 0;
        int unplaced = 0;
        for (String hook : hooks) {
            Placed placed = PLACES.get(hook);
            List<Site> all = sites.get(hook);
            List<Site> in = new ArrayList<>();
            List<Site> out = new ArrayList<>();
            for (Site s : all) {
                (atPlace(s.callerClass(), placed == null ? null : placed.placeClass()) ? in : out).add(s);
            }
            out.addAll(throughWrappers(classes, hook, placed == null ? null : placed.placeClass()));
            List<Site> waysIn = placed == null ? List.of()
                    : waysIn(classes, placed.placeClass(), reaching(classes, placed.placeClass(), hook));
            int references = (int) all.stream().filter(Site::reference).count();
            table.put(hook, new int[] {in.size(), out.size(), waysIn.size(), references});
            inside += in.size();
            outside += out.size();
            ways += waysIn.size();
            if (placed == null) {
                unplaced++;
            }
            detail.append('\n').append(hook).append("  [").append(types.get(hook)).append("]\n    place: ")
                    .append(placed == null ? "NONE" : placed.place() + " at " + placed.placeClass()).append('\n');
            Map<String, Integer> byClass = new TreeMap<>();
            all.forEach(s -> byClass.merge(s.callerClass(), 1, Integer::sum));
            detail.append("    callers by class: ").append(byClass).append('\n');
            out.forEach(s -> detail.append("    OUTSIDE  ").append(s.text()).append('\n'));
            in.forEach(s -> detail.append("    at place ").append(s.text()).append('\n'));
            waysIn.forEach(s -> detail.append("    way in   ").append(s.text()).append('\n'));
            List<String> c = carried.getOrDefault(hook, List.of());
            if (!c.isEmpty()) {
                detail.append("    carried: ").append(c.stream().filter(x -> x.startsWith("field")).count())
                        .append(" field(s), passed along at ").append(c.stream().filter(x -> x.startsWith("passed")).count())
                        .append(" call(s)\n");
                c.forEach(x -> detail.append("      ").append(x).append('\n'));
            }
        }
        Map<String, Set<String>> doors = functionDoors(classes);
        int doorCalls = doors.values().stream().mapToInt(Set::size).sum();

        StringBuilder report = new StringBuilder();
        report.append("THE ONE-SEAM SCOREBOARD (a spike; nothing pinned)\n\n");
        report.append("hook types: ").append(hooks.size()).append(" (").append(hooks.size() - unplaced)
                .append(" with a place, ").append(unplaced).append(" with none)\n");
        report.append("calls into a hook FROM OUTSIDE ITS PLACE: ").append(outside).append("   (the number that must reach"
                + " zero)\n");
        report.append("calls at a hook's place: ").append(inside).append('\n');
        report.append("ways into the places (calls from another class to a place's method that reaches its hook): ")
                .append(ways).append('\n');
        report.append("flags (a hook's \"what am I\" methods): ").append(flags.size()).append('\n');
        report.append("function values the edge hands the core or the test runner: ").append(doors.size())
                .append(" signatures, ").append(doorCalls).append(" calls from the edge\n\n");
        report.append(String.format(java.util.Locale.ROOT, "%-58s %8s %8s %8s %6s%n", "hook type", "at place", "OUTSIDE", "ways in", "refs"));
        table.forEach((hook, n) -> report.append(String.format(java.util.Locale.ROOT, "%-58s %8d %8d %8d %6d   %s%n",
                hook.replace("com.legend.", ""), n[0], n[1], n[2], n[3],
                PLACES.containsKey(hook) ? PLACES.get(hook).place().toString() : "-")));
        report.append("\nFLAGS\n");
        flags.forEach(f -> report.append("  ").append(f).append('\n'));
        report.append("\nFUNCTION VALUES THE EDGE HANDS OVER (a signature of the core's or the test runner's that takes a"
                + " java.util.function value, called from the edge)\n");
        doors.forEach((sig, callers) -> {
            report.append("  ").append(sig).append("   x").append(callers.size()).append('\n');
            callers.forEach(c -> report.append("      ").append(c).append('\n'));
        });
        report.append("\nPER HOOK TYPE\n").append(detail);

        String text = report.toString();
        System.out.println(text.substring(0, text.indexOf("\nFLAGS\n")));
        String dir = System.getenv("TEST_UNDECLARED_OUTPUTS_DIR");
        if (dir != null) {
            try {
                Files.writeString(Path.of(dir, "one-seam-scoreboard.txt"), text);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        assertFalse(hooks.isEmpty(), "the scoreboard found no hook type: its import is empty");
    }
}
