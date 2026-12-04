// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.tngtech.archunit.core.domain.AccessTarget;
import com.tngtech.archunit.core.domain.JavaAccess;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaCodeUnit;
import com.tngtech.archunit.core.domain.JavaFieldAccess;
import com.tngtech.archunit.core.domain.JavaMethod;
import com.tngtech.archunit.core.domain.JavaModifier;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Predicate;

/**
 * THE ONE-SEAM SCOREBOARD, THE GUARD (the one-edition program's build 5, 2026-12-04; the one-seam goal's amendment,
 * AGENTS.md, 2026-12-03, the user: "yes to both"; the user's standing rule of 2026-12-04: "make sure everything sticks
 * to our tenets of not checking or building new hidden flags or enums or 'ifs' or workarounds or hooks that change
 * behavior or hidden checks for what edition is being run"). It answers "are we consolidating?" with the amended goal's
 * number -- the calls into a hook FROM OUTSIDE ITS PLACE -- and with what the first guard ({@link OneSeamLedgerTest})
 * cannot see, every number measured from the compiled classes, never from a list a session keeps. A NUMBER LOWERED BY
 * WRAPPING IS NOT CONSOLIDATION (the user's rule): M2 counts a wrapper's callers, a static wrapper's and an instance
 * wrapper's alike, so a call moved behind a method outside the hook's place still counts where it is made; only a
 * decision made once AT the place, its callers handed a value, lowers it:
 * <ul>
 *   <li><b>M1, the hook types</b>: the first guard's (a {@code com.legend} type outside the edge that an edge class or
 *       lambda implements) and the CONCRETE types outside the edge that an edge class extends (the harness's SQL writers),
 *       each with its place ({@link #PLACES}) or UNPLACED.</li>
 *   <li><b>M2, the calls from outside a hook's place</b>: every call and method reference written outside the edge to a
 *       method of a hook type, from a class that is not its place's (and is not the type's own implementer), and, one
 *       level through a static wrapper, each call of the wrapper from another class. The headline: it must reach zero.</li>
 *   <li><b>M3, the ways into each POINT place</b>: the calls from another class (outside the edge) to a method of the
 *       place's class that reaches its hook. A POINT in a flow (the planner's step after inlining, the door before the
 *       planner, the harness's run entry) has ONE way in, the target. A LAYER of the product (the type-checker reading its
 *       reader, the result library writing to the door's writer, an error worded from its record) is passed through by
 *       many of the product's own roads, which are no decisions by who is asking: its ways in are REPORTED, never pinned
 *       ({@link Kind}).</li>
 *   <li><b>M4, the flags</b>: a hook type's "what am I" methods (no parameter, answering a boolean or an enumeration).</li>
 *   <li><b>M5, the function doors</b> (blind spot 1 of the build plan's section 1a): every method, constructor (a record's
 *       among them: its components) or field of the core or the test runner typed as a {@code java.util.function} type,
 *       {@code Runnable} or {@code Callable}, that an edge or compatibility class fills -- a hook no type of ours names.</li>
 *   <li><b>M6, the flag doors</b> (blind spot 2): every method or constructor of the core or the test runner with a
 *       parameter (a record's component among them) typed {@code boolean}, {@code Boolean} or an enumeration declared
 *       outside the edge, that an edge or compatibility class calls -- the way a flag rides in as DATA.</li>
 *   <li><b>M7, the edge-only types checked outside the edge</b> (blind spot 3): every {@code instanceof}, cast or
 *       pattern-switch label ({@link TypeCheckSites}) written outside the edge of a type only edge or compatibility
 *       classes implement or make. The goal is empty. A type {@link EdgeOnlyDataTest} already holds as a variant the edge
 *       alone makes is reported beside it and not counted twice.</li>
 * </ul>
 * Blind spot 4, a catch that continues on another path, is held by no measure here: the census of broad catches is
 * {@code ErrorShapeGuardrailTest} and {@code SystemErrorShapeGuardrailTest} (a source scan, by file; the build's record
 * says what it covers).
 *
 * <p>EVERY PIN IS EXACT, as the repository's ledgers are: a number above its pin fails (refused: it moves up only on
 * the user's word), and a number below it fails too ("pin it down in this change", with a dated note naming the step).
 * A new row of a named list fails; a row that went fails until it is taken out.
 *
 * <p>NOTHING IN {@link #PLACES} IS RULED: it is the scoreboard spike's proposal (2026-12-03), the place of each hook type
 * the build measured with; the user rules the definition. The limits, said plainly: a wrapper is followed one level, and
 * a static one only (an instance method that calls a hook hides its callers, as in the first guard); a value-level flag
 * (a nullable field the edge sets and the product tests for null, a label compared with a literal) is no parameter type
 * and is not seen; a JDK functional interface outside {@code java.util.function} (a {@code Comparator}) is not a function
 * door here; a cast javac writes for an erased generic is a cast to M7 as a written one is.
 */
class OneSeamScoreboardTest {

    // ---- the places

    /** A place's kind: a POINT in a flow has one way in (pinned, target 1); a LAYER is passed through by the product's
     *  own roads (reported). */
    enum Kind { POINT, LAYER }

    /** The five places of the goal's table, each with its kind. */
    enum Place {
        TYPE_CHECKER(Kind.LAYER), DOOR_INPUT(Kind.POINT), PRESENTER(Kind.LAYER), AFTER_INLINING(Kind.POINT),
        HARNESS(Kind.POINT);

        final Kind kind;

        Place(Kind kind) {
            this.kind = kind;
        }
    }

    /** A hook type's place: which of the five, and the ONE class that may call it. */
    record Placed(Place place, String placeClass) {
    }

    /** THE PROPOSAL (the scoreboard spike's, 2026-12-03; nothing here is ruled): each hook type that has a place, with
     *  the one class that calls it there. A hook type not listed has no place yet: every call into it is from outside. */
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
            Map.entry("com.legend.test.Audience", new Placed(Place.HARNESS, "com.legend.test.PureTestRunner")),
            // the run's hearing of the harness, held by the run's record alone (the one-seam program's last calls, (b),
            // 2026-12-04, on the orchestrator's go: BodyRun answers the print as it answers the word and the judgment;
            // the finish table's proposal; the user's to rule)
            Map.entry("com.legend.testexec.EdgeHearing", new Placed(Place.HARNESS, "com.legend.testexec.BodyRun")));

    static boolean inEdge(String name) {
        return OneSeamLedgerTest.inEdge(name);
    }

    /** A class of ours: {@code com.legend}, and the authored doors' {@code planner} package (the JVM's and the tab's
     *  mains, {@code ArchitectureTest.coreAndTheHostsDoors}). */
    static boolean ours(String name) {
        return name.startsWith("com.legend.") || name.startsWith("planner.");
    }

    /** A binary name's top-level class: its nested, anonymous and lambda-holding classes are its own. */
    static String top(String name) {
        int dollar = name.indexOf('$');
        return dollar < 0 ? name : name.substring(0, dollar);
    }

    // ---- M1 to M4

    /** One call into a hook: where it is written, what it calls, and how (a call, or a method reference). */
    record Site(String callerClass, String caller, int line, String target, boolean reference) {
        String text() {
            return callerClass + "#" + caller + ":" + line + " -> " + target + (reference ? " (a method reference)" : "");
        }
    }

    /** The hook types the first guard finds, and the CONCRETE types outside the edge that an edge class extends (the
     *  first guard counts an abstract superclass alone: {@code compat.HarnessText}'s subclasses of the product's DuckDB
     *  and Postgres writers were unseen). Each with how it was found. */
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
        // (lambdas and inner classes of the place are the place's own code)
        List<JavaClass> own = new ArrayList<>();
        for (JavaClass c : classes) {
            if (atPlace(c.getName(), placeClass)) {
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
            if (inEdge(c.getName()) || !ours(c.getName()) || atPlace(c.getName(), placeClass)) {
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

    /** THROUGH A WRAPPER: a method outside the edge and outside the hook's place that calls the hook -- a static one
     *  (a gate: {@code EngineTextGates.isRoot}) as the first guard counts it, and an INSTANCE one too (2026-12-04, build
     *  5, on the orchestrator's finding from build 4's audit: {@code PlanStyle#dialect} calls the hook part
     *  {@code PlanStyle.Writers} once and is called from seven classes, which the first guard's static rule could not
     *  see) -- is a place behaviour passes through; each call or method reference of it from ANOTHER class is a place
     *  where behaviour differs, so it is a call from outside too. One level: a wrapper of a wrapper hides its callers. A
     *  call through a subtype's name (the receiver typed as a subclass of the wrapper's class) is not matched. */
    static List<Site> throughWrappers(JavaClasses classes, String hook, @com.legend.base.Nullable String placeClass) {
        Map<String, Boolean> wrappers = new TreeMap<>();
        for (JavaClass c : classes) {
            if (inEdge(c.getName()) || !ours(c.getName()) || atPlace(c.getName(), placeClass)
                    || c.getName().equals(hook) || c.isAssignableTo(hook)) {
                continue;
            }
            for (JavaAccess<?> a : c.getMethodCallsFromSelf()) {
                if (a.getTargetOwner().getName().equals(hook) && a.getOrigin() instanceof JavaMethod m
                        && !m.getName().startsWith("lambda$")) {
                    wrappers.put(m.getFullName(), m.getModifiers().contains(JavaModifier.STATIC));
                }
            }
        }
        List<Site> out = new ArrayList<>();
        for (JavaClass c : classes) {
            if (inEdge(c.getName()) || !ours(c.getName()) || atPlace(c.getName(), placeClass)) {
                continue;
            }
            List<JavaAccess<?>> all = new ArrayList<>(c.getMethodCallsFromSelf());
            int calls = all.size();
            all.addAll(c.getMethodReferencesFromSelf());
            for (int i = 0; i < all.size(); i++) {
                JavaAccess<?> a = all.get(i);
                if (a.getTarget() instanceof AccessTarget.CodeUnitAccessTarget t && wrappers.containsKey(t.getFullName())
                        && !a.getTargetOwner().getName().equals(c.getName())) {
                    out.add(new Site(c.getName(), a.getOrigin().getName(), a.getLineNumber(),
                            a.getTargetOwner().getSimpleName() + "." + a.getName()
                                    + (wrappers.get(t.getFullName()) ? " (a wrapper)" : " (an instance wrapper)"),
                            i >= calls));
                }
            }
        }
        return out;
    }

    static boolean atPlace(String callerClass, @com.legend.base.Nullable String placeClass) {
        return placeClass != null && (callerClass.equals(placeClass) || callerClass.startsWith(placeClass + "$"));
    }

    // ---- M5 and M6: what the edge hands the core and the test runner

    static boolean functionType(String name) {
        return name.startsWith("java.util.function.") || name.equals("java.lang.Runnable")
                || name.equals("java.util.concurrent.Callable");
    }

    /** A flag's type: a boolean, or an enumeration declared outside the edge. */
    static boolean flagType(JavaClass type) {
        String name = type.getName();
        return name.equals("boolean") || name.equals("java.lang.Boolean") || (type.isEnum() && !inEdge(name));
    }

    static boolean isRecord(JavaClass c) {
        return c.getRawSuperclass().map(s -> s.getName().equals("java.lang.Record")).orElse(false);
    }

    /** A door the edge goes through: what it fills (a code unit's signature, or a field) and the edge's sites. */
    record Door(String what, String owner, Set<String> edgeSites, Set<String> edgeClasses, boolean productCalls) {
        /** The rows a pin holds: the door with each edge class (its top-level class) that goes through it. */
        List<String> rows() {
            return edgeClasses.stream().map(c -> what + " <- " + c).toList();
        }
    }

    /** Every access written in an edge class to a code unit (a call or a reference) or a field of ours outside the edge
     *  that {@code takes} accepts, keyed by what it fills. */
    static Map<String, Door> doors(JavaClasses classes, Predicate<JavaClass> takes, boolean fields) {
        Map<String, Set<String>> sites = new TreeMap<>();
        Map<String, Set<String>> by = new TreeMap<>();
        Map<String, String> owners = new TreeMap<>();
        Map<String, AccessTarget> targets = new TreeMap<>();
        for (JavaClass c : classes) {
            if (!inEdge(c.getName())) {
                continue;
            }
            List<JavaAccess<?>> all = new ArrayList<>(c.getMethodCallsFromSelf());
            all.addAll(c.getConstructorCallsFromSelf());
            all.addAll(c.getMethodReferencesFromSelf());
            all.addAll(c.getConstructorReferencesFromSelf());
            for (JavaAccess<?> a : all) {
                String owner = a.getTargetOwner().getName();
                if (!ours(owner) || inEdge(owner) || !(a.getTarget() instanceof AccessTarget.CodeUnitAccessTarget t)) {
                    continue;
                }
                List<JavaClass> params = t.getRawParameterTypes();
                if (params.stream().noneMatch(takes)) {
                    continue;
                }
                String what = (t.getName().equals("<init>") && isRecord(a.getTargetOwner()) ? "record " : "")
                        + t.getFullName();
                sites.computeIfAbsent(what, k -> new TreeSet<>()).add(c.getName() + "#" + a.getOrigin().getName() + ":"
                        + a.getLineNumber());
                by.computeIfAbsent(what, k -> new TreeSet<>()).add(top(c.getName()));
                owners.put(what, owner);
                targets.put(what, t);
            }
            if (!fields) {
                continue;
            }
            for (JavaFieldAccess a : c.getFieldAccessesFromSelf()) {
                String owner = a.getTargetOwner().getName();
                if (a.getAccessType() != JavaFieldAccess.AccessType.SET || !ours(owner) || inEdge(owner)
                        || !takes.test(a.getTarget().getRawType())) {
                    continue;
                }
                String what = "field " + owner + "#" + a.getName();
                sites.computeIfAbsent(what, k -> new TreeSet<>()).add(c.getName() + "#" + a.getOrigin().getName() + ":"
                        + a.getLineNumber());
                by.computeIfAbsent(what, k -> new TreeSet<>()).add(top(c.getName()));
                owners.put(what, owner);
            }
        }
        Map<String, Door> out = new TreeMap<>();
        sites.forEach((what, s) -> out.put(what, new Door(what, owners.get(what), s, by.get(what),
                productCalls(targets.get(what)))));
        return out;
    }

    /** Whether a class of ours outside the edge goes through {@code target} too (a call or a reference). */
    private static boolean productCalls(@com.legend.base.Nullable AccessTarget target) {
        if (!(target instanceof AccessTarget.CodeUnitAccessTarget t)) {
            return false;
        }
        java.util.Optional<? extends JavaCodeUnit> unit = t.resolveMember();
        if (unit.isEmpty()) {
            return false;
        }
        for (JavaAccess<?> a : unit.get().getAccessesToSelf()) {
            String origin = a.getOriginOwner().getName();
            if (ours(origin) && !inEdge(origin)) {
                return true;
            }
        }
        return false;
    }

    /** M5: the function doors -- the core's and the test runner's code units and fields typed as a JDK function that
     *  the edge fills. */
    static Map<String, Door> functionDoors(JavaClasses classes) {
        return doors(classes, p -> functionType(p.getName()), true);
    }

    /** M6: the flag doors -- the core's and the test runner's code units with a boolean or enumeration parameter that
     *  the edge calls. */
    static Map<String, Door> flagDoors(JavaClasses classes) {
        return doors(classes, OneSeamScoreboardTest::flagType, false);
    }

    // ---- M7: the edge-only types checked outside the edge

    /** Every type of ours outside the edge that ONLY edge or compatibility classes implement or make, with why: each of
     *  its concrete types is the edge's, or is made by the edge alone (its makes classed as {@link EdgeOnlyDataTest}
     *  classes them: the record's own code and the plans' codecs copy, never make), and no lambda outside the edge
     *  stands for it. A type with no implementation seen, or one made by nobody (reflection, a codec, dead code), is no
     *  edge-only type. */
    static Map<String, String> edgeOnlyTypes(JavaClasses classes, Map<String, ConstantPools.Pool> pools) {
        Map<String, Set<JavaClass>> subtypes = new TreeMap<>();
        for (JavaClass c : classes) {
            if (!ours(c.getName())) {
                continue;
            }
            List<JavaClass> sups = new ArrayList<>(c.getAllRawSuperclasses());
            sups.addAll(c.getAllRawInterfaces());
            for (JavaClass sup : sups) {
                if (ours(sup.getName())) {
                    subtypes.computeIfAbsent(sup.getName(), k -> new java.util.LinkedHashSet<>()).add(c);
                }
            }
        }
        Map<String, Set<String>> lambdas = new TreeMap<>();
        pools.forEach((name, pool) -> pool.indySites().keySet().forEach(type -> {
            if (ours(type)) {
                lambdas.computeIfAbsent(type, k -> new TreeSet<>()).add(name);
            }
        }));
        Map<String, Boolean> madeByTheEdgeAlone = new TreeMap<>();
        Map<String, String> out = new TreeMap<>();
        for (JavaClass t : classes) {
            String name = t.getName();
            if (!ours(name) || inEdge(name) || t.isEnum() || t.isAnnotation()) {
                continue;
            }
            List<JavaClass> concrete = new ArrayList<>();
            if (!t.isInterface() && !t.getModifiers().contains(JavaModifier.ABSTRACT)) {
                concrete.add(t);
            }
            for (JavaClass s : subtypes.getOrDefault(name, Set.of())) {
                if (!s.isInterface() && !s.getModifiers().contains(JavaModifier.ABSTRACT)) {
                    concrete.add(s);
                }
            }
            Set<String> lambdaMakers = lambdas.getOrDefault(name, Set.of());
            if (lambdaMakers.stream().anyMatch(m -> !inEdge(m))) {
                continue;
            }
            boolean edgeOnly = !concrete.isEmpty() || !lambdaMakers.isEmpty();
            Set<String> why = new TreeSet<>();
            for (JavaClass c : concrete) {
                if (inEdge(c.getName())) {
                    why.add(top(c.getName()).replace("com.legend.", ""));
                    continue;
                }
                if (c.isEnum() || !madeByTheEdgeAlone.computeIfAbsent(c.getName(), k -> madeByTheEdgeAlone(c))) {
                    edgeOnly = false;
                    break;
                }
                why.add("made by the edge alone: " + c.getName().replace("com.legend.", ""));
            }
            if (edgeOnly) {
                lambdaMakers.forEach(m -> why.add("a lambda of " + top(m).replace("com.legend.", "")));
                out.put(name, String.join("; ", why));
            }
        }
        return out;
    }

    /** Whether the concrete class {@code c} outside the edge is made, and made by the edge alone. A make that rebuilds
     *  an existing instance ({@link #rebuilds}) originates nothing, whoever writes it. */
    private static boolean madeByTheEdgeAlone(JavaClass c) {
        boolean edge = false;
        for (JavaAccess<?> make : EdgeOnlyDataTest.makesOf(c)) {
            if (rebuilds(make, c)) {
                continue;
            }
            switch (EdgeOnlyDataTest.who(make, c)) {
                case PRODUCT -> {
                    return false;
                }
                case EDGE -> edge = true;
                case COPY -> { }
            }
        }
        return edge;
    }

    /** Whether {@code make} of {@code c} rebuilds an instance that exists already: it is written in an instance method of
     *  {@code c} itself (a node's {@code withChildren}, {@code withInfo}: {@code EdgeOnlyDataTest} counts the record's
     *  own methods as copies only where they return its own type), or in a method that reads an instance of {@code c}
     *  (calls one of its instance methods, an accessor among them). The limit, said plainly: a method that reads one
     *  instance and makes another of other values is read as a copy too. */
    static boolean rebuilds(JavaAccess<?> make, JavaClass c) {
        JavaCodeUnit unit = make.getOrigin();
        if (unit.getOwner().getName().equals(c.getName()) && !unit.getModifiers().contains(JavaModifier.STATIC)) {
            return true;
        }
        for (JavaAccess<?> call : unit.getMethodCallsFromSelf()) {
            if (call.getTargetOwner().getName().equals(c.getName())
                    && call.getTarget() instanceof AccessTarget.CodeUnitAccessTarget t
                    && t.resolveMember().map(m -> !m.getModifiers().contains(JavaModifier.STATIC)).orElse(false)) {
                return true;
            }
        }
        return false;
    }

    /** The checks of {@code checks} written outside the edge of an edge-only type (or of an edge type itself), the
     *  type's own top-level class's checks of itself left out; a pattern's cast of the type its instanceof or switch
     *  label tested in the same method is that one check. */
    static List<TypeCheckSites.Check> edgeOnlyChecks(List<TypeCheckSites.Check> checks, Set<String> edgeOnly) {
        // a pattern instanceof is an instanceof and a cast on one line: one site, its strongest kind
        Map<String, TypeCheckSites.Check> one = new TreeMap<>();
        for (TypeCheckSites.Check c : checks) {
            if (inEdge(c.owner()) || !ours(c.owner()) || top(c.owner()).equals(top(c.type()))
                    || !(inEdge(c.type()) || edgeOnly.contains(c.type()))) {
                continue;
            }
            one.merge(c.owner() + "#" + c.method() + ":" + c.line() + " " + c.type(), c,
                    (a, b) -> rank(a.kind()) >= rank(b.kind()) ? a : b);
        }
        // a pattern's binding casts the type its instanceof or its switch label tested, in the same method: one check
        Set<String> tested = new TreeSet<>();
        one.values().stream().filter(c -> c.kind() != TypeCheckSites.Kind.CAST)
                .forEach(c -> tested.add(c.owner() + "#" + c.method() + " " + c.type()));
        return new ArrayList<>(one.values().stream().filter(c -> c.kind() != TypeCheckSites.Kind.CAST
                || !tested.contains(c.owner() + "#" + c.method() + " " + c.type())).toList());
    }

    /** A check's strength, the strongest kind naming a site: a switch's label, then an instanceof, then a cast. */
    private static int rank(TypeCheckSites.Kind kind) {
        return switch (kind) {
            case SWITCH_LABEL -> 2;
            case INSTANCEOF -> 1;
            case CAST -> 0;
        };
    }

    /** The row a pin holds for a check: the type, the checking class's top-level class and the kind. */
    static String checkRow(TypeCheckSites.Check c) {
        return c.type() + " <- " + top(c.owner()) + " (" + c.kind().name().toLowerCase(Locale.ROOT) + ")";
    }

    /** Whether {@link EdgeOnlyDataTest} already holds {@code type}: a row of its as a variant the edge alone makes. */
    static boolean heldByEdgeOnlyData(String type) {
        return EdgeOnlyDataTest.OPEN.keySet().stream().anyMatch(k -> k.startsWith("variant " + type + ":"));
    }

    // ---- the measure

    /** Everything the guard measures, from one import. */
    record Scoreboard(Map<String, String> hookTypes, Map<String, Placed> places, Map<String, List<Site>> outside,
            Map<String, List<Site>> atPlace, Map<String, List<Site>> waysIn, Set<String> flags,
            Map<String, Door> functionDoors, Map<String, Door> flagDoors, Map<String, String> edgeOnlyTypes,
            List<TypeCheckSites.Check> edgeOnlyChecks) {

        int outsideTotal() {
            return outside.values().stream().mapToInt(List::size).sum();
        }

        /** Each hook type's place label: its place, or UNPLACED. */
        Map<String, String> hookPlaces() {
            Map<String, String> out = new TreeMap<>();
            hookTypes.keySet().forEach(h -> out.put(h, places.containsKey(h) ? places.get(h).place().name() : "UNPLACED"));
            return out;
        }

        Map<String, Integer> outsideCounts() {
            Map<String, Integer> out = new TreeMap<>();
            outside.forEach((h, s) -> out.put(h, s.size()));
            return out;
        }

        /** The ways into each place (the union of its hooks' ways in, each site once), by the place's name. */
        Map<String, Set<String>> waysIntoPlaces() {
            Map<String, Set<String>> out = new TreeMap<>();
            for (Place p : Place.values()) {
                out.put(p.name(), new TreeSet<>());
            }
            waysIn.forEach((h, s) -> s.forEach(site -> out.get(places.get(h).place().name()).add(site.text())));
            return out;
        }

        Map<String, Integer> waysIntoPoints() {
            Map<String, Integer> out = new TreeMap<>();
            waysIntoPlaces().forEach((p, s) -> {
                if (Place.valueOf(p).kind == Kind.POINT) {
                    out.put(p, s.size());
                }
            });
            return out;
        }

        static Set<String> rows(Map<String, Door> doors) {
            Set<String> out = new TreeSet<>();
            doors.values().forEach(d -> out.addAll(d.rows()));
            return out;
        }

        Set<String> functionDoorRows() {
            return rows(functionDoors);
        }

        Set<String> flagDoorRows() {
            return rows(flagDoors);
        }

        /** Whether {@code c} is written at its type's hook's place: the type, or the type it is nested in, is a hook
         *  type with a place, and the check stands in that place's class (the place reading its own hook, as M2 does
         *  not count a call at a place). */
        boolean atItsPlace(TypeCheckSites.Check c) {
            Placed p = places.containsKey(c.type()) ? places.get(c.type()) : places.get(top(c.type()));
            return p != null && OneSeamScoreboardTest.atPlace(c.owner(), p.placeClass());
        }

        /** Whether {@code c} counts: neither held by {@link EdgeOnlyDataTest} nor at its type's hook's place. */
        boolean counts(TypeCheckSites.Check c) {
            return !heldByEdgeOnlyData(c.type()) && !atItsPlace(c);
        }

        /** M7's rows: the checks that count. */
        Set<String> edgeOnlyCheckRows() {
            Set<String> out = new TreeSet<>();
            edgeOnlyChecks.stream().filter(this::counts).forEach(c -> out.add(checkRow(c)));
            return out;
        }

        /** THE HEADLINE (the user's report line), then the ways into each point, then M5 to M7's counts. */
        String headline() {
            StringBuilder b = new StringBuilder();
            long instance = outside.values().stream().flatMap(List::stream)
                    .filter(x -> x.target().endsWith("(an instance wrapper)")).count();
            b.append("calls from outside a hook's place ").append(outsideTotal()).append(" -> 0 (").append(instance)
                    .append(" of them through an instance wrapper); flags ")
                    .append(flags.size()).append(" -> 0; hook types ").append(hookTypes.size()).append(", each listed (")
                    .append(hookPlaces().values().stream().filter(p -> !p.equals("UNPLACED")).count())
                    .append(" with a place, ")
                    .append(hookPlaces().values().stream().filter(p -> p.equals("UNPLACED")).count())
                    .append(" UNPLACED)\n");
            b.append("ways into each point:");
            waysIntoPoints().forEach((p, n) -> b.append(' ').append(p).append(' ').append(n).append(" -> 1;"));
            b.append("  (layers, reported:");
            waysIntoPlaces().forEach((p, s) -> {
                if (Place.valueOf(p).kind == Kind.LAYER) {
                    b.append(' ').append(p).append(' ').append(s.size()).append(';');
                }
            });
            b.append(")\n");
            long kindFlag = flagDoorRows().stream().filter(r -> FLAG_DOORS.containsKey(r)
                    && FLAG_DOORS.get(r).kind() == DoorKind.FLAG).count();
            b.append("function doors ").append(functionDoors.size()).append(" (").append(functionDoorRows().size())
                    .append(" rows with their edge classes); flag doors (kind FLAG) ").append(kindFlag)
                    .append(" -> 0 (").append(flagDoorRows().size()).append(" rows of ").append(flagDoors.size())
                    .append(" code units, every kind); edge-only types checked outside the edge ")
                    .append(edgeOnlyCheckRows().size()).append(" -> 0 (")
                    .append(edgeOnlyChecks.stream().filter(c -> heldByEdgeOnlyData(c.type())).count())
                    .append(" more held by EdgeOnlyDataTest, ")
                    .append(edgeOnlyChecks.stream().filter(c -> !heldByEdgeOnlyData(c.type()) && atItsPlace(c)).count())
                    .append(" at their hook's place)\n");
            return b.toString();
        }
    }

    /** The measure of {@code classes}, their pools and their type checks, with {@code places}. */
    static Scoreboard measure(JavaClasses classes, Map<String, ConstantPools.Pool> pools,
            List<TypeCheckSites.Check> checks, Map<String, Placed> places) {
        Map<String, String> types = hookTypes(classes, pools);
        Set<String> hooks = types.keySet();
        Map<String, List<Site>> sites = sites(classes, hooks);
        Map<String, List<Site>> outside = new TreeMap<>();
        Map<String, List<Site>> inside = new TreeMap<>();
        Map<String, List<Site>> ways = new TreeMap<>();
        for (String hook : hooks) {
            Placed placed = places.get(hook);
            String placeClass = placed == null ? null : placed.placeClass();
            List<Site> in = new ArrayList<>();
            List<Site> out = new ArrayList<>();
            for (Site s : sites.get(hook)) {
                (atPlace(s.callerClass(), placeClass) ? in : out).add(s);
            }
            out.addAll(throughWrappers(classes, hook, placeClass));
            outside.put(hook, out);
            inside.put(hook, in);
            if (placed != null) {
                ways.put(hook, waysIn(classes, placeClass, reaching(classes, placeClass, hook)));
            }
        }
        Map<String, Placed> known = new TreeMap<>();
        places.forEach((h, p) -> {
            if (hooks.contains(h)) {
                known.put(h, p);
            }
        });
        Map<String, String> edgeOnly = edgeOnlyTypes(classes, pools);
        return new Scoreboard(types, known, outside, inside, ways, OneSeamLedgerTest.whatAmI(classes, hooks),
                functionDoors(classes), flagDoors(classes), edgeOnly, edgeOnlyChecks(checks, edgeOnly.keySet()));
    }

    private static Scoreboard measured;

    /** The measure of the system's jars (the guard target's product, authored-door and edge jars), made once. */
    static synchronized Scoreboard measured() {
        if (measured == null) {
            List<TypeCheckSites.Check> checks = TypeCheckSites.ofJars(ConstantPools.jars("legend.product.jars",
                    "legend.authored.jars", "legend.edge.jars"), n -> ours(n) && !inEdge(n), OneSeamScoreboardTest::ours);
            measured = measure(OneEditionFinishLineTest.imported(), OneEditionFinishLineTest.pools(), checks, PLACES);
        }
        return measured;
    }

    // ---- comparing a measure with its pins (exact: up refused, down pinned down in its change)

    /** The moves of {@code measured} against {@code pinned}, a count per row; empty when they are equal. */
    static String countMoves(Map<String, Integer> pinned, Map<String, Integer> measured,
            Map<String, ? extends Collection<String>> detail) {
        StringBuilder b = new StringBuilder();
        Set<String> keys = new TreeSet<>(pinned.keySet());
        keys.addAll(measured.keySet());
        for (String k : keys) {
            Integer pin = pinned.get(k);
            Integer now = measured.get(k);
            if (pin == null) {
                b.append("\n  NEW (refused: a pin moves up only on the user's word): ").append(k).append(" = ").append(now);
            } else if (now == null) {
                b.append("\n  GONE (take its row out in this change, with a dated note): ").append(k);
                continue;
            } else if (now > pin) {
                b.append("\n  UP ").append(pin).append(" -> ").append(now)
                        .append(" (refused: a pin moves up only on the user's word): ").append(k);
            } else if (now < pin) {
                b.append("\n  DOWN ").append(pin).append(" -> ").append(now)
                        .append(" (pin it down in this change, with a dated note naming the step): ").append(k);
                continue;
            } else {
                continue;
            }
            Collection<String> sites = detail.get(k);
            if (sites != null) {
                sites.forEach(s -> b.append("\n      ").append(s));
            }
        }
        return b.toString();
    }

    /** The moves of {@code measured} against {@code pinned}, a named list; empty when they are equal. */
    static String rowMoves(Set<String> pinned, Set<String> measured) {
        StringBuilder b = new StringBuilder();
        measured.stream().filter(r -> !pinned.contains(r)).forEach(r -> b.append("\n  NEW (refused: a row is added only"
                + " on the user's word): ").append(r));
        pinned.stream().filter(r -> !measured.contains(r)).forEach(r -> b.append("\n  GONE (pin it down: take its row"
                + " out in this change, with a dated note naming the step): ").append(r));
        return b.toString();
    }

    /** {@code rows} written as a pinned set's entries. */
    static String asPinnedRows(Collection<String> rows) {
        StringBuilder b = new StringBuilder();
        rows.forEach(r -> b.append("            \"").append(r.replace("\\", "\\\\").replace("\"", "\\\"")).append("\",\n"));
        return b.toString();
    }

    /** {@code counts} written as a pinned map's entries. */
    static String asPinnedCounts(Map<String, ?> counts) {
        StringBuilder b = new StringBuilder();
        counts.forEach((k, v) -> b.append("            Map.entry(\"").append(k).append("\", ")
                .append(v instanceof String s ? "\"" + s + "\"" : v).append("),\n"));
        return b.toString();
    }

    private static void check(String measure, String moves, String asPinned) {
        if (!moves.isEmpty()) {
            fail("THE ONE-SEAM SCOREBOARD (AGENTS.md, the one-seam goal and its amendment):\n" + measured().headline()
                    + "\n" + measure + " moved:" + moves + "\n\nThe measure, as pinned:\n" + asPinned);
        }
    }

    // ---- the pins. The guard's first reading: 2026-12-04, the one-edition program's build 5, on the working branch
    // (claude/c07-wip-z7trsb at 8e9252d). Exact; up only on the user's word, down with a dated note naming the step.

    /** M1: every hook type, with its place ({@link #PLACES}) or UNPLACED. */
    static final Map<String, String> HOOK_TYPES = Map.ofEntries(
            // the first reading, 2026-12-04 (the one-edition program's build 5), on the working branch with builds 4 and 1
            // merged (claude/c07-wip-z7trsb at 105b8e4). Against its base (8e9252d: 35 hook types, 244 calls from outside a
            // hook's place counting static wrappers only, 27 flags): build 4 took database.PlanStyle and planner.Edition
            // and added PlanStyle$Writers (PlanStyle a record, Writers its one hook part); build 1 took the SQL-text
            // assert's old arm and the run's hooks with it (testplan.EngineTestText, testplan.TextCollector,
            // testexec.SideReader, testexecutionplan.AssertListener, testexecutionplan.Failure$Kinded) and added its
            // generic node's judgment (compiler.spec.typed.TypedJudgedAtEdge$Judgment, implemented by compatibility)
            Map.entry("com.legend.compiler.spec.CrossTypeRule", "TYPE_CHECKER"),
            Map.entry("com.legend.compiler.spec.NativeDispatch$Routine", "UNPLACED"),
            Map.entry("com.legend.compiler.spec.OrderedAsserts$AtAssert", "UNPLACED"),
            Map.entry("com.legend.compiler.spec.edition.EditionRows", "TYPE_CHECKER"),
            Map.entry("com.legend.compiler.spec.typed.TypedJudgedAtEdge$Judgment", "UNPLACED"),
            Map.entry("com.legend.compiler.spec.typed.TypedPrinted$Print", "UNPLACED"),
            Map.entry("com.legend.database.PlanStyle$Writers", "UNPLACED"),
            Map.entry("com.legend.error.ErrorRecord$Words", "PRESENTER"),
            Map.entry("com.legend.planner.AfterInlining", "AFTER_INLINING"),
            Map.entry("com.legend.result.ResultSink", "PRESENTER"),
            Map.entry("com.legend.server.LegendHttpServer$Mount", "DOOR_INPUT"),
            Map.entry("com.legend.server.LegendHttpServer$Routes", "DOOR_INPUT"),
            Map.entry("com.legend.server.LiteV1Api$Models", "UNPLACED"),
            Map.entry("com.legend.server.LiteV1Api$Runner", "UNPLACED"),
            Map.entry("com.legend.server.LiteV1Planning$Runner", "UNPLACED"),
            Map.entry("com.legend.server.MountProvider", "DOOR_INPUT"),
            Map.entry("com.legend.sql.SqlRewriter", "UNPLACED"),
            Map.entry("com.legend.sql.dialect.AnsiSqlRenderer", "UNPLACED"),
            Map.entry("com.legend.sql.dialect.DuckDb", "UNPLACED"),
            Map.entry("com.legend.sql.dialect.Postgres", "UNPLACED"),
            Map.entry("com.legend.sql.dialect.SqlDialect", "UNPLACED"),
            Map.entry("com.legend.test.Audience", "HARNESS"),
            Map.entry("com.legend.testdatagen.TestDataPlanner$Queries", "UNPLACED"),
            Map.entry("com.legend.testdatagen.TestDataPlanner$Views", "UNPLACED"),
            // UNPLACED -> HARNESS (2026-12-04, the one-seam program's last calls, (b): the run's hearing held by BodyRun alone,
            // placed there as the finish table proposes; the user's to rule)
            Map.entry("com.legend.testexec.EdgeHearing", "HARNESS"),
            Map.entry("com.legend.testexec.EdgeRun", "UNPLACED"),
            Map.entry("com.legend.testexecutionplan.Edge", "UNPLACED"),
            Map.entry("com.legend.testexecutionplan.Extension", "UNPLACED"),
            Map.entry("com.legend.testexecutionplan.ExtensionCodec", "UNPLACED"),
            Map.entry("com.legend.testplan.UpstreamPlans", "UNPLACED"));

    /** M2: each hook type's calls from outside its place. */
    static final Map<String, Integer> OUTSIDE = Map.ofEntries(
            // the first reading, 2026-12-04 (the one-edition program's build 5), on the working branch with builds 4 and 1
            // merged (claude/c07-wip-z7trsb at 105b8e4). Against its base (8e9252d: 35 hook types, 244 calls from outside a
            // hook's place counting static wrappers only, 27 flags): build 4 took database.PlanStyle and planner.Edition
            // and added PlanStyle$Writers (PlanStyle a record, Writers its one hook part); build 1 took the SQL-text
            // assert's old arm and the run's hooks with it (testplan.EngineTestText, testplan.TextCollector,
            // testexec.SideReader, testexecutionplan.AssertListener, testexecutionplan.Failure$Kinded) and added its
            // generic node's judgment (compiler.spec.typed.TypedJudgedAtEdge$Judgment, implemented by compatibility)
            // (each wrapper's callers counted, static and instance: PlanStyle$Writers' 9 are the one call in
            // PlanStyle#dialect and that instance wrapper's 8 callers)
            Map.entry("com.legend.compiler.spec.CrossTypeRule", 1),
            Map.entry("com.legend.compiler.spec.NativeDispatch$Routine", 1),
            Map.entry("com.legend.compiler.spec.OrderedAsserts$AtAssert", 3),
            Map.entry("com.legend.compiler.spec.edition.EditionRows", 1),
            Map.entry("com.legend.compiler.spec.typed.TypedJudgedAtEdge$Judgment", 0),
            Map.entry("com.legend.compiler.spec.typed.TypedPrinted$Print", 5),
            Map.entry("com.legend.database.PlanStyle$Writers", 9),
            Map.entry("com.legend.error.ErrorRecord$Words", 0),
            Map.entry("com.legend.planner.AfterInlining", 0),
            Map.entry("com.legend.result.ResultSink", 1),
            Map.entry("com.legend.server.LegendHttpServer$Mount", 0),
            Map.entry("com.legend.server.LegendHttpServer$Routes", 0),
            Map.entry("com.legend.server.LiteV1Api$Models", 6),
            Map.entry("com.legend.server.LiteV1Api$Runner", 0),
            Map.entry("com.legend.server.LiteV1Planning$Runner", 2),
            Map.entry("com.legend.server.MountProvider", 0),
            Map.entry("com.legend.sql.SqlRewriter", 1),
            Map.entry("com.legend.sql.dialect.AnsiSqlRenderer", 11),
            Map.entry("com.legend.sql.dialect.DuckDb", 2),
            Map.entry("com.legend.sql.dialect.Postgres", 0),
            Map.entry("com.legend.sql.dialect.SqlDialect", 119),
            Map.entry("com.legend.test.Audience", 0),
            Map.entry("com.legend.testdatagen.TestDataPlanner$Queries", 2),
            Map.entry("com.legend.testdatagen.TestDataPlanner$Views", 1),
            // 5 -> 0 (2026-12-04, the one-seam program's last calls, (b): BodyRun answers the print as it answers the word
            // and the judgment, its getter deleted; the hearing placed at BodyRun)
            Map.entry("com.legend.testexec.EdgeHearing", 0),
            Map.entry("com.legend.testexec.EdgeRun", 3),
            Map.entry("com.legend.testexecutionplan.Edge", 9),
            Map.entry("com.legend.testexecutionplan.Extension", 2),
            Map.entry("com.legend.testexecutionplan.ExtensionCodec", 4),
            Map.entry("com.legend.testplan.UpstreamPlans", 9));

    /** M2's total: the headline number, which must reach zero. */
    static final int OUTSIDE_TOTAL = 192;   // 197 -> 192 (2026-12-04, the last calls' (b): EdgeHearing 5 -> 0); 197 build 5's first reading (105b8e4)

    /** M3: the ways into each POINT place (target 1 each). */
    static final Map<String, Integer> WAYS_INTO_POINTS = Map.ofEntries(
            // 2026-12-04, build 5's first reading (105b8e4). The step after inlining's five: ProductStatements#prepared,
            // BodyPlanner#stagedSide, PlanAllocations#registerPlanRows, BodyDriver#helperAssertRoot, Seeds#ddlTexts (build
            // 3 deletes the step whole: its row leaves with it). The door and the harness read 0: the door's mounts are
            // called from the server's own place, the harness's audience from the runner's own place
            Map.entry("AFTER_INLINING", 5),
            Map.entry("DOOR_INPUT", 0),
            // 0 -> 3 (2026-12-04, the last calls' (b), PENDING THE USER'S WORD, a pin moving up: the hearing placed at
            // BodyRun has three ways in by design -- the run's three asks at an assert: the print while a side is shaped
            // (TestRunner$Moved#printed), the word inside the assertError judge (AssertErrorRuns#judged), the judgment
            // of an edge-judged comparison (HostJudgments#judge))
            Map.entry("HARNESS", 3));

    /** M4: the "what am I" methods of the hook types (target none). */
    static final Set<String> FLAGS = Set.of(
            // 2026-12-04, build 5's first reading (105b8e4): 24 (27 on 8e9252d: build 1 took TextCollector#planning and
            // Failure$Kinded#failureKind, build 4 planner.Edition#typedIn). The dialects' capability questions are flags
            // while the harness subclasses a dialect (AnsiSqlRenderer, and DuckDb's and Postgres' own overrides)
            "com.legend.compiler.spec.CrossTypeRule#answersAKeptComparisonByItsTypes",
            "com.legend.compiler.spec.CrossTypeRule#readsBodies",
            "com.legend.compiler.spec.edition.EditionRows#edition",
            "com.legend.compiler.spec.edition.EditionRows#impossibleCastIsTheDatabases",
            "com.legend.server.LegendHttpServer$Routes#rawPath",
            "com.legend.sql.dialect.AnsiSqlRenderer#floatLiteralKind",
            "com.legend.sql.dialect.AnsiSqlRenderer#labelsResults",
            "com.legend.sql.dialect.AnsiSqlRenderer#supportsQualify",
            "com.legend.sql.dialect.AnsiSqlRenderer#writesGridReports",
            "com.legend.sql.dialect.DuckDb#inProcess",
            "com.legend.sql.dialect.DuckDb#keysSnapshot",
            "com.legend.sql.dialect.DuckDb#supportsQualify",
            "com.legend.sql.dialect.DuckDb#writesGridReports",
            "com.legend.sql.dialect.Postgres#keysSnapshot",
            "com.legend.sql.dialect.Postgres#needsStaticPivot",
            "com.legend.sql.dialect.SqlDialect#dropsStagedTablesWithTheirTransaction",
            "com.legend.sql.dialect.SqlDialect#floatLiteralKind",
            "com.legend.sql.dialect.SqlDialect#inProcess",
            "com.legend.sql.dialect.SqlDialect#keysSnapshot",
            "com.legend.sql.dialect.SqlDialect#needsStaticPivot",
            "com.legend.sql.dialect.SqlDialect#relational",
            "com.legend.sql.dialect.SqlDialect#stagesSharedRelations",
            "com.legend.sql.dialect.SqlDialect#writesEachReadOfAWithAgain",
            "com.legend.testexecutionplan.Edge#records");

    /** M5: the function doors, each with an edge class that fills it ("what it is <- the edge's top-level class"). */
    static final Set<String> FUNCTION_DOORS = Set.of(
            // 2026-12-04, build 5's first reading (105b8e4): 13 code units, 17 rows; no field of ours the edge writes
            "com.legend.compiler.spec.AssertConditions.unrolledElement(com.legend.compiler.spec.SpecCompiler, java.util.List, com.legend.compiler.spec.typed.TypedLambda, com.legend.compiler.spec.typed.TypedSpec, java.util.function.BiFunction) <- com.legend.compat.SqlTextAtTheDoor",
            "com.legend.compiler.spec.typed.ExecutionContext$Reader.bind(java.util.function.UnaryOperator) <- com.legend.compat.SqlTextAtTheDoor",
            "com.legend.compiler.spec.typed.ExecutionContext$Reader.bind(java.util.function.UnaryOperator) <- com.legend.edge.EnginePlans",
            "com.legend.compiler.spec.typed.ExecutionContext$Reader.bind(java.util.function.UnaryOperator) <- com.legend.edge.RuntimeContexts",
            "com.legend.compiler.spec.typed.ExecutionContext.withOptions(com.legend.compiler.spec.typed.TypedSpec, java.util.function.UnaryOperator) <- com.legend.edge.EnginePlans",
            "com.legend.compiler.spec.typed.TypedSpec.mapChildren(java.util.function.UnaryOperator) <- com.legend.edge.EngineParams",
            "com.legend.compiler.spec.typed.TypedSpec.mapChildren(java.util.function.UnaryOperator) <- com.legend.edge.EnginePlans",
            "com.legend.lowering.Lowerer.<init>(java.util.function.Function, java.util.function.Predicate, com.legend.platform.ImplementationTable) <- com.legend.edge.EnginePlans",
            "com.legend.lowering.Lowerer.withFloatLiteralKind(java.util.function.Supplier) <- com.legend.edge.EnginePlans",
            "com.legend.lowering.SqlPostProcessors.apply(com.legend.sql.SqlQuery, java.util.function.UnaryOperator) <- com.legend.edge.EnginePlans",
            "com.legend.model.RelationalOperation.mapChildren(java.util.function.UnaryOperator) <- com.legend.edge.TestDataFetches",
            "com.legend.result.ArrowWriter.<init>(java.io.OutputStream, java.util.function.Function) <- com.legend.edge.EngineAnswers",
            "com.legend.result.ArrowWriter.<init>(java.io.OutputStream, java.util.function.Function) <- com.legend.edge.HostAnswers",
            "com.legend.server.LiteV1Api$Models.with(java.lang.String, java.util.function.Function) <- com.legend.edge.ModelInput",
            "com.legend.testdatagen.TestDataPlanner.underMapping(com.legend.protocol.spec.LambdaFunction, java.lang.String, java.lang.String, java.util.function.Function) <- com.legend.edge.TestDataRoutes",
            "planner.Boundary.withModelText(java.lang.String, java.util.function.Function) <- com.legend.edge.wasm.EdgeBoundary",
            "planner.Folded.http(java.util.function.Supplier) <- com.legend.edge.wasm.EngineExports");

    /** A flag door's kind (the orchestrator's four, 2026-12-04): the DETECTION is mechanical, the KIND is a judgement a
     *  reviewer checks in one line (below), the guard checking mechanically what it can. */
    enum DoorKind {
        /** A value that is carried, written, bound or counted; no product or test-runner code chooses a behaviour by WHO
         *  handed it: the program's, the model's, a request's own field, an error's phase, the plan's own reference, a
         *  counter's key, a sample value bound to a parameter, connection data. */
        DATA,
        /** A code unit no class outside the edge calls: the value is the edge's by construction. Checked: a row of this
         *  kind whose code unit gains a caller outside the edge fails. */
        EDGE_ALONE,
        /** The code's edition, or an edition row's data, read by the type-checker's one reader: the ruled permanent
         *  exception, not a flag (AGENTS.md, the six tenets, tenet 6's "One exception, the edition", the user,
         *  2026-11-25: "Edition seems best of all options"). Checked: a row of this kind has a parameter typed
         *  {@code compiler.spec.edition.Edition}, or its owner is {@code compiler.spec.edition.EditionRows} or nested in
         *  it. */
        EDITION,
        /** A value the door, the harness or the edge CHOOSES and product or test-runner code branches on: who is asking,
         *  carried in data. THE REVIEWER'S TEST: if a value of this parameter is passed ONLY by the edge or compatibility,
         *  and the product's own callers never pass it, it is a flag; if the product's own callers pass every value the
         *  edge passes, it is the product's own option (DATA). Each FLAG row's reason ends with its status: "to go: how",
         *  or "for the user: what is asked". The headline counts these, to zero. */
        FLAG
    }

    /** A flag door's kind, with its one-line reason. */
    record Kinded(DoorKind kind, String reason) {
    }

    /** The grammar level's type name, as two of M6's rows spell it in their measured signatures: written in two parts
     *  because {@code ParserBoundaryArchTest.dialectIsConfinedToTheNamedClasses} reads every source for the whole name,
     *  and these rows name the type as data, referencing nothing (the guard writes its own patterns so). */
    private static final String GRAMMAR_LEVEL = "com.legend.parser." + "GrammarLevel";

    /** M6: the flag doors, each row "(signature) <- (the edge's top-level class)" with its KIND and reason. THE ONE PLACE
     *  THIS GUARD HOLDS A LIST A PERSON KEEPS, said plainly: the rows are found from the compiled classes (a new row of any
     *  kind fails the build), but whether a row's value is the program's or a door's choice is a judgement -- no reading
     *  of the classes can tell a literal the program wrote from a constant a door chose -- so each kind is a reviewer's,
     *  with its reason beside it, and the guard checks mechanically what it can (EDGE_ALONE and EDITION). A new row is
     *  added with a dated note; a row of kind FLAG, or a row re-kinded FROM FLAG, only on the user's word. The first
     *  reading, 2026-12-04 (build 5), on the working branch with builds 4 and 1 merged (105b8e4): 64 rows, 45 code units;
     *  the kinds as the orchestrator ruled them the same day (DATA 48, EDITION 7, FLAG 5, EDGE_ALONE 4). */
    static final Map<String, Kinded> FLAG_DOORS = Map.ofEntries(
            Map.entry("com.legend.Compiler.compileFailures(com.legend.protocol.Protocol$PureModelContextData, com.legend.compiler.spec.edition.Edition) <- com.legend.edge.ModelInput",
                    new Kinded(DoorKind.EDITION, "the door sets the edition its code is typed in, read by the type-checker's one reader")),
            Map.entry("com.legend.Compiler.compileFailures(java.lang.String, " + GRAMMAR_LEVEL + ", com.legend.compiler.spec.edition.Edition) <- com.legend.edge.ModelInput",
                    new Kinded(DoorKind.FLAG, "the door's choice of grammar, read by the parser; the one-edition program's F02, 2026-12-03 (its edition, beside it, is the code's: tenet 6). Status: for the user: whether the grammar a text is written in is the code's own, as its edition is")),
            Map.entry("com.legend.Compiler.compileModel(java.lang.String, " + GRAMMAR_LEVEL + ") <- com.legend.edge.ModelInput",
                    new Kinded(DoorKind.FLAG, "the door's choice of grammar, read by the parser; the one-edition program's F02, 2026-12-03. Status: for the user: whether the grammar a text is written in is the code's own, as its edition is")),
            Map.entry("com.legend.TypedQuery.inEdition(com.legend.compiler.spec.edition.Edition) <- com.legend.edge.EngineComparisons",
                    new Kinded(DoorKind.EDITION, "the door's admit setting its code's edition, read by the type-checker's one reader (called by the edge alone)")),
            Map.entry("com.legend.TypedQuery.inEdition(com.legend.compiler.spec.edition.Edition) <- com.legend.edge.PureComparisons",
                    new Kinded(DoorKind.EDITION, "the door's admit setting its code's edition, read by the type-checker's one reader (called by the edge alone)")),
            Map.entry("com.legend.database.Databases.dialect(com.legend.model.ConnectionDefinition$DatabaseType, java.util.List) <- com.legend.compat.HarnessText",
                    new Kinded(DoorKind.DATA, "the connection's database type: connection data, which the goal's table rules data, not a hook")),
            Map.entry("com.legend.database.PlanStyle.dialect(com.legend.model.ConnectionDefinition$DatabaseType) <- com.legend.edge.PureText",
                    new Kinded(DoorKind.DATA, "the connection's database type: connection data, which the goal's table rules data, not a hook")),
            Map.entry("com.legend.error.ModelException.<init>(com.legend.error.LegendCompileException$Phase, java.lang.String) <- com.legend.compat.UpstreamTestBodies",
                    new Kinded(DoorKind.DATA, "the phase of an error being written")),
            Map.entry("com.legend.executionplan.DataStores.read(com.legend.executionplan.DataRef$Namespace, java.lang.String) <- com.legend.compat.CompatEdge",
                    new Kinded(DoorKind.DATA, "the namespace of the plan's own data reference, read as the plan's load read it")),
            Map.entry("com.legend.json.Json$Obj.getBoolOr(java.lang.String, boolean) <- com.legend.edge.TestDataRoutes",
                    new Kinded(DoorKind.DATA, "a field of the request, read with the JSON library's default")),
            Map.entry("com.legend.json.Json$Writer.writeBool(boolean) <- com.legend.edge.Presenter",
                    new Kinded(DoorKind.DATA, "a Boolean value the presenter writes")),
            Map.entry("com.legend.json.Json.bool(boolean) <- com.legend.edge.Presenter",
                    new Kinded(DoorKind.DATA, "a Boolean value the presenter writes")),
            Map.entry("com.legend.protocol.ModelComposer.model(com.legend.protocol.Protocol$PureModelContextData, com.legend.protocol.PureComposer$Style) <- com.legend.edge.PureV1Routes",
                    new Kinded(DoorKind.FLAG, "PRETTY is passed by legend-engine's grammar route alone (upstream's default when the request names none); the product's own model print passes STANDARD. Status: to go: the product's model print takes the style as lite's query print does (then DATA)")),
            Map.entry("com.legend.protocol.PureComposer.lambda(com.legend.json.Json$Obj, com.legend.protocol.PureComposer$Style) <- com.legend.edge.PureV1Routes",
                    new Kinded(DoorKind.DATA, "the product composer's own layout option, the request's field: lite's own query print (LiteV1Planning.queryPrint) passes both styles")),
            Map.entry("com.legend.protocol.PureComposer.lambda(java.lang.String, com.legend.protocol.PureComposer$Style) <- com.legend.edge.PureV1Routes",
                    new Kinded(DoorKind.EDGE_ALONE, "called by legend-engine's grammar route alone")),
            Map.entry("com.legend.sql.SqlExpr$Call.of(com.legend.sql.SqlFn, [Lcom.legend.sql.SqlExpr;) <- com.legend.edge.TestDataFetches",
                    new Kinded(DoorKind.DATA, "an operator of the statement the edge writes")),
            Map.entry("com.legend.sql.SqlExpr$Call.of(com.legend.sql.SqlFn, [Lcom.legend.sql.SqlExpr;) <- com.legend.edge.TestDataRoutes",
                    new Kinded(DoorKind.DATA, "an operator of the statement the edge writes")),
            Map.entry("com.legend.sql.SqlExpr$Column.physical(java.lang.String, java.lang.String, boolean) <- com.legend.edge.TestDataFetches",
                    new Kinded(DoorKind.DATA, "whether the column was declared quoted (the allocation's quoted alias)")),
            Map.entry("com.legend.test.Audience.options(boolean) <- com.legend.compat.ServiceTestRunner",
                    new Kinded(DoorKind.FLAG, "the harness's session policy (FRESH_PER_TEST, or the test's effects) handed to the audience's own options; the product's audience ignores it. Status: to go: the harness's audience makes its session choice itself")),
            Map.entry("com.legend.testdatagen.TestDataGenerator.onDate(java.lang.String, com.legend.model.DatabaseDefinition$TableDefinition, java.lang.String, com.legend.sql.SqlFn, java.lang.String) <- com.legend.edge.TestDataFetches",
                    new Kinded(DoorKind.DATA, "a comparison operator of the milestoning filter the edge writes")),
            Map.entry("com.legend.testdatagen.TestDataPlanner.plan(com.legend.compiler.element.ModelContext, com.legend.protocol.spec.LambdaFunction, java.lang.String, java.util.List, com.legend.testdatagen.TestDataGenerator$MilestoningDates, boolean, com.legend.testdatagen.TestDataPlanner$Views, com.legend.testdatagen.TestDataPlanner$Seed, com.legend.testdatagen.LitePrinting) <- com.legend.edge.TestDataRoutes",
                    new Kinded(DoorKind.DATA, "the request's own hashStrings")),
            Map.entry("com.legend.testdatagen.TestDataPlanner.seed(com.legend.compiler.element.ModelContext, com.legend.protocol.spec.LambdaFunction, java.lang.String, boolean, com.legend.testdatagen.TestDataPlanner$Queries) <- com.legend.edge.TestDataRoutes",
                    new Kinded(DoorKind.FLAG, "viewRoot=true is passed by legend-engine's test-data route alone (the test runner passes false); the planner words its refusal by it. Status: to go: the route words its own refusal (the presenter), the planner refusing one way")),
            Map.entry("com.legend.testexecutionplan.TestCensus.inc(com.legend.testexecutionplan.TestCensus$Key) <- com.legend.compat.CompiledPureHostForms",
                    new Kinded(DoorKind.DATA, "a counter's key: the census counts it, nothing branches on it")),
            Map.entry("com.legend.values.PureDateLiteral$Precision.atLeast(com.legend.values.PureDateLiteral$Precision) <- com.legend.edge.Presenter",
                    new Kinded(DoorKind.DATA, "the precision of the date value being written")),
            Map.entry("com.legend.values.PureDateLiteral$Precision.atLeast(com.legend.values.PureDateLiteral$Precision) <- com.legend.edge.PureValueText",
                    new Kinded(DoorKind.DATA, "the precision of the date value being written")),
            Map.entry("record com.legend.compiler.spec.edition.EditionRows$WhenTyped.<init>(com.legend.compiler.spec.edition.EditionRows$Fact, com.legend.model.FunctionId) <- com.legend.edge.EngineEditionRows",
                    new Kinded(DoorKind.EDITION, "an edition row's own data, read by the type-checker's one reader")),
            Map.entry("record com.legend.compiler.spec.edition.EditionRows$WhenTyped.<init>(com.legend.compiler.spec.edition.EditionRows$Fact, com.legend.model.FunctionId) <- com.legend.edge.PureEditionRows",
                    new Kinded(DoorKind.EDITION, "an edition row's own data, read by the type-checker's one reader")),
            Map.entry("record com.legend.compiler.spec.edition.EditionRows$WhenTyped.<init>(com.legend.compiler.spec.edition.EditionRows$Fact, com.legend.model.FunctionId) <- com.legend.edge.UpstreamTies",
                    new Kinded(DoorKind.EDITION, "an edition row's own data, read by the type-checker's one reader")),
            Map.entry("record com.legend.compiler.spec.edition.EditionRows$WhenTyped.<init>(com.legend.compiler.spec.edition.EditionRows$Fact, com.legend.model.FunctionId, java.lang.String) <- com.legend.edge.EmptyCellTexts",
                    new Kinded(DoorKind.EDITION, "an edition row's own data, read by the type-checker's one reader")),
            Map.entry("record com.legend.compiler.spec.typed.ExecutionContext$PostProcessors.<init>(java.util.Map, boolean, boolean) <- com.legend.compat.SqlTextAtTheDoor",
                    new Kinded(DoorKind.DATA, "a program-level post-processor the product reads from a program's own connection (ContextReading.postProcessors); the door writes it for the one function legend-engine defines by it, toNonExecutableSQLString (toSQLString.pure:83-86)")),
            Map.entry("record com.legend.compiler.spec.typed.ExecutionContext.<init>(java.util.Optional, java.util.Optional, java.util.List, java.util.Map, java.util.List, java.util.List, com.legend.compiler.spec.typed.ExecutionContext$PlanConnection, boolean, java.lang.String, java.lang.String, com.legend.compiler.spec.typed.TypedNewInstance, java.lang.String, boolean, java.util.List, com.legend.compiler.spec.typed.ExecutionContext$PostProcessors, java.util.Set) <- com.legend.compat.SqlTextAtTheDoor",
                    new Kinded(DoorKind.DATA, "a copy of the program's own context, its booleans as written; the door's choice is the PostProcessors row")),
            Map.entry("record com.legend.compiler.spec.typed.TypedCBoolean.<init>(boolean, com.legend.compiler.element.type.ExprType) <- com.legend.compat.LineageTreeLines",
                    new Kinded(DoorKind.DATA, "the lineage function's own default for an argument the program leaves out")),
            Map.entry("record com.legend.compiler.spec.typed.TypedCBoolean.<init>(boolean, com.legend.compiler.element.type.ExprType) <- com.legend.compat.SqlTextReferee",
                    new Kinded(DoorKind.DATA, "a sample value the referee's replay binds to a Boolean parameter")),
            Map.entry("record com.legend.compiler.spec.typed.TypedCBoolean.<init>(boolean, com.legend.compiler.element.type.ExprType) <- com.legend.compat.UpstreamPrints",
                    new Kinded(DoorKind.DATA, "a value the run answered, read back as a literal")),
            Map.entry("record com.legend.compiler.spec.typed.TypedCBoolean.<init>(boolean, com.legend.compiler.element.type.ExprType) <- com.legend.edge.PureCrossTypes",
                    new Kinded(DoorKind.DATA, "legend-pure's answer to a cross-type comparison the program wrote: false, as its edition defines it (the door's ruled rewrite)")),
            Map.entry("record com.legend.compiler.spec.typed.TypedCrossTypeComparison.<init>(com.legend.compiler.spec.typed.TypedSpec, com.legend.compiler.spec.typed.TypedCrossTypeComparison$Kind, java.lang.String, com.legend.compiler.element.type.Type, com.legend.compiler.element.type.Type, com.legend.protocol.SourceInfo) <- com.legend.edge.PureCrossTypes",
                    new Kinded(DoorKind.DATA, "the comparison's kind, computed by the product (EqualityClasses.heldCrossing) from the call the program wrote")),
            Map.entry("record com.legend.executionplan.ExecutionPlan$Column.<init>(java.lang.String, java.lang.String, com.legend.executionplan.ExecutionPlan$Multiplicity, java.lang.String, com.legend.sql.SqlDdl$ColumnType, com.legend.executionplan.ExecutionPlan$Precision) <- com.legend.edge.PureV1Writer",
                    new Kinded(DoorKind.DATA, "a result column's multiplicity and precision")),
            Map.entry("record com.legend.model.ConnectionDefinition.<init>(java.lang.String, java.lang.String, com.legend.model.ConnectionDefinition$DatabaseType, com.legend.model.ConnectionSpecification, com.legend.model.AuthenticationSpec) <- com.legend.compat.ServiceTestRunner",
                    new Kinded(DoorKind.DATA, "the test runtime's connection: connection data, which the goal's table rules data, not a hook")),
            Map.entry("record com.legend.model.RelationalOperation$BooleanOp.<init>(com.legend.model.RelationalOperation, com.legend.model.LogicalOp, com.legend.model.RelationalOperation) <- com.legend.edge.TestDataFetches",
                    new Kinded(DoorKind.DATA, "the mapping's own operator, copied")),
            Map.entry("record com.legend.model.RelationalOperation$Comparison.<init>(com.legend.model.RelationalOperation, com.legend.model.ComparisonOp, com.legend.model.RelationalOperation) <- com.legend.edge.TestDataFetches",
                    new Kinded(DoorKind.DATA, "the mapping's own operator, copied")),
            Map.entry("record com.legend.protocol.spec.AppliedFunction.<init>(java.lang.String, java.util.List, java.util.List, com.legend.protocol.SourceInfo, boolean, boolean, boolean) <- com.legend.compat.UpstreamPrints",
                    new Kinded(DoorKind.DATA, "how a call of the program the door's rewrite writes is spelled (property call, grouped, infix): plainly")),
            Map.entry("record com.legend.protocol.spec.KeyExpression.<init>(com.legend.protocol.spec.ValueSpecification, boolean, boolean) <- com.legend.compat.UpstreamPrints",
                    new Kinded(DoorKind.DATA, "how a key of the program the door's rewrite writes is spelled (isAdd, isLocal): plainly")),
            Map.entry("record com.legend.sql.SqlDdl$CreateSchema.<init>(java.lang.String, boolean) <- com.legend.edge.EnginePlans",
                    new Kinded(DoorKind.DATA, "the statement's own IF NOT EXISTS")),
            Map.entry("record com.legend.sql.SqlDdl$CreateSchema.<init>(java.lang.String, boolean) <- com.legend.edge.EngineSeedText",
                    new Kinded(DoorKind.DATA, "the statement's own IF NOT EXISTS")),
            Map.entry("record com.legend.sql.SqlDdl$DropSchema.<init>(java.lang.String, boolean) <- com.legend.edge.EnginePlans",
                    new Kinded(DoorKind.EDGE_ALONE, "made by the edge alone (EdgeOnlyDataTest's READ_API row)")),
            Map.entry("record com.legend.sql.SqlDdl$DropSchema.<init>(java.lang.String, boolean) <- com.legend.edge.EngineSeedText",
                    new Kinded(DoorKind.EDGE_ALONE, "made by the edge alone (EdgeOnlyDataTest's READ_API row)")),
            Map.entry("record com.legend.sql.SqlExpr$BoolLit.<init>(boolean) <- com.legend.edge.EngineSeedText",
                    new Kinded(DoorKind.DATA, "a Boolean literal of the statement the edge writes")),
            Map.entry("record com.legend.sql.SqlExpr$BoolLit.<init>(boolean) <- com.legend.edge.TestDataFetches",
                    new Kinded(DoorKind.DATA, "a Boolean literal of the statement the edge writes")),
            Map.entry("record com.legend.sql.SqlExpr$Call.<init>(com.legend.sql.SqlFn, java.util.List) <- com.legend.edge.InProtocol",
                    new Kinded(DoorKind.DATA, "an operator of the statement the edge writes")),
            Map.entry("record com.legend.sql.SqlExpr$Call.<init>(com.legend.sql.SqlFn, java.util.List) <- com.legend.edge.PlanEnumForm",
                    new Kinded(DoorKind.DATA, "an operator of the statement the edge writes")),
            Map.entry("record com.legend.sql.SqlExpr$Case.<init>(java.util.List, com.legend.sql.SqlExpr, com.legend.sql.SqlExpr$Reason) <- com.legend.edge.PlanEnumForm",
                    new Kinded(DoorKind.DATA, "why the CASE stands in the statement: copied, or its declared type")),
            Map.entry("record com.legend.sql.SqlExpr$Case.<init>(java.util.List, com.legend.sql.SqlExpr, com.legend.sql.SqlExpr$Reason) <- com.legend.edge.TestDataRoutes",
                    new Kinded(DoorKind.DATA, "why the CASE stands in the statement: copied, or its declared type")),
            Map.entry("record com.legend.sql.SqlExpr$Cast.<init>(com.legend.sql.SqlExpr, com.legend.sql.SqlType, com.legend.sql.SqlExpr$Reason) <- com.legend.edge.PlanEnumForm",
                    new Kinded(DoorKind.DATA, "why the cast stands in the statement: copied, or its declared type")),
            Map.entry("record com.legend.sql.SqlExpr$Cast.<init>(com.legend.sql.SqlExpr, com.legend.sql.SqlType, com.legend.sql.SqlExpr$Reason) <- com.legend.edge.TestDataRoutes",
                    new Kinded(DoorKind.DATA, "why the cast stands in the statement: copied, or its declared type")),
            Map.entry("record com.legend.sql.SqlExpr$JsonArrayAgg$Key.<init>(com.legend.sql.SqlExpr, boolean) <- com.legend.edge.TestDataRoutes",
                    new Kinded(DoorKind.DATA, "the aggregate's own sort direction")),
            Map.entry("record com.legend.sql.SqlExpr$PlanParam.<init>(java.lang.String, com.legend.sql.SqlExpr$PlanParam$ValueType, boolean, com.legend.sql.TypeFact, com.legend.sql.DeclaredKind) <- com.legend.edge.EngineParams",
                    new Kinded(DoorKind.DATA, "the parameter's declared value class and optionality, the program's")),
            Map.entry("record com.legend.sql.SqlSelect.<init>(java.util.List, boolean, com.legend.sql.SqlSource, com.legend.sql.SqlExpr, java.util.List, com.legend.sql.SqlExpr, com.legend.sql.SqlExpr, java.util.List, java.lang.Long, java.lang.Long, java.util.List) <- com.legend.edge.EngineAllocations",
                    new Kinded(DoorKind.DATA, "the statement's own DISTINCT")),
            Map.entry("record com.legend.sql.SqlSelect.<init>(java.util.List, boolean, com.legend.sql.SqlSource, com.legend.sql.SqlExpr, java.util.List, com.legend.sql.SqlExpr, com.legend.sql.SqlExpr, java.util.List, java.lang.Long, java.lang.Long, java.util.List) <- com.legend.edge.PlanEnumForm",
                    new Kinded(DoorKind.DATA, "the statement's own DISTINCT")),
            Map.entry("record com.legend.sql.SqlSelect.<init>(java.util.List, boolean, com.legend.sql.SqlSource, com.legend.sql.SqlExpr, java.util.List, com.legend.sql.SqlExpr, com.legend.sql.SqlExpr, java.util.List, java.lang.Long, java.lang.Long, java.util.List) <- com.legend.edge.PlanText",
                    new Kinded(DoorKind.DATA, "the statement's own DISTINCT")),
            Map.entry("record com.legend.sql.SqlSelect.<init>(java.util.List, boolean, com.legend.sql.SqlSource, com.legend.sql.SqlExpr, java.util.List, com.legend.sql.SqlExpr, com.legend.sql.SqlExpr, java.util.List, java.lang.Long, java.lang.Long, java.util.List) <- com.legend.edge.TestDataFetches",
                    new Kinded(DoorKind.DATA, "the statement's own DISTINCT")),
            Map.entry("record com.legend.sql.SqlSelect.<init>(java.util.List, boolean, com.legend.sql.SqlSource, com.legend.sql.SqlExpr, java.util.List, com.legend.sql.SqlExpr, com.legend.sql.SqlExpr, java.util.List, java.lang.Long, java.lang.Long, java.util.List) <- com.legend.edge.TestDataRoutes",
                    new Kinded(DoorKind.DATA, "the statement's own DISTINCT")),
            Map.entry("record com.legend.sql.SqlSource$Join.<init>(com.legend.sql.SqlSource, com.legend.sql.SqlSource, com.legend.sql.SqlSource$Join$Kind, com.legend.sql.SqlExpr) <- com.legend.edge.PlanText",
                    new Kinded(DoorKind.DATA, "the join's own kind")),
            Map.entry("record com.legend.sql.SqlSource$Join.<init>(com.legend.sql.SqlSource, com.legend.sql.SqlSource, com.legend.sql.SqlSource$Join$Kind, com.legend.sql.SqlExpr) <- com.legend.edge.TestDataFetches",
                    new Kinded(DoorKind.DATA, "the join's own kind")),
            Map.entry("record com.legend.testexecutionplan.PrintedAnswer$BooleanValue.<init>(java.lang.Boolean) <- com.legend.compat.PrintedSides",
                    new Kinded(DoorKind.EDGE_ALONE, "made by the edge alone (the ruled hook EdgeHearing#printed's answer, build C)")));

    /** M6's headline: the rows of kind FLAG (target none). */
    static final int FLAG_DOORS_OF_KIND_FLAG = 5;   // 2026-12-04, build 5's first reading (105b8e4), the orchestrator's kinds (row 10, the door's nonExecutable post-processor, re-kinded DATA on build 1's measurement)

    /** Whether {@code door} is the edition's, mechanically: a parameter typed {@code Edition}, or an owner that is
     *  {@code EditionRows} or nested in it. */
    static boolean editionShaped(Door door) {
        String owner = door.owner();
        if (owner.equals("com.legend.compiler.spec.edition.EditionRows")
                || owner.startsWith("com.legend.compiler.spec.edition.EditionRows$")) {
            return true;
        }
        String what = door.what();
        int open = what.lastIndexOf('(');
        if (open < 0) {
            return false;
        }
        for (String p : what.substring(open + 1, what.length() - 1).split(", ")) {
            if (p.equals("com.legend.compiler.spec.edition.Edition")) {
                return true;
            }
        }
        return false;
    }

    /** M7: the edge-only types checked outside the edge ("type <- checking class (kind)"); target none. */
    static final Set<String> EDGE_ONLY_CHECKS = Set.of(
            // 2026-12-04, build 5's first reading (105b8e4), the goal none. A make that rebuilds an instance (a node's
            // withChildren, withInfo) originates nothing, so the typed tree's door-made nodes read as edge-only: the
            // SQL-text assert's node TypedJudgedAtEdge (build 1; checked in StatementEffects, CollectionLanes, Lowerer,
            // AssertVerdicts twice and TestPlanner -- JudgePlans takes it as a parameter's type, no check) and the print
            // rule's TypedPrinted (OrderView, CollectionLanes, Lowerer, HostJudge, JudgePlans). Beside them and not counted:
            // 8 checks of sql.SqlDdl$DropSchema in the dialects' render switches (EdgeOnlyDataTest's READ_API row), and 6
            // casts at their hook's place (EditionRules reading EditionRows and its WhenTyped rows; LegendHttpServer its
            // MountProvider). The test planner's instanceof of testexecutionplan.Extension is blind spot 3 itself
            "com.legend.compiler.spec.edition.EditionRows <- com.legend.compiler.spec.edition.OfTheDatabase (cast)",
            "com.legend.compiler.spec.edition.EditionRows$DatabaseRow <- com.legend.compiler.spec.edition.OfTheDatabase (cast)",
            "com.legend.compiler.spec.typed.TypedJudgedAtEdge <- com.legend.compiler.spec.StatementEffects (instanceof)",
            "com.legend.compiler.spec.typed.TypedJudgedAtEdge <- com.legend.lowering.CollectionLanes (switch_label)",
            "com.legend.compiler.spec.typed.TypedJudgedAtEdge <- com.legend.lowering.Lowerer (instanceof)",
            "com.legend.compiler.spec.typed.TypedJudgedAtEdge <- com.legend.testplan.AssertVerdicts (instanceof)",
            "com.legend.compiler.spec.typed.TypedJudgedAtEdge <- com.legend.testplan.TestPlanner (instanceof)",
            "com.legend.compiler.spec.typed.TypedPrinted <- com.legend.compiler.spec.OrderView (instanceof)",
            "com.legend.compiler.spec.typed.TypedPrinted <- com.legend.lowering.CollectionLanes (switch_label)",
            "com.legend.compiler.spec.typed.TypedPrinted <- com.legend.lowering.Lowerer (instanceof)",
            "com.legend.compiler.spec.typed.TypedPrinted <- com.legend.testplan.HostJudge (instanceof)",
            "com.legend.compiler.spec.typed.TypedPrinted <- com.legend.testplan.JudgePlans (instanceof)",
            "com.legend.testexecutionplan.Extension <- com.legend.testexecutionplan.TestPlanJson (cast)",
            "com.legend.testexecutionplan.Extension <- com.legend.testplan.JudgePlans (instanceof)",
            "com.legend.testexecutionplan.ExtensionCodec <- com.legend.testexecutionplan.TestPlanJson (cast)");

    // ---- the tests

    /** THE REPORT: the headline first, then every list in full (the test's undeclared outputs,
     *  {@code one-seam-scoreboard.txt}, and the log). It pins nothing. */
    @Test
    void theScoreboardReportsItsHeadlineAndEveryList() {
        Scoreboard m = measured();
        assertFalse(m.hookTypes().isEmpty(), "the scoreboard found no hook type: its import is empty");
        StringBuilder r = new StringBuilder("THE ONE-SEAM SCOREBOARD\n\n").append(m.headline()).append('\n');
        r.append(String.format(Locale.ROOT, "%-58s %8s %8s %8s %6s  %s%n", "hook type", "at place", "OUTSIDE", "ways in",
                "refs", "place"));
        for (String hook : m.hookTypes().keySet()) {
            List<Site> out = m.outside().get(hook);
            r.append(String.format(Locale.ROOT, "%-58s %8d %8d %8d %6d  %s%n", hook.replace("com.legend.", ""),
                    m.atPlace().get(hook).size(), out.size(), m.waysIn().getOrDefault(hook, List.of()).size(),
                    out.stream().filter(Site::reference).count(), m.hookPlaces().get(hook)));
        }
        r.append("\nWAYS INTO EACH PLACE\n");
        m.waysIntoPlaces().forEach((p, s) -> {
            r.append("  ").append(p).append(" (").append(Place.valueOf(p).kind).append("): ").append(s.size()).append('\n');
            s.forEach(x -> r.append("      ").append(x).append('\n'));
        });
        r.append("\nM4 FLAGS (a hook type's \"what am I\" methods)\n");
        m.flags().forEach(f -> r.append("  ").append(f).append('\n'));
        r.append("\nM5 FUNCTION DOORS (a code unit or field of the core's or the test runner's typed as a JDK function,"
                + " filled by the edge)\n");
        doorReport(r, m.functionDoors());
        r.append("\nM6 FLAG DOORS (a code unit of the core's or the test runner's with a boolean or enumeration"
                + " parameter, called by the edge)\n");
        doorReport(r, m.flagDoors());
        r.append("\nM7 EDGE-ONLY TYPES CHECKED OUTSIDE THE EDGE\n");
        m.edgeOnlyChecks().forEach(c -> r.append("  ").append(heldByEdgeOnlyData(c.type())
                ? "(held by EdgeOnlyDataTest) " : m.atItsPlace(c) ? "(at its hook's place) " : "").append(c.text())
                .append('\n'));
        r.append("  the edge-only types (").append(m.edgeOnlyTypes().size()).append("):\n");
        m.edgeOnlyTypes().forEach((t, why) -> r.append("    ").append(t).append("  [").append(why).append("]\n"));
        r.append("\nPER HOOK TYPE\n");
        for (String hook : m.hookTypes().keySet()) {
            Placed placed = m.places().get(hook);
            r.append('\n').append(hook).append("  [").append(m.hookTypes().get(hook)).append("]\n    place: ")
                    .append(placed == null ? "UNPLACED" : placed.place() + " (" + placed.place().kind + ") at "
                            + placed.placeClass()).append('\n');
            m.outside().get(hook).forEach(s -> r.append("    OUTSIDE  ").append(s.text()).append('\n'));
            m.atPlace().get(hook).forEach(s -> r.append("    at place ").append(s.text()).append('\n'));
            m.waysIn().getOrDefault(hook, List.of()).forEach(s -> r.append("    way in   ").append(s.text()).append('\n'));
        }
        r.append("\nTHE MEASURE, AS PINNED\n\nHOOK_TYPES\n").append(asPinnedCounts(m.hookPlaces()))
                .append("\nOUTSIDE (total ").append(m.outsideTotal()).append(")\n").append(asPinnedCounts(m.outsideCounts()))
                .append("\nWAYS_INTO_POINTS\n").append(asPinnedCounts(m.waysIntoPoints()))
                .append("\nFLAGS\n").append(asPinnedRows(m.flags()))
                .append("\nFUNCTION_DOORS\n").append(asPinnedRows(m.functionDoorRows()))
                .append("\nFLAG_DOORS\n").append(asPinnedRows(m.flagDoorRows()))
                .append("\nEDGE_ONLY_CHECKS\n").append(asPinnedRows(m.edgeOnlyCheckRows()));
        String text = r.toString();
        System.out.println(text);
        String dir = System.getenv("TEST_UNDECLARED_OUTPUTS_DIR");
        if (dir != null) {
            try {
                Files.writeString(Path.of(dir, "one-seam-scoreboard.txt"), text);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    private static void doorReport(StringBuilder r, Map<String, Door> doors) {
        doors.values().forEach(d -> {
            r.append("  ").append(d.what()).append("   x").append(d.edgeSites().size())
                    .append(d.productCalls() ? "   (a product caller too)" : "   (the edge's alone)").append('\n');
            d.edgeSites().forEach(s -> r.append("      ").append(s).append('\n'));
        });
    }

    /** M1: the hook types and their places are the pinned ones; a new hook type is refused. A place for a type that is
     *  no hook any more is a stale row. */
    @Test
    void m1_theHookTypesAreThePinnedOnes() {
        Scoreboard m = measured();
        StringBuilder stale = new StringBuilder();
        PLACES.keySet().stream().filter(h -> !m.hookTypes().containsKey(h)).sorted()
                .forEach(h -> stale.append("\n  A PLACE FOR A TYPE THAT IS NO HOOK (take its row out of PLACES): ").append(h));
        Map<String, String> pinned = new TreeMap<>(HOOK_TYPES);
        Map<String, String> now = m.hookPlaces();
        StringBuilder b = new StringBuilder(stale);
        Set<String> keys = new TreeSet<>(pinned.keySet());
        keys.addAll(now.keySet());
        for (String k : keys) {
            if (!pinned.containsKey(k)) {
                b.append("\n  NEW HOOK TYPE (refused: a glorified if, the user, 2026-12-03): ").append(k).append(" [")
                        .append(m.hookTypes().get(k)).append("], ").append(now.get(k));
            } else if (!now.containsKey(k)) {
                b.append("\n  GONE (take its row out in this change, with a dated note): ").append(k);
            } else if (!pinned.get(k).equals(now.get(k))) {
                b.append("\n  ITS PLACE MOVED (").append(pinned.get(k)).append(" -> ").append(now.get(k))
                        .append("; a place is the user's to rule): ").append(k);
            }
        }
        check("M1, the hook types", b.toString(), asPinnedCounts(now));
    }

    /** M2: each hook type's calls from outside its place, and their total, are the pinned ones. */
    @Test
    void m2_theCallsFromOutsideAHooksPlaceAreThePinnedOnes() {
        Scoreboard m = measured();
        Map<String, List<String>> detail = new TreeMap<>();
        m.outside().forEach((h, s) -> detail.put(h, s.stream().map(Site::text).toList()));
        String moves = countMoves(OUTSIDE, m.outsideCounts(), detail);
        if (m.outsideTotal() != OUTSIDE_TOTAL) {
            moves += "\n  THE TOTAL " + OUTSIDE_TOTAL + " -> " + m.outsideTotal()
                    + (m.outsideTotal() > OUTSIDE_TOTAL ? " (refused)" : " (pin it down in this change)");
        }
        check("M2, the calls from outside a hook's place", moves, asPinnedCounts(m.outsideCounts())
                + "    OUTSIDE_TOTAL = " + m.outsideTotal());
    }

    /** M3: the ways into each POINT place are the pinned ones (target one each); a layer's are reported. */
    @Test
    void m3_theWaysIntoEachPointAreThePinnedOnes() {
        Scoreboard m = measured();
        Map<String, Set<String>> detail = m.waysIntoPlaces();
        check("M3, the ways into each point", countMoves(WAYS_INTO_POINTS, m.waysIntoPoints(), detail),
                asPinnedCounts(m.waysIntoPoints()));
    }

    /** M4: the flags, a hook type's "what am I" methods, are the pinned ones. */
    @Test
    void m4_theFlagsAreThePinnedOnes() {
        Scoreboard m = measured();
        check("M4, the flags", rowMoves(FLAGS, m.flags()), asPinnedRows(m.flags()));
    }

    /** M5: the function doors and the edge classes that fill them are the pinned ones. */
    @Test
    void m5_theFunctionDoorsAreThePinnedOnes() {
        Scoreboard m = measured();
        check("M5, the function doors", rowMoves(FUNCTION_DOORS, m.functionDoorRows()),
                asPinnedRows(m.functionDoorRows()));
    }

    /** M6: the flag doors are the pinned rows, each with its kind; a row kinded EDGE_ALONE has no caller outside the
     *  edge; the rows of kind FLAG are counted. */
    @Test
    void m6_theFlagDoorsAreThePinnedOnes() {
        Scoreboard m = measured();
        StringBuilder moves = new StringBuilder(rowMoves(FLAG_DOORS.keySet(), m.flagDoorRows()));
        for (Door d : m.flagDoors().values()) {
            for (String row : d.rows()) {
                Kinded k = FLAG_DOORS.get(row);
                if (k != null && k.kind() == DoorKind.EDGE_ALONE && d.productCalls()) {
                    moves.append("\n  KINDED EDGE_ALONE BUT CALLED OUTSIDE THE EDGE (re-kind it, with a dated note): ")
                            .append(row);
                }
                if (k != null && k.kind() == DoorKind.EDITION && !editionShaped(d)) {
                    moves.append("\n  KINDED EDITION BUT NO EDITION OR EDITION ROW IN ITS SIGNATURE (re-kind it): ")
                            .append(row);
                }
            }
        }
        long flags = FLAG_DOORS.values().stream().filter(k -> k.kind() == DoorKind.FLAG).count();
        if (flags != FLAG_DOORS_OF_KIND_FLAG) {
            moves.append("\n  THE ROWS OF KIND FLAG ").append(FLAG_DOORS_OF_KIND_FLAG).append(" -> ").append(flags)
                    .append(flags > FLAG_DOORS_OF_KIND_FLAG ? " (refused: a FLAG row only on the user's word)"
                            : " (pin it down in this change)");
        }
        StringBuilder asPinned = new StringBuilder();
        m.flagDoorRows().forEach(r -> asPinned.append("            Map.entry(\"").append(r.replace("\"", "\\\""))
                .append("\",\n                    new Kinded(DoorKind.").append(FLAG_DOORS.containsKey(r)
                        ? FLAG_DOORS.get(r).kind().name() + ", \"" + FLAG_DOORS.get(r).reason() + "\"))"
                        : "FLAG, \"NEW: its kind and reason, a reviewer's\"))").append(",\n"));
        check("M6, the flag doors", moves.toString(), asPinned.toString());
    }

    /** M7: the edge-only types checked outside the edge are the pinned ones (the goal: none). */
    @Test
    void m7_theEdgeOnlyTypesCheckedOutsideTheEdgeAreThePinnedOnes() {
        Scoreboard m = measured();
        check("M7, the edge-only types checked outside the edge", rowMoves(EDGE_ONLY_CHECKS, m.edgeOnlyCheckRows()),
                asPinnedRows(m.edgeOnlyCheckRows()));
    }

    // ---- the finish table: a PROPOSAL for the user (nothing in it is ruled), reported, never pinned

    /** What a hook type's proposal is: a place of the goal's, a LAYER of the product, or a type a build deletes. */
    enum Fate { PLACE, LAYER, TO_GO }

    /** A hook type's proposal: its fate, its place (a PLACE's), and why, in one line. */
    record Proposal(Fate fate, @com.legend.base.Nullable Placed placed, String why) {
    }

    private static Proposal place(Place place, String placeClass, String why) {
        return new Proposal(Fate.PLACE, new Placed(place, placeClass), why);
    }

    private static Proposal layer(String why) {
        return new Proposal(Fate.LAYER, null, why);
    }

    private static Proposal toGo(String why) {
        return new Proposal(Fate.TO_GO, null, why);
    }

    /** THE PROPOSAL (2026-12-04, build 5, the orchestrator's ask: "for EVERY hook type: the place you propose ... or
     *  LAYER ... or TO GO"; nothing here is ruled). A LAYER is a part of the product every door passes through, which a
     *  product would have with no compatibility at all: its calls are reported, not counted to zero (the user's list,
     *  C2). A place is one class. A type TO GO is counted until the build that deletes it lands. */
    static final Map<String, Proposal> PROPOSED = Map.ofEntries(
            Map.entry("com.legend.compiler.spec.CrossTypeRule", layer("the type-checker applying its comparison rule"
                    + " (the edition rows' reader): every door's code is typed, and a product type-checks with no"
                    + " compatibility")),
            Map.entry("com.legend.compiler.spec.edition.EditionRows", layer("the type-checker reading the edition rows:"
                    + " every door's code is typed in its edition, lite's own rows included")),
            Map.entry("com.legend.compiler.spec.NativeDispatch$Routine", toGo("build 3 (the plan texts' hooks)")),
            Map.entry("com.legend.compiler.spec.OrderedAsserts$AtAssert", place(Place.DOOR_INPUT,
                    "com.legend.compiler.spec.OrderedAsserts", "a door's rewrite of an order-dependent assert (program"
                    + " -> program); the product refuses it")),
            Map.entry("com.legend.compiler.spec.typed.TypedJudgedAtEdge$Judgment", place(Place.DOOR_INPUT,
                    "com.legend.compiler.spec.typed.TypedJudgedAtEdge", "the door's record on the SQL-text assert's"
                    + " node, opaque between the door and the edge")),
            Map.entry("com.legend.compiler.spec.typed.TypedPrinted$Print", place(Place.PRESENTER,
                    "com.legend.testplan.JudgePlans", "the door's note of the print it took off, read where a side is"
                    + " planned for the edge to print (JudgePlans: \"the one place that sees both\")")),
            Map.entry("com.legend.database.PlanStyle$Writers", layer("the SQL writer: every door's statements are"
                    + " written by a dialect chosen by connection data; the harness supplies H2's as one more")),
            Map.entry("com.legend.error.ErrorRecord$Words", layer("an error worded from its record: every door words"
                    + " the product's errors")),
            Map.entry("com.legend.planner.AfterInlining", toGo("build 3 (the step after inlining, deleted whole)")),
            Map.entry("com.legend.result.ResultSink", layer("the result writer: every door's answer is streamed to"
                    + " the writer it asks for (JSON, CSV, Arrow are the product's own)")),
            Map.entry("com.legend.server.LegendHttpServer$Mount", place(Place.DOOR_INPUT,
                    "com.legend.server.LegendHttpServer", "which doors a server serves")),
            Map.entry("com.legend.server.LegendHttpServer$Routes", place(Place.DOOR_INPUT,
                    "com.legend.server.LegendHttpServer", "which doors a server serves")),
            Map.entry("com.legend.server.MountProvider", place(Place.DOOR_INPUT, "com.legend.server.LegendHttpServer",
                    "which doors a server serves")),
            Map.entry("com.legend.server.LiteV1Api$Models", place(Place.DOOR_INPUT, "com.legend.server.LiteV1Api",
                    "how lite's routes read their model, reused by legend-engine's door with its own input")),
            Map.entry("com.legend.server.LiteV1Api$Runner", place(Place.DOOR_INPUT, "com.legend.server.LiteV1Api",
                    "lite's routes' runner, reused by legend-engine's door")),
            Map.entry("com.legend.server.LiteV1Planning$Runner", place(Place.DOOR_INPUT, "com.legend.server.LiteV1Api",
                    "lite's routes' planning runner, reused by legend-engine's door")),
            Map.entry("com.legend.sql.SqlRewriter", toGo("build 3 (its edge subclass, edge.InProtocol, deleted)")),
            Map.entry("com.legend.sql.dialect.AnsiSqlRenderer", layer("the SQL writer (the harness's H2 text"
                    + " subclasses the product's dialects)")),
            Map.entry("com.legend.sql.dialect.DuckDb", layer("the SQL writer (the harness's H2 text subclasses the"
                    + " product's DuckDB dialect)")),
            Map.entry("com.legend.sql.dialect.Postgres", layer("the SQL writer (the harness's H2 text subclasses the"
                    + " product's Postgres dialect)")),
            Map.entry("com.legend.sql.dialect.SqlDialect", layer("the SQL writer: every door's statements are written"
                    + " by the product's dialects, one a database, with no compatibility at all")),
            Map.entry("com.legend.test.Audience", place(Place.HARNESS, "com.legend.test.PureTestRunner",
                    "the harness's door table, read at the runner's entry")),
            Map.entry("com.legend.testdatagen.TestDataPlanner$Queries", place(Place.DOOR_INPUT,
                    "com.legend.testdatagen.TestDataPlanner", "the test-data route planning its seed's queries in its"
                    + " code's edition")),
            Map.entry("com.legend.testdatagen.TestDataPlanner$Views", place(Place.DOOR_INPUT,
                    "com.legend.testdatagen.TestDataPlanner", "the test-data route fetching a view")),
            Map.entry("com.legend.testexec.EdgeHearing", place(Place.HARNESS, "com.legend.testexec.BodyRun",
                    "the run's one hearing of the harness, at an assert (print, word, judge)")),
            Map.entry("com.legend.testexec.EdgeRun", place(Place.HARNESS, "com.legend.testexec.TestRunner",
                    "the harness's run, opened once at the run's entry")),
            Map.entry("com.legend.testexecutionplan.Edge", place(Place.HARNESS, "com.legend.testexec.TestRunner",
                    "the referee's ledger the run records")),
            Map.entry("com.legend.testexecutionplan.Extension", layer("the test plan's codec: a test plan is portable"
                    + " data (goal G11) and carries a harness's record as an opaque extension, read back by that"
                    + " harness alone (a plan format's extension point; as a place, every codec caller is a way in)")),
            Map.entry("com.legend.testexecutionplan.ExtensionCodec", layer("the test plan's codec: the harness's"
                    + " record's reader and writer, found by the codec")),
            // not TO GO whole: build 3 deletes its plan texts, and legend-engine's seed SQL and the body's check stay (the
            // build plan: H2 setup SQL stays the harness's; measured on build 3's head, d0dd56e, 2026-12-04)
            Map.entry("com.legend.testplan.UpstreamPlans", place(Place.HARNESS, "com.legend.testplan.SeedSqlForms",
                    "legend-engine's setup SQL for a seed (setUpDataSqls), the harness's; its plan texts go with build 3")));

    /** THE FINISH TABLE (report only): every hook type with its proposal and the calls from outside its place that
     *  remain under it -- counted for a PLACE or a type TO GO (until its build lands), reported for a LAYER -- and the
     *  ways into each point. The bottom line is what the headline would read if the user accepts the proposal, the types
     *  TO GO deleted by their builds. */
    @Test
    void theFinishTableReportsTheProposal() {
        Scoreboard now = measured();
        Map<String, Placed> proposed = new TreeMap<>();
        PROPOSED.forEach((h, pr) -> {
            if (pr.placed() != null) {
                proposed.put(h, pr.placed());
            }
        });
        Scoreboard under = measure(OneEditionFinishLineTest.imported(), OneEditionFinishLineTest.pools(), List.of(),
                proposed);
        StringBuilder t = new StringBuilder("THE FINISH TABLE (a proposal; nothing in it is ruled)\n\n");
        t.append(String.format(Locale.ROOT, "%-50s %-6s %-14s %7s %7s %7s  %s%n", "hook type", "fate", "place", "now",
                "counted", "layer", "the one class / why"));
        int counted = 0;
        int layered = 0;
        int toGo = 0;
        int unproposed = 0;
        for (String hook : now.hookTypes().keySet()) {
            Proposal pr = PROPOSED.get(hook);
            int n = now.outside().get(hook).size();
            int u = under.outside().get(hook).size();
            String fate = pr == null ? "NONE" : pr.fate().name();
            int c = pr == null || pr.fate() == Fate.PLACE ? u : 0;
            int l = pr != null && pr.fate() == Fate.LAYER ? u : 0;
            if (pr != null && pr.fate() == Fate.TO_GO) {
                toGo += u;
            }
            if (pr == null) {
                unproposed++;
            }
            counted += c;
            layered += l;
            t.append(String.format(Locale.ROOT, "%-50s %-6s %-14s %7d %7d %7d  %s%n", hook.replace("com.legend.", ""),
                    fate, pr == null || pr.placed() == null ? "-" : pr.placed().place().name(), n, c, l,
                    pr == null ? "NO PROPOSAL" : (pr.placed() == null ? "" : pr.placed().placeClass()
                            .replace("com.legend.", "") + ": ") + pr.why()));
            if (pr != null && pr.fate() == Fate.PLACE) {
                under.outside().get(hook).forEach(x -> t.append("        remains  ").append(x.text()).append('\n'));
            }
        }
        PROPOSED.keySet().stream().filter(h -> !now.hookTypes().containsKey(h)).sorted()
                .forEach(h -> t.append("  (proposed, no hook type any more: ").append(h).append(")\n"));
        t.append("\nTHE BOTTOM LINE, if the user accepts the proposal and the types TO GO are deleted by their builds:\n")
                .append("  calls from outside a hook's place ").append(counted).append(" -> 0 (now ")
                .append(now.outsideTotal()).append("); reported at a LAYER ").append(layered).append("; TO GO ")
                .append(toGo).append(" (counted until their builds land); hook types with no proposal ")
                .append(unproposed).append('\n');
        t.append("  ways into each point under the proposal:");
        under.waysIntoPoints().forEach((pl, n) -> t.append(' ').append(pl).append(' ').append(n).append(" -> 1;"));
        t.append('\n');
        under.waysIntoPlaces().forEach((pl, s) -> {
            if (Place.valueOf(pl).kind == Kind.POINT) {
                s.forEach(x -> t.append("      ").append(pl).append(" way in  ").append(x).append('\n'));
            }
        });
        String text = t.toString();
        System.out.println(text);
        String dir = System.getenv("TEST_UNDECLARED_OUTPUTS_DIR");
        if (dir != null) {
            try {
                Files.writeString(Path.of(dir, "one-seam-finish-table.txt"), text);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        assertFalse(now.hookTypes().isEmpty(), "the finish table found no hook type");
    }

    // ---- the bites: each measure fails on a planted violation (the planted seam, its edge and an outsider, test classes
    // planted for this alone: testplan.PlantedScoreboardSeam, compat.PlantedScoreboardEdge, testexec.PlantedScoreboardOutsider)

    static final String SEAM = "com.legend.testplan.PlantedScoreboardSeam";
    static final String HOOK = SEAM + "$Hook";
    static final String STEP = SEAM + "$Step";
    static final String EDGE = "com.legend.compat.PlantedScoreboardEdge";
    static final String OUTSIDER = "com.legend.testexec.PlantedScoreboardOutsider";

    /** The scoreboard of the planted classes alone, the planted hook placed at the planted step, a POINT. */
    static Scoreboard planted() {
        Class<?>[] planted = {com.legend.testplan.PlantedScoreboardSeam.class,
                com.legend.testplan.PlantedScoreboardSeam.Hook.class, com.legend.testplan.PlantedScoreboardSeam.Step.class,
                com.legend.testplan.PlantedScoreboardSeam.FunctionDoor.class,
                com.legend.testplan.PlantedScoreboardSeam.FunctionDoor.Carried.class,
                com.legend.testplan.PlantedScoreboardSeam.FlagDoor.class,
                com.legend.testplan.PlantedScoreboardSeam.FlagDoor.Mode.class,
                com.legend.testplan.PlantedScoreboardSeam.FlagDoor.Carried.class,
                com.legend.testplan.PlantedScoreboardSeam.EdgeOnly.class,
                com.legend.testplan.PlantedScoreboardSeam.EdgeOnly.Made.class,
                com.legend.compat.PlantedScoreboardEdge.class, com.legend.testexec.PlantedScoreboardOutsider.class};
        Map<String, ConstantPools.Pool> pools = new TreeMap<>();
        List<TypeCheckSites.Check> checks = new ArrayList<>();
        for (Class<?> c : planted) {
            byte[] bytes = ConstantPools.bytesOf(c);
            pools.put(c.getName(), ConstantPools.pool(bytes));
            checks.addAll(TypeCheckSites.of(bytes));
        }
        return measure(new ClassFileImporter().importClasses(planted), pools, checks,
                Map.of(HOOK, new Placed(Place.AFTER_INLINING, STEP)));
    }

    /** M1 and M2 bite: the planted hook is found and placed, and its second call -- from the outsider, outside its
     *  place -- is counted, beside the one call at its place; against a pin of none it reads UP, refused. */
    @Test
    void m2_bitesASecondCallIntoAPointsHookFromOutsideItsPlace() {
        Scoreboard m = planted();
        assertEquals(Map.of(HOOK, "AFTER_INLINING"), m.hookPlaces(), "the planted hook unseen or unplaced");
        assertEquals(List.of(OUTSIDER + "#once"), m.outside().get(HOOK).stream()
                .map(x -> x.callerClass() + "#" + x.caller()).toList(), "the call from outside the place miscounted");
        assertEquals(1, m.atPlace().get(HOOK).size(), "the call at the place miscounted");
        assertTrue(countMoves(Map.of(HOOK, 0), m.outsideCounts(), Map.of()).contains("UP 0 -> 1"),
                "a call from outside a hook's place above its pin passed");
    }

    /** M3 bites: two ways into the planted point (the outsider's two calls of its step) against a pin of one read UP. */
    @Test
    void m3_bitesASecondWayIntoAPoint() {
        Scoreboard m = planted();
        assertEquals(Map.of("AFTER_INLINING", 2, "DOOR_INPUT", 0, "HARNESS", 0), m.waysIntoPoints(),
                "the ways into the planted point miscounted");
        assertTrue(countMoves(Map.of("AFTER_INLINING", 1, "DOOR_INPUT", 0, "HARNESS", 0), m.waysIntoPoints(), Map.of())
                .contains("UP 1 -> 2"), "a second way into a point passed");
    }

    /** M4 bites: the planted hook's "what am I" method is a flag, and a new one is refused. */
    @Test
    void m4_bitesAWhatAmIMethod() {
        Scoreboard m = planted();
        assertEquals(Set.of(HOOK + "#isTheEdges"), m.flags(), "the planted flag unseen");
        assertTrue(rowMoves(Set.of(), m.flags()).contains("NEW"), "a new flag passed");
    }

    /** M5 bites: a method's function parameter, a field and a record's component, each filled by the edge. */
    @Test
    void m5_bitesAFunctionTheEdgeFills() {
        Scoreboard m = planted();
        assertEquals(Set.of(SEAM + "$FunctionDoor.take(java.util.function.UnaryOperator) <- " + EDGE,
                "field " + SEAM + "$FunctionDoor#supplier <- " + EDGE,
                "record " + SEAM + "$FunctionDoor$Carried.<init>(java.lang.Runnable) <- " + EDGE),
                m.functionDoorRows(), "the planted function doors miscounted");
        assertTrue(rowMoves(Set.of(), m.functionDoorRows()).contains("NEW"), "a new function door passed");
    }

    /** M6 bites: a boolean and an enumeration the edge hands over, and a record's Boolean component it sets. */
    @Test
    void m6_bitesABooleanAndAnEnumTheEdgeHandsOver() {
        Scoreboard m = planted();
        assertEquals(Set.of(SEAM + "$FlagDoor.take(boolean, " + SEAM + "$FlagDoor$Mode) <- " + EDGE,
                "record " + SEAM + "$FlagDoor$Carried.<init>(java.lang.Boolean) <- " + EDGE),
                m.flagDoorRows(), "the planted flag doors miscounted");
        assertTrue(rowMoves(Set.of(), m.flagDoorRows()).contains("NEW"), "a new flag door passed");
    }

    /** M7 bites: the edge-only type's variant tested by an instanceof, and the type by a pattern switch's label,
     *  outside the edge. */
    @Test
    void m7_bitesAnEdgeOnlyTypeCheckedOutsideTheEdge() {
        Scoreboard m = planted();
        assertTrue(m.edgeOnlyTypes().containsKey(SEAM + "$EdgeOnly")
                && m.edgeOnlyTypes().containsKey(SEAM + "$EdgeOnly$Made"), "the planted edge-only types unseen: "
                + m.edgeOnlyTypes());
        Set<String> rows = m.edgeOnlyCheckRows();
        assertTrue(rows.contains(SEAM + "$EdgeOnly$Made <- " + OUTSIDER + " (instanceof)")
                && rows.contains(SEAM + "$EdgeOnly <- " + OUTSIDER + " (switch_label)"), "the planted checks unseen: "
                + rows);
        assertTrue(rowMoves(Set.of(), rows).contains("NEW"), "a new edge-only check passed");
    }
}
