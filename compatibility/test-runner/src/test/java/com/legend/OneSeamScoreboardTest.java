// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.fail;

import com.tngtech.archunit.core.domain.AccessTarget;
import com.tngtech.archunit.core.domain.JavaAccess;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaCodeUnit;
import com.tngtech.archunit.core.domain.JavaFieldAccess;
import com.tngtech.archunit.core.domain.JavaMethod;
import com.tngtech.archunit.core.domain.JavaModifier;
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
 * cannot see, every number measured from the compiled classes, never from a list a session keeps:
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
            Map.entry("com.legend.test.Audience", new Placed(Place.HARNESS, "com.legend.test.PureTestRunner")));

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
                if (a.getTargetOwner().getName().equals(hook) && a.getOrigin() instanceof JavaMethod m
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
                if (a.getTarget() instanceof AccessTarget.CodeUnitAccessTarget t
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

    /** Whether the concrete class {@code c} outside the edge is made, and made by the edge alone. */
    private static boolean madeByTheEdgeAlone(JavaClass c) {
        boolean edge = false;
        for (JavaAccess<?> make : EdgeOnlyDataTest.makesOf(c)) {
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

    /** The checks of {@code checks} written outside the edge of an edge-only type (or of an edge type itself), the
     *  type's own top-level class's checks of itself left out. */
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
        return new ArrayList<>(one.values());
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

        /** M7's rows, those {@link EdgeOnlyDataTest} already holds left out. */
        Set<String> edgeOnlyCheckRows() {
            Set<String> out = new TreeSet<>();
            edgeOnlyChecks.stream().filter(c -> !heldByEdgeOnlyData(c.type())).forEach(c -> out.add(checkRow(c)));
            return out;
        }

        /** THE HEADLINE (the user's report line), then the ways into each point, then M5 to M7's counts. */
        String headline() {
            StringBuilder b = new StringBuilder();
            b.append("calls from outside a hook's place ").append(outsideTotal()).append(" -> 0; flags ")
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
            b.append("function doors ").append(functionDoors.size()).append(" (").append(functionDoorRows().size())
                    .append(" rows with their edge classes); flag doors ").append(flagDoors.size()).append(" (")
                    .append(flagDoorRows().size()).append(" rows); edge-only types checked outside the edge ")
                    .append(edgeOnlyCheckRows().size()).append(" -> 0 (")
                    .append(edgeOnlyChecks.stream().filter(c -> heldByEdgeOnlyData(c.type())).count())
                    .append(" more held by EdgeOnlyDataTest)\n");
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
            Map.entry("PENDING", "PENDING"));

    /** M2: each hook type's calls from outside its place. */
    static final Map<String, Integer> OUTSIDE = Map.ofEntries(
            Map.entry("PENDING", 0));

    /** M2's total: the headline number, which must reach zero. */
    static final int OUTSIDE_TOTAL = -1;

    /** M3: the ways into each POINT place (target 1 each). */
    static final Map<String, Integer> WAYS_INTO_POINTS = Map.ofEntries(
            Map.entry("PENDING", 0));

    /** M4: the "what am I" methods of the hook types (target none). */
    static final Set<String> FLAGS = Set.of(
            "PENDING");

    /** M5: the function doors, each with an edge class that fills it ("what it is <- the edge's top-level class"). */
    static final Set<String> FUNCTION_DOORS = Set.of(
            "PENDING");

    /** M7: the edge-only types checked outside the edge ("type <- checking class (kind)"); target none. */
    static final Set<String> EDGE_ONLY_CHECKS = Set.of(
            "PENDING");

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
                ? "(held by EdgeOnlyDataTest) " : "").append(c.text()).append('\n'));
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

    /** M7: the edge-only types checked outside the edge are the pinned ones (the goal: none). */
    @Test
    void m7_theEdgeOnlyTypesCheckedOutsideTheEdgeAreThePinnedOnes() {
        Scoreboard m = measured();
        check("M7, the edge-only types checked outside the edge", rowMoves(EDGE_ONLY_CHECKS, m.edgeOnlyCheckRows()),
                asPinnedRows(m.edgeOnlyCheckRows()));
    }
}
