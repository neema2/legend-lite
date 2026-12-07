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
import com.tngtech.archunit.core.domain.JavaField;
import com.tngtech.archunit.core.domain.JavaFieldAccess;
import com.tngtech.archunit.core.domain.JavaMethod;
import com.tngtech.archunit.core.domain.JavaModifier;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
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
 * wrapper's alike, to a fixed point within a class and through every method that hands the hook or its answer on, so a
 * call moved behind a method is still counted where it is made; only a decision made once AT the place, its callers
 * handed a value, lowers it. AND A NUMBER LOWERED BY A LABEL IS NOT CONSOLIDATION EITHER (the guard's independent
 * audit, 2026-12-04, its F6, F7, F15 and F16): the headline is measured three ways side by side, two of them with no
 * label at all, and every label is pinned, moved only on the user's word.
 *
 * <p>THE HEADLINE, FOUR WAYS (the user rules which is the headline), printed in this order: FIRST the one a person can
 * act on, THE RULED SEAMS ALONE -- the method level with only the goal table's ruled seams as places ({@link #RULED}:
 * the edition rows read in the package {@code compiler.spec.edition}, the harness's door table at its run entry (the
 * step after inlining was the third until build 3 deleted it); the door's input and presenter name no product hook
 * type), nothing of the proposal, and beside it what it reads if {@code CrossTypeRule} is ruled part of the edition's seam; then:
 * <ol>
 *   <li><b>RAW</b>: no places; every call written outside the edge into a method of a hook type, and each wrapper's
 *       callers (below).</li>
 *   <li><b>METHOD LEVEL</b>: no places; the hook is the METHODS the edge overrides or implements -- for a concrete
 *       product type the edge subclasses, the methods its subclass declares (the harness's H2 text overrides
 *       {@code raw} of two dialects, nothing else); for an interface or an abstract type the edge implements, every
 *       method it implements; for a type an edge lambda stands for, its abstract method.</li>
 *   <li><b>UNDER THE PROPOSAL</b> (a proposal, not ruled): each hook type's label ({@link #PROPOSED}): a PLACE's calls
 *       from outside its one class counted, a LAYER's reported, a type TO GO counted until the build that deletes it
 *       lands, an OPEN row counted.</li>
 * </ol>
 *
 * <p>THE MEASURES:
 * <ul>
 *   <li><b>M1, the hook types</b>: the first guard's (a {@code com.legend} type outside the edge that an edge class or
 *       lambda implements) and the CONCRETE types outside the edge that an edge class extends (the harness's SQL
 *       writers), each with how it was found.</li>
 *   <li><b>M2, the calls into a hook</b>, the three views above. A call is counted where its receiver's static type is
 *       the hook type; a product class that implements the hook and calls ANOTHER instance through it (a decorator
 *       forwarding to a delegate, {@code ProgramRunner$Through}) is counted, and only a class calling ITSELF is left
 *       out (the type itself, its nested classes, and a subclass calling a superclass's inherited code), unless it
 *       calls a method the edge overrides (a template method, the second audit's fix 1). A call
 *       through a product subtype or implementation of the hook (a {@code ProgramSink}, a product SQL rewriter) cannot
 *       reach the edge's implementation, which implements no such type; where that product class forwards to the
 *       hook, its method is a wrapper, and a call written on any type its class implements reaches the wrapper BY
 *       DISPATCH and is counted (the audit's F2, F10 and F21). A WRAPPER is a method that makes a counted call; every method of the
 *       same top-level class that calls a wrapper is one too, to a fixed point (a private helper hides no caller); each
 *       call of a wrapper from ANOTHER class is counted; and where the wrapper hands the hook or its answer on (its
 *       result a hook type, a part of one, a boolean or an enumeration: a FORWARDER), its caller is a wrapper in turn,
 *       to a fixed point across classes. A wrapper that does its own work with the hook and answers something else ends
 *       the chain: its callers are counted, theirs are not. Where a chain ends is decided by a return type, so every
 *       method where one ends is PINNED, a label in effect: a new one is refused (the second audit's fix 5). (The
 *       literal fixed point -- every caller up to the doors --
 *       is reported beside the raw view, never pinned: it counts the product's whole call graph above the type-checker
 *       and the SQL writer.)</li>
 *   <li><b>M3, the ways into each POINT place</b> under the proposal: every call, method reference and constructor call
 *       from another class, the EDGE'S INCLUDED (the audit's F5: the door's server is made by the edge), to a code unit
 *       of the place's class that reaches its hook (calls it, or calls one that does, within the class). A POINT in a
 *       flow has ONE way in, the target. A LAYER's ways in are reported. A point whose callers are all outside the import
 *       reads 0 and is said so ("not measured").</li>
 *   <li><b>M4, the flags</b>: a hook type's "what am I" methods (no parameter, answering a boolean or an enumeration),
 *       at the raw and at the method level. The edition rows' own two are the ruled exception (AGENTS.md: "Flags are
 *       allowed nowhere but inside the edition rows' one reader"): pinned, beside the count, never in it.</li>
 *   <li><b>THE NAMED OBJECTS</b> (the audit's F11): a static final field of the core or the test runner whose type is
 *       a hook type, implements one or holds one ({@code NoEdgeRun.NONE}, {@code NoEdge.NONE}), and each read of
 *       it from another class: the product choosing its own hook implementation BY NAME, the door's other side of the
 *       same switch.</li>
 *   <li><b>M5, the function doors</b> (blind spot 1 of the build plan's section 1a): every method, constructor (a record's
 *       among them: its components) or field of the core or the test runner typed as a {@code java.util.function} type,
 *       {@code Runnable} or {@code Callable}, that an edge or compatibility class fills -- a hook no type of ours names.</li>
 *   <li><b>M6, the flag doors</b> (blind spot 2): every method, constructor (a record's components) or field of the core
 *       or the test runner typed {@code boolean}, {@code Boolean} or an enumeration declared outside the edge, that an
 *       edge or compatibility class calls or sets -- the way a flag rides in as DATA. Each row has a KIND, a reviewer's,
 *       by THE PLAN'S TEST (checklist line 2 of the build plan's section 1a): "a value a door, the harness or an edition
 *       sets, directly or as data on a node or a plan record, and that product or test-runner code branches on, is a
 *       FLAG, whatever it is called".</li>
 *   <li><b>M7, the edge-only types checked outside the edge</b> (blind spot 3): every {@code instanceof}, cast or
 *       pattern-switch label ({@link TypeCheckSites}) written outside the edge of a type only edge or compatibility
 *       classes implement or make, a type {@link EdgeOnlyDataTest} holds included (it pins that such a variant exists,
 *       never where it is checked: the audit's F12); and every test of a value's CLASS on a hook type, an
 *       implementation of one or an edge-only type: a {@code getClass()} call, a named object compared by identity, a
 *       class literal compared or tested (the audit's F4: {@code planner.PlanMaker}'s
 *       {@code decided.getClass() != dialect.getClass()}). The goal is empty.</li>
 * </ul>
 * Blind spot 4, a catch that continues on another path, is held by no measure here: the census of broad catches is
 * {@code ErrorShapeGuardrailTest} and {@code SystemErrorShapeGuardrailTest} (a source scan, by file; the build's record
 * says what it covers).
 *
 * <p>PINNED ON MAIN (2026-12-06, the roadmap's step 0, {@code docs/records/build-guard-pin-2026-12-06/BUILD.md}): every
 * pin was set at what the guard measured on {@code main} at e515db55 -- the calls from outside a hook's place (the ruled
 * seams alone) 166, raw 320, method level 317; the flags 4; the hook types 22, each listed. A first pin at the measured
 * value is no raise. FROM HERE NO PIN MOVES UP WITHOUT THE USER'S WORD, quoted in a dated note beside it: a new hook
 * type, a new call into a hook from outside its place, a new flag, a new chain end, function door, flag door, named
 * object or edge-only check fails the build. A pin moves down only in the change that lowers it, with a dated note.
 *
 * <p>EVERY PIN IS EXACT, as the repository's ledgers are: a number above its pin fails (refused: it moves up only on
 * the user's word), and a number below it fails too ("pin it down in this change", with a dated note naming the step).
 * A new row of a named list fails; a row that went fails until it is taken out. THE LABELS ARE PINNED TOO
 * ({@link #LABELS}: each hook type's proposal, each place's kind, each flag door's kind): a label that moves fails,
 * refused, until the user's own word is quoted in a dated note beside it -- never "pin it down" -- and in a change that
 * moves a label, every drop of a number the labels decide (the proposal's counts, a layer's, the ways in) is refused the
 * same way. A drop of the proposal's count that the raw count does not match is a label's, not the code's, and is
 * refused so too, whatever else moved.
 *
 * <p>THE LIMITS, said plainly. THE IMPORT is the guard target's product, authored-door and edge jars (the core, the
 * test runner, the authored doors' {@code planner} package, the core's edge and compatibility's test runner and test
 * harness): the PCT harness ({@code pct/}, {@code org.finos.legend.lite.pct}: its channel B builds a run's edge, its
 * routes choose the door) and the corpus harness ({@code spec/}, {@code com.legend.rcorpus}: its observer implements
 * the test runner's) are NOT imported, so a hook only they implement or fill is unseen; whether they are in the goal's
 * scope is the user's to rule. A LAMBDA or method reference built over a hook is counted once, where it is written; its
 * later calls are not seen, and no lambda is a wrapper (its caller is the JDK's). A WRAPPER'S CHAIN stops at a method
 * that does its own work with the hook (above), so a call moved behind such a method IN ANOTHER CLASS can lower the raw
 * and method-level counts by the calls that reached the old caller through its own class or by dispatch: seen first in
 * build 7's (b), 2026-12-04 (the hearing's print asked through {@code BodyRun}: raw 7 -> 6, the literal fixed point
 * 6,293 -> 6,294). No bounded chain is proof against wrapping, and the literal fixed point, which is, counts the whole
 * call graph above a hook and moves with every caller the product adds: it is REPORTED beside the raw view, so a raw
 * drop it does not match is visible, and judging such a drop is the reviewer's. A call on another instance of a superclass of the caller is read as the
 * caller calling itself. A VALUE-LEVEL flag (a nullable field the edge sets and the product tests for null, a label
 * compared with a literal, a NAME compared to select behaviour: a function's, a test's, a dialect's) is no parameter
 * type and is not seen, and nor is a value that changes inside a pinned door (a DATA row whose edge call starts passing a
 * constant only it uses: the rows are signatures, not values). A function the edge passes inside a collection, or that
 * an edge hook returns, is no function door, and a JDK functional interface outside {@code java.util.function} other
 * than {@code Runnable} and {@code Callable} (a {@code Comparator}) is none either. A flag as an int, a String, an
 * {@code Optional} or a collection is no flag door, and a "what am I" with a parameter, or answering a String, is no
 * M4 flag. A cast javac writes for an erased generic is a cast to M7 as a written one is; an identity compare of a value
 * held in a local variable, and a class compared through a helper, are not seen. M7 does not see (the guard's second
 * audit, 2026-12-04): an {@code instanceof} or a cast of a PRODUCT implementation of a hook ({@code instanceof NoEdgeRun}:
 * only a class test is read on such a type); an identity written as {@code NONE.equals(x)} or
 * {@code Objects.equals(x, NONE)}; an identity with a named object whose type only HOLDS a hook (the guard's
 * branch's example, {@code PlanStyle.PRODUCT}, is gone from main with the setup-SQL build, PR #153). A PLACE is one class per hook type, but a place of the goal's spans several classes
 * across its hook types (under the proposal today the door's input two, the harness four), and a call moved into a
 * NESTED class of a place counts as at the place. THE METHOD LEVEL counts a class's call of its OWN method where the
 * edge overrides it (a template method: the product's renderer calling {@code raw}, the harness's override running
 * there); a class's other calls of itself are exempt.
 */
class OneSeamScoreboardTest {

    // ---- what is the edge's, and what is ours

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

    /** Whether {@code callerClass} is at {@code placeClass}: the class or a class nested in it (a call moved into a
     *  NESTED class of a place counts as at the place), or, for a place that is a package ({@code a.b.}, the edition's
     *  reader), any class in it. */
    static boolean atPlace(String callerClass, @com.legend.base.Nullable String placeClass) {
        if (placeClass == null) {
            return false;
        }
        if (placeClass.endsWith(".")) {
            return callerClass.startsWith(placeClass);
        }
        return callerClass.equals(placeClass) || callerClass.startsWith(placeClass + "$");
    }

    // ---- THE LABELS: the proposal (nothing in it is ruled), each label pinned, moved only on the user's word

    /** A place's kind: a POINT in a flow has one way in (pinned, target 1); a LAYER is passed through by the product's
     *  own roads (reported). */
    enum Kind { POINT, LAYER }

    /** The five places of the goal's table, each with its kind (the scoreboard spike's, 2026-12-03, pinned in
     *  {@link #LABELS}: the audit's F7 asks whether the presenter, which the goal's table gives one call site, is a
     *  POINT -- the user's to rule; its ways in are reported either way). */
    enum Place {
        TYPE_CHECKER(Kind.LAYER), DOOR_INPUT(Kind.POINT), PRESENTER(Kind.LAYER), AFTER_INLINING(Kind.POINT),
        HARNESS(Kind.POINT),
        // which doors a server serves (the user, 2026-12-07 ~10:20Z, "Okay on the 6", ruling 6 of the one-seam map:
        // an allowed place; build G2)
        SERVER(Kind.POINT);

        final Kind kind;

        Place(Kind kind) {
            this.kind = kind;
        }
    }

    /** A hook type's place: which of the five, and the ONE class that may call it. */
    record Placed(Place place, String placeClass) {
    }

    /** What a hook type's proposal is: a place of the goal's, a LAYER of the product (reported, not counted), a type a
     *  build deletes (counted until it lands; its place kept until then where it has one), or an OPEN row (counted:
     *  the user's to rule). */
    enum Fate { PLACE, LAYER, TO_GO, OPEN }

    /** A hook type's proposal: its fate, its place (a PLACE's, or a type TO GO's until its build lands), and why. */
    record Proposal(Fate fate, @com.legend.base.Nullable Placed placed, String why) {

        /** The label line {@link #LABELS} pins. */
        String label() {
            return fate + (placed == null ? "" : " " + placed.place() + " at " + placed.placeClass());
        }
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

    private static Proposal toGoAt(Place place, String placeClass, String why) {
        return new Proposal(Fate.TO_GO, new Placed(place, placeClass), why);
    }

    private static Proposal open(String why) {
        return new Proposal(Fate.OPEN, null, why);
    }

    /** THE PROPOSAL (2026-12-04, build 5; the orchestrator's ask: "for EVERY hook type: the place you propose ... or
     *  LAYER ... or TO GO"; NOTHING HERE IS RULED, and every label is pinned in {@link #LABELS}). A LAYER is a part of
     *  the product every door passes through, which a product would have with no compatibility at all -- it has a
     *  product implementation of its own: its calls are reported, not counted to zero. A place is one class. A type TO
     *  GO is counted until the build that deletes it lands. An OPEN row is counted: the user's to rule. */
    static final Map<String, Proposal> PROPOSED = Map.ofEntries(
            Map.entry("com.legend.compiler.spec.CrossTypeRule", layer("the type-checker applying its comparison rule"
                    + " (lite's own, LiteCrossTypeRule): every door's code is typed, and a product type-checks with no"
                    + " compatibility")),
            Map.entry("com.legend.compiler.spec.edition.EditionRows", layer("the type-checker reading the edition rows:"
                    + " every door's code is typed in its edition, lite's own rows included")),
            // (com.legend.compiler.spec.OrderedAsserts$AtAssert, a LAYER since the guard's audit, 2026-12-04: gone 2026-12-07, the one-seam goal's deletes build, item 5 (ordered-asserts-as-data): OrderedAsserts.found answers the order-dependent asserts as data (OrderedAsserts$Found); the product refuses them, the door (compat.UpstreamTestBodies) rewrites them with a generic typed-tree replace; a shrink)
            Map.entry("com.legend.compiler.spec.typed.TypedJudgedAtEdge$Judgment", place(Place.DOOR_INPUT,
                    "com.legend.compiler.spec.typed.TypedJudgedAtEdge", "the door's record on the SQL-text assert's"
                    + " node, opaque between the door and the edge")),
            Map.entry("com.legend.compiler.spec.typed.TypedPrinted$Print", place(Place.PRESENTER,
                    "com.legend.testplan.JudgePlans", "the door's note of the print it took off, read where a side is"
                    + " planned for the edge to print (JudgePlans: \"the one place that sees both\")")),
            // (com.legend.error.ErrorRecord$Words, a LAYER: gone 2026-12-07, the one-seam goal's deletes build, item 1 (error-words-as-data): ErrorRecord.sentence() words lite's code directly and ErrorRecord.wrapped(sentence) places any code sentence in the frames and after the position, data; edge.PureMessages words legend-engine's and legend-pure's from the record's code and values; a shrink)
            Map.entry("com.legend.result.ResultSink", layer("the result writer: every door's answer is streamed to"
                    + " the writer it asks for (JSON, CSV, Arrow are the product's own)")),
            Map.entry("com.legend.server.LegendHttpServer$Mount", place(Place.SERVER,
                    "com.legend.server.LegendHttpServer", "which doors a server serves")),
            Map.entry("com.legend.server.LegendHttpServer$Routes", place(Place.SERVER,
                    "com.legend.server.LegendHttpServer", "which doors a server serves")),
            // SERVER since build G2 (the user, 2026-12-07 ~10:20Z, "Okay on the 6", ruling 6): DOOR_INPUT until then
            Map.entry("com.legend.server.MountProvider", place(Place.SERVER, "com.legend.server.LegendHttpServer",
                    "which doors a server serves")),
            Map.entry("com.legend.server.LiteV1Api$Models", place(Place.DOOR_INPUT, "com.legend.server.LiteV1Api",
                    "how lite's routes read their model, reused by legend-engine's door with its own input")),
            Map.entry("com.legend.server.LiteV1Api$Runner", place(Place.DOOR_INPUT, "com.legend.server.LiteV1Api",
                    "lite's routes' runner, reused by legend-engine's door")),
            Map.entry("com.legend.server.LiteV1Planning$Runner", place(Place.DOOR_INPUT, "com.legend.server.LiteV1Api",
                    "lite's routes' planning runner, reused by legend-engine's door")),
            Map.entry("com.legend.test.Audience", place(Place.HARNESS, "com.legend.test.PureTestRunner",
                    "the harness's door table, read at the runner's entry")),
            // LAYERS since the guard's audit (2026-12-04, the orchestrator's ask): the test runner implements both
            Map.entry("com.legend.testdatagen.TestDataPlanner$Queries", layer("the test-data planner's own reads: the"
                    + " test runner implements them (testplan.GeneratedTestData), legend-engine's route supplies its own")),
            Map.entry("com.legend.testdatagen.TestDataPlanner$Views", layer("the test-data planner's own reads: the"
                    + " test runner implements them (testplan.GeneratedTestData), legend-engine's route supplies its own")),
            Map.entry("com.legend.testexec.EdgeHearing", place(Place.HARNESS, "com.legend.testexec.BodyRun",
                    "the run's one hearing of the harness, at an assert (print, word, judge)")),
            Map.entry("com.legend.testexec.EdgeRun", place(Place.HARNESS, "com.legend.testexec.TestRunner",
                    "the harness's run, opened once at the run's entry")),
            Map.entry("com.legend.testexecutionplan.Edge", place(Place.HARNESS, "com.legend.testexec.TestRunner",
                    "the referee's ledger the run records")),
            // OPEN since the guard's audit (2026-12-04, its F13): no implementer outside compatibility, so no layer
            Map.entry("com.legend.testexecutionplan.Extension", open("for the user: a harness's record riding in the"
                    + " test plan, implemented by compatibility alone: a place (the plan's codec, TestPlanJson, which"
                    + " reads it back) or gone with the referee's ledger (build 7's known remainder)")),
            Map.entry("com.legend.testexecutionplan.ExtensionCodec", open("for the user: the harness's record's reader"
                    + " and writer, found by the codec, implemented by compatibility alone: as Extension")),
            // not TO GO whole: build 3 deletes its plan texts, and legend-engine's seed SQL and the body's check stay (the
            // build plan: H2 setup SQL stays the harness's; measured on build 3's head, d0dd56e, 2026-12-04)
            Map.entry("com.legend.testplan.UpstreamPlans", place(Place.HARNESS, "com.legend.testplan.SeedSqlForms",
                    "legend-engine's setup SQL for a seed (setUpDataSqls), the harness's; its plan texts go with build 3")));

    /** The label lines the pin holds: each hook type's proposal, each place's kind, each flag door's kind but DATA's
     *  (listed), and DATA's count. */
    static Set<String> labelLines(Map<String, Proposal> proposed, Map<String, Kinded> flagDoors) {
        Set<String> out = new TreeSet<>();
        proposed.forEach((h, p) -> out.add("hook " + h + ": " + p.label()));
        for (Place p : Place.values()) {
            out.add("place " + p + ": " + p.kind);
        }
        flagDoors.forEach((row, k) -> {
            if (k.kind() != DoorKind.DATA) {
                out.add("flag door " + row + ": " + k.kind());
            }
        });
        out.add("flag doors of kind DATA: " + flagDoors.values().stream().filter(k -> k.kind() == DoorKind.DATA).count());
        RULED.forEach((h, place) -> out.add("ruled seam " + h + ": " + place));
        RULED_LAYERS.forEach((h, toGo) -> {
            out.add("ruled layer " + h);
            toGo.forEach(site -> out.add("ruled layer " + h + ", still counted until its build: " + site));
        });
        return out;
    }

    /** Whether the labels moved from their pin (a line gone with its hook type aside). */
    static boolean labelsMoved() {
        Set<String> now = labelLines(PROPOSED, FLAG_DOORS);
        Set<String> hooks = measured().hookTypes().keySet();
        return now.stream().anyMatch(r -> !LABELS.contains(r))
                || LABELS.stream().anyMatch(r -> !now.contains(r) && !goneWithItsType(r, hooks));
    }

    /** The moves of the labels {@code now} against {@code pinned}: each refused, the user's word -- but the line of a
     *  hook type the code no longer has ({@code hooks} the measured ones), which leaves with its type: take it out in
     *  that change, with a dated note. */
    static String labelMoves(Set<String> pinned, Set<String> now, Set<String> hooks) {
        StringBuilder b = new StringBuilder();
        now.stream().filter(r -> !pinned.contains(r)).forEach(r -> b.append("\n  A LABEL MOVED IN (refused: a label is"
                + " the user's to rule; quote the user's word in a dated note beside it): ").append(r));
        pinned.stream().filter(r -> !now.contains(r)).forEach(r -> b.append(goneWithItsType(r, hooks)
                ? "\n  GONE WITH ITS HOOK TYPE (take the line out in this change, with a dated note): "
                : "\n  A LABEL MOVED OUT (refused: a label is the user's to rule; quote the user's word in a dated note"
                        + " beside it): ").append(r));
        return b.toString();
    }

    /** Whether {@code line} is a hook type's label and the type is no hook any more. */
    static boolean goneWithItsType(String line, Set<String> hooks) {
        if (!line.startsWith("hook ")) {
            return false;
        }
        String hook = line.substring("hook ".length(), line.indexOf(": "));
        return !hooks.contains(hook);
    }

    // ---- the index: every access written in a class of ours, read once

    /** One access written in a class of ours (the edge's too): a call, a method reference, a constructor's call or
     *  reference. {@code key} is the target's name and parameter types; {@code unit} the code unit it resolves to. */
    record Access(String callerClass, String caller, String callerUnit, int line, String owner, String name,
            String key, String unit, boolean reference, boolean constructor, boolean edge) {

        String id() {
            return callerUnit + ":" + line + "->" + unit + (reference ? "&" : "");
        }

        boolean inALambda() {
            return caller.startsWith("lambda$");
        }
    }

    /** Everything the measures read from one import, made once. */
    static final class Index {
        final JavaClasses classes;
        final Set<String> hooks;
        final List<Access> all = new ArrayList<>();
        final Map<String, List<Access>> byUnit = new HashMap<>();
        final Map<String, JavaCodeUnit> units = new HashMap<>();
        /** Each hook type's methods ({@code name(params)}), instance methods alone, {@code Object}'s left out. */
        final Map<String, Set<String>> keys = new TreeMap<>();
        /** Each hook type's methods an edge class overrides or implements, or an edge lambda stands for. */
        final Map<String, Set<String>> hooked = new TreeMap<>();
        /** The calls written outside the edge into each hook type, a class's calls to itself left out. */
        final Map<String, List<Access>> direct = new TreeMap<>();
        /** Every access, by the target's name and parameter types (a call by dispatch). */
        final Map<String, List<Access>> byKey = new HashMap<>();

        Index(JavaClasses classes, Map<String, ConstantPools.Pool> pools, Set<String> hooks) {
            this.classes = classes;
            this.hooks = hooks;
            for (String h : hooks) {
                Set<String> k = new TreeSet<>();
                if (classes.contain(h)) {
                    for (JavaMethod m : classes.get(h).getAllMethods()) {
                        if (!m.getOwner().getName().equals("java.lang.Object")
                                && !m.getModifiers().contains(JavaModifier.STATIC)) {
                            k.add(key(m.getName(), m.getRawParameterTypes()));
                        }
                    }
                }
                keys.put(h, k);
                hooked.put(h, new TreeSet<>());
            }
            for (JavaClass c : classes) {
                if (!ours(c.getName())) {
                    continue;
                }
                for (JavaCodeUnit u : c.getCodeUnits()) {
                    units.put(u.getFullName(), u);
                }
                boolean edge = inEdge(c.getName());
                add(c.getMethodCallsFromSelf(), false, false, edge);
                add(c.getMethodReferencesFromSelf(), true, false, edge);
                add(c.getConstructorCallsFromSelf(), false, true, edge);
                add(c.getConstructorReferencesFromSelf(), true, true, edge);
                if (edge) {
                    for (String h : hooks) {
                        if (c.isAssignableTo(h)) {
                            for (JavaMethod m : c.getMethods()) {
                                String k = key(m.getName(), m.getRawParameterTypes());
                                if (!m.getModifiers().contains(JavaModifier.STATIC) && keys.get(h).contains(k)) {
                                    hooked.get(h).add(k);
                                }
                            }
                        }
                    }
                }
            }
            // an edge lambda stands for its type's abstract methods
            pools.forEach((name, pool) -> {
                if (inEdge(name)) {
                    pool.indySites().keySet().forEach(type -> {
                        if (hooks.contains(type) && classes.contain(type)) {
                            for (JavaMethod m : classes.get(type).getAllMethods()) {
                                String k = key(m.getName(), m.getRawParameterTypes());
                                if (m.getModifiers().contains(JavaModifier.ABSTRACT) && keys.get(type).contains(k)) {
                                    hooked.get(type).add(k);
                                }
                            }
                        }
                    });
                }
            });
            for (String h : hooks) {
                direct.put(h, new ArrayList<>());
            }
            for (Access a : all) {
                byKey.computeIfAbsent(a.key(), k -> new ArrayList<>()).add(a);
                if (a.edge() || a.constructor()) {
                    continue;
                }
                String h = hookOf(a);
                // a class calling itself is exempt, but not where the method is one the edge overrides: the edge's
                // override runs there (a template method: the product's renderer calling raw, which the harness
                // overrides; the guard's second audit, its fix 1)
                if (h != null && (!callsItself(a) || hooked.get(h).contains(a.key()))) {
                    direct.get(h).add(a);
                }
            }
        }

        static String key(String name, List<JavaClass> params) {
            StringBuilder b = new StringBuilder(name).append('(');
            for (int i = 0; i < params.size(); i++) {
                b.append(i == 0 ? "" : ",").append(params.get(i).getName());
            }
            return b.append(')').toString();
        }

        private void add(Collection<? extends JavaAccess<?>> accesses, boolean reference, boolean constructor,
                boolean edge) {
            for (JavaAccess<?> a : accesses) {
                String owner = a.getTargetOwner().getName();
                if (!ours(owner) || !(a.getTarget() instanceof AccessTarget.CodeUnitAccessTarget t)) {
                    continue;
                }
                String unit = t.resolveMember().map(m -> m.getFullName()).orElse(t.getFullName());
                Access x = new Access(a.getOriginOwner().getName(), a.getOrigin().getName(),
                        a.getOrigin().getFullName(), a.getLineNumber(), owner, t.getName(),
                        key(t.getName(), t.getRawParameterTypes()), unit, reference, constructor, edge);
                all.add(x);
                byUnit.computeIfAbsent(unit, k -> new ArrayList<>()).add(x);
            }
        }

        /** The hook type a call goes into: its receiver's static type, where that is a hook type with the method; null
         *  otherwise. A call through a product subtype or implementation of a hook (a {@code ProgramSink}, a product
         *  {@code SqlRewriter}) cannot reach the edge's implementation, which implements no such type (else it would be
         *  a hook type itself), but where that product class forwards to the hook, its method is a wrapper and the call
         *  reaches it BY DISPATCH ({@link #reach}: the audit's F2, F10 and F21). */
        @com.legend.base.Nullable
        String hookOf(Access a) {
            return !a.constructor() && hooks.contains(a.owner()) && keys.get(a.owner()).contains(a.key()) ? a.owner()
                    : null;
        }

        /** Whether {@code a} is a class calling itself: the type itself or a class nested in it, or a subclass calling
         *  a superclass's inherited code (the audit's F10: an implementer calling ANOTHER instance through the hook's
         *  interface is counted). */
        boolean callsItself(Access a) {
            String c = a.callerClass();
            String t = a.owner();
            if (c.equals(t) || c.startsWith(t + "$")) {
                return true;
            }
            return classes.contain(t) && !classes.get(t).isInterface() && classes.contain(c)
                    && classes.get(c).isAssignableTo(t);
        }

        /** Whether a type is a hook type, implements one or extends one. */
        boolean hookish(JavaClass t) {
            return ours(t.getName()) && hooks.stream().anyMatch(t::isAssignableTo);
        }

        /** Whether a wrapper hands the hook or its answer on: its result a hook type or a part of one, a boolean or an
         *  enumeration. */
        boolean forwards(JavaCodeUnit u) {
            if (!(u instanceof JavaMethod m)) {
                return false;
            }
            JavaClass r = m.getRawReturnType();
            String n = r.getName();
            return n.equals("boolean") || n.equals("java.lang.Boolean") || r.isEnum() || hookish(r);
        }
    }

    // ---- M1 to M4

    /** One call into a hook: where it is written, what it calls, how (a call, or a method reference), and through what
     *  (empty for a direct call; a wrapper's kind otherwise). */
    record Site(String callerClass, String caller, int line, String target, boolean reference, String via) {
        String text() {
            return callerClass + "#" + caller + ":" + line + " -> " + target + (reference ? " (a method reference)" : "")
                    + (via.isEmpty() ? "" : " (through " + via + ")");
        }
    }

    static Site site(Access a, String via) {
        String target = a.unit();
        int open = target.indexOf('(');
        String bare = open < 0 ? target : target.substring(0, open);
        int dot = bare.lastIndexOf('.');
        String owner = dot < 0 ? bare : bare.substring(0, dot);
        return new Site(a.callerClass(), a.caller(), a.line(), owner.substring(owner.lastIndexOf('.') + 1) + "."
                + a.name(), a.reference(), via);
    }

    /** The hook types the first guard finds, and the CONCRETE types outside the edge that an edge class extends (the
     *  first guard counts an abstract superclass alone: {@code compat.HarnessText}'s subclasses of the product's DuckDB
     *  and Postgres writers were unseen, until the setup-SQL build deleted them, PR #153; none is left on main). Each with how it was found. */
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

    /** What a hook's calls reach: the counted ones, the ones at its place, and the wrappers found. */
    record Reach(List<Site> counted, List<Site> atPlace, Set<String> wrappers, Set<String> ends) {
    }

    /** The calls into {@code hook} written outside the edge ({@code keys} the methods counted, null for all), outside
     *  {@code placeClass}: the direct ones, and each wrapper's callers -- a wrapper's class's own methods that call it
     *  being wrappers too, to a fixed point, and a forwarder's callers (every caller, with {@code literal}) wrappers in
     *  turn, to a fixed point across classes. */
    static Reach reach(Index ix, String hook, @com.legend.base.Nullable Set<String> keys,
            @com.legend.base.Nullable String placeClass, boolean literal) {
        List<Site> counted = new ArrayList<>();
        List<Site> at = new ArrayList<>();
        Set<String> wrappers = new TreeSet<>();
        Set<String> seen = new HashSet<>();
        Deque<String> work = new ArrayDeque<>();
        for (Access a : ix.direct.get(hook)) {
            if (keys != null && !keys.contains(a.key())) {
                continue;
            }
            if (atPlace(a.callerClass(), placeClass)) {
                at.add(site(a, ""));
                continue;
            }
            if (seen.add(a.id())) {
                counted.add(site(a, ""));
            }
            if (!a.inALambda() && wrappers.add(a.callerUnit())) {
                work.push(a.callerUnit());
            }
        }
        Set<String> ends = new TreeSet<>();
        while (!work.isEmpty()) {
            String w = work.pop();
            JavaCodeUnit wu = ix.units.get(w);
            if (wu == null) {
                continue;
            }
            String home = top(wu.getOwner().getName());
            boolean forwards = literal || ix.forwards(wu);
            String via = (wu instanceof JavaMethod ? (forwards ? "a forwarder, " : "")
                    + (wu.getModifiers().contains(JavaModifier.STATIC) ? "a static wrapper" : "an instance wrapper")
                    : "a constructor that calls it");
            for (Access b : callers(ix, wu)) {
                if (b.edge() || atPlace(b.callerClass(), placeClass)) {
                    continue;
                }
                if (top(b.callerClass()).equals(home)) {
                    // the class's own code: its method that calls a wrapper is one too (a private helper hides no caller)
                    if (!b.inALambda() && wrappers.add(b.callerUnit())) {
                        work.push(b.callerUnit());
                    }
                    continue;
                }
                if (seen.add(b.id())) {
                    counted.add(site(b, via));
                }
                if (!forwards) {
                    // the chain ends here: this wrapper's callers are counted, theirs are not
                    ends.add(wu.getOwner().getName() + "#" + wu.getName());
                }
                if (forwards && !b.inALambda() && wrappers.add(b.callerUnit())) {
                    work.push(b.callerUnit());
                }
            }
        }
        return new Reach(counted, at, wrappers, ends);
    }

    /** The calls of the code unit {@code w}: those that resolve to it, and, for an instance method a subtype may
     *  override, those written on a type its class implements or extends, which reach it BY DISPATCH (a decorator of a
     *  hook, {@code ProgramRunner$Through}, called through {@code ProgramSink}). */
    static List<Access> callers(Index ix, JavaCodeUnit w) {
        List<Access> out = new ArrayList<>(ix.byUnit.getOrDefault(w.getFullName(), List.of()));
        if (!(w instanceof JavaMethod m) || m.getModifiers().contains(JavaModifier.STATIC)
                || m.getModifiers().contains(JavaModifier.PRIVATE)) {
            return out;
        }
        JavaClass home = m.getOwner();
        for (Access b : ix.byKey.getOrDefault(Index.key(m.getName(), m.getRawParameterTypes()), List.of())) {
            if (!b.unit().equals(w.getFullName()) && !b.owner().equals(home.getName())
                    && ix.classes.contain(b.owner()) && home.isAssignableTo(b.owner())) {
                out.add(b);
            }
        }
        return out;
    }

    /** The ways into {@code placeClass} for {@code hook}: every call, method reference and constructor call from another
     *  class -- the edge's included -- to a code unit of the place that reaches the hook (calls it, or calls one that
     *  does, within the place). */
    static List<Site> waysIn(Index ix, String hook, String placeClass) {
        Set<String> reaching = new HashSet<>();
        Deque<String> work = new ArrayDeque<>();
        for (Access a : ix.direct.get(hook)) {
            if (atPlace(a.callerClass(), placeClass) && reaching.add(a.callerUnit())) {
                work.push(a.callerUnit());
            }
        }
        while (!work.isEmpty()) {
            JavaCodeUnit u = ix.units.get(work.pop());
            for (Access b : u == null ? List.<Access>of() : callers(ix, u)) {
                if (atPlace(b.callerClass(), placeClass) && reaching.add(b.callerUnit())) {
                    work.push(b.callerUnit());
                }
            }
        }
        Set<String> seen = new HashSet<>();
        List<Site> out = new ArrayList<>();
        for (String r : new TreeSet<>(reaching)) {
            JavaCodeUnit u = ix.units.get(r);
            for (Access b : u == null ? List.<Access>of() : callers(ix, u)) {
                if (!atPlace(b.callerClass(), placeClass) && seen.add(b.id())) {
                    out.add(site(b, b.edge() ? "the edge" : ""));
                }
            }
        }
        out.sort(java.util.Comparator.comparing(Site::text));
        return out;
    }

    /** The named objects: each static final field of ours outside the edge whose type is a hook type, implements or
     *  extends one, or holds one in an instance field, with each read of it from another top-level class outside the
     *  edge. */
    static Map<String, List<String>> namedObjects(Index ix) {
        Map<String, List<String>> out = new TreeMap<>();
        for (JavaClass c : ix.classes) {
            if (!ours(c.getName()) || inEdge(c.getName())) {
                continue;
            }
            for (JavaField f : c.getFields()) {
                JavaClass t = f.getRawType();
                if (!f.getModifiers().contains(JavaModifier.STATIC) || !f.getModifiers().contains(JavaModifier.FINAL)
                        || !(ix.hookish(t) || holdsAHook(ix, t))) {
                    continue;
                }
                List<String> reads = new ArrayList<>();
                for (JavaFieldAccess a : f.getAccessesToSelf()) {
                    String origin = a.getOriginOwner().getName();
                    if (a.getAccessType() == JavaFieldAccess.AccessType.GET && ours(origin) && !inEdge(origin)
                            && !top(origin).equals(top(c.getName()))) {
                        reads.add(origin + "#" + a.getOrigin().getName() + ":" + a.getLineNumber());
                    }
                }
                if (!reads.isEmpty()) {
                    reads.sort(null);
                    out.put(c.getName() + "." + f.getName() + " (" + t.getName() + ")", reads);
                }
            }
        }
        return out;
    }

    private static boolean holdsAHook(Index ix, JavaClass t) {
        if (!ours(t.getName())) {
            return false;
        }
        for (JavaField f : t.getFields()) {
            if (!f.getModifiers().contains(JavaModifier.STATIC) && ix.hookish(f.getRawType())) {
                return true;
            }
        }
        return false;
    }

    /** The edition rows' own flags: the ruled exception (AGENTS.md, the one-seam goal: "Flags are allowed nowhere but
     *  inside the edition rows' one reader"). */
    static boolean ruledFlag(String flag) {
        return flag.startsWith("com.legend.compiler.spec.edition.EditionRows#");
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

    /** A door the edge goes through: what it fills (a code unit's signature, or a field), the types of it the measure
     *  took (a function's, a flag's), and the edge's sites. */
    record Door(String what, String owner, List<String> taken, Set<String> edgeSites, Set<String> edgeClasses,
            boolean productCalls) {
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
        Map<String, List<String>> params = new TreeMap<>();
        Map<String, Boolean> productCalls = new TreeMap<>();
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
                List<JavaClass> ps = t.getRawParameterTypes();
                if (ps.stream().noneMatch(takes)) {
                    continue;
                }
                String what = (t.getName().equals("<init>") && isRecord(a.getTargetOwner()) ? "record " : "")
                        + t.getFullName();
                sites.computeIfAbsent(what, k -> new TreeSet<>()).add(c.getName() + "#" + a.getOrigin().getName() + ":"
                        + a.getLineNumber());
                by.computeIfAbsent(what, k -> new TreeSet<>()).add(top(c.getName()));
                owners.put(what, owner);
                params.put(what, ps.stream().filter(takes).map(JavaClass::getName).toList());
                productCalls.computeIfAbsent(what, k -> productCalls(t));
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
                params.put(what, List.of(a.getTarget().getRawType().getName()));
                productCalls.putIfAbsent(what, false);
            }
        }
        Map<String, Door> out = new TreeMap<>();
        sites.forEach((what, s) -> out.put(what, new Door(what, owners.get(what), params.get(what), s, by.get(what),
                productCalls.get(what))));
        return out;
    }

    /** Whether a class of ours outside the edge goes through {@code target} too (a call or a reference). */
    private static boolean productCalls(AccessTarget.CodeUnitAccessTarget t) {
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
     *  the edge calls, and their fields of such a type that the edge sets (the audit's F19). */
    static Map<String, Door> flagDoors(JavaClasses classes) {
        return doors(classes, OneSeamScoreboardTest::flagType, true);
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

    /** Whether a check's kind tests a value's class: a {@code getClass()}, a named object compared by identity, a class
     *  literal compared or tested. */
    static boolean classTest(TypeCheckSites.Kind kind) {
        return kind == TypeCheckSites.Kind.GET_CLASS || kind == TypeCheckSites.Kind.IDENTITY
                || kind == TypeCheckSites.Kind.CLASS_LITERAL;
    }

    /** The checks of {@code checks} written outside the edge, the type's own top-level class's checks of itself left
     *  out: an {@code instanceof}, a cast or a switch's label of an edge-only type (or an edge type itself), and a test
     *  of a value's class on one of those or on a type {@code hookish} accepts (a hook type, or an implementation of
     *  one). A pattern's cast of the type its instanceof or switch label tested in the same method is that one check. */
    static List<TypeCheckSites.Check> edgeOnlyChecks(List<TypeCheckSites.Check> checks, Set<String> edgeOnly,
            Predicate<String> hookish) {
        Map<String, TypeCheckSites.Check> one = new TreeMap<>();
        for (TypeCheckSites.Check c : checks) {
            if (inEdge(c.owner()) || !ours(c.owner()) || top(c.owner()).equals(top(c.type()))) {
                continue;
            }
            boolean edgeOwned = inEdge(c.type()) || edgeOnly.contains(c.type());
            if (!edgeOwned && !(classTest(c.kind()) && hookish.test(c.type()))) {
                continue;
            }
            String k = c.owner() + "#" + c.method() + ":" + c.line() + " " + c.type()
                    + (classTest(c.kind()) ? " " + c.kind() : "");
            one.merge(k, c, (a, b) -> rank(a.kind()) >= rank(b.kind()) ? a : b);
        }
        Set<String> tested = new TreeSet<>();
        one.values().stream().filter(c -> c.kind() == TypeCheckSites.Kind.INSTANCEOF
                || c.kind() == TypeCheckSites.Kind.SWITCH_LABEL)
                .forEach(c -> tested.add(c.owner() + "#" + c.method() + " " + c.type()));
        return new ArrayList<>(one.values().stream().filter(c -> c.kind() != TypeCheckSites.Kind.CAST
                || !tested.contains(c.owner() + "#" + c.method() + " " + c.type())).toList());
    }

    /** A check's strength, the strongest kind naming a site: a switch's label, then an instanceof, then a cast (a class
     *  test is its own site). */
    private static int rank(TypeCheckSites.Kind kind) {
        return switch (kind) {
            case SWITCH_LABEL -> 2;
            case INSTANCEOF, GET_CLASS, IDENTITY, CLASS_LITERAL -> 1;
            case CAST -> 0;
        };
    }

    /** The row a pin holds for a check: the type, the checking class's top-level class and the kind. */
    static String checkRow(TypeCheckSites.Check c) {
        return c.type() + " <- " + top(c.owner()) + " (" + c.kind().name().toLowerCase(Locale.ROOT) + ")";
    }

    /** Whether {@link EdgeOnlyDataTest} holds {@code type}: a row of its as a variant the edge alone makes (it pins the
     *  variant's maker, never where it is checked: counted here). */
    static boolean heldByEdgeOnlyData(String type) {
        return EdgeOnlyDataTest.OPEN.keySet().stream().anyMatch(k -> k.startsWith("variant " + type + ":"));
    }

    // ---- the measure

    /** One hook type's counts: raw; method level; method level with the RULED seams alone as places; under the
     *  proposal counted, at a layer, at its place; and its ways in under the proposal. */
    record Calls(int raw, int method, int ruled, int counted, int layer, int at, int ways) {
    }

    static Calls c(int raw, int method, int ruled, int counted, int layer, int at, int ways) {
        return new Calls(raw, method, ruled, counted, layer, at, ways);
    }

    /** THE GOAL'S RULED SEAMS, each hook type a ruling names with its one place -- a class, or a package (ending in a
     *  dot) -- read from AGENTS.md's one-seam table (the user, 2026-12-03, "yes to both"), nothing of the proposal: the
     *  edition rows, read by the type-checker's reader, the package {@code compiler.spec.edition}; the harness's door
     *  table ({@code test.Audience}), at the harness's run entry ({@code test.PureTestRunner}) (the planner's step
     *  after inlining was the third until build 3 deleted it, on main since PR #148). The door's input and the door's
     *  presenter are seams of the table that name no product hook type (admit and present are the door's own code), so they place nothing. A
     *  row moves only on the user's word ({@link #LABELS}). */
    static final Map<String, String> RULED = Map.of(
            "com.legend.compiler.spec.edition.EditionRows", "com.legend.compiler.spec.edition.",
            "com.legend.test.Audience", "com.legend.test.PureTestRunner",
            // which doors a server serves, a place: the user, 2026-12-07 ~10:20Z, "Okay on the 6", to ruling 6 of the
            // one-seam map (docs/records/one-seam-map-2026-12-07/MAP.md); build G2. The provider asked once at
            // startup, the mount once, and each module's answer by its prefix, data (no call asks a module its prefix
            // or which path it reads), all inside the server
            "com.legend.server.MountProvider", "com.legend.server.LegendHttpServer",
            "com.legend.server.LegendHttpServer$Mount", "com.legend.server.LegendHttpServer",
            "com.legend.server.LegendHttpServer$Routes", "com.legend.server.LegendHttpServer");

    /** THE GOAL'S RULED LAYERS: a hook type ruled a LAYER of the product, the same for every asker, its calls reported,
     *  not counted -- but the sites a build of the roadmap deletes, named here each as {@code caller#method -> target}
     *  and counted until that build lands. A row moves only on the user's word ({@link #LABELS}).
     *  The result writer: the user, 2026-12-07 ~10:20Z, "Okay on the 6", to ruling 1 of the one-seam map (its plumbing
     *  -- ResultSink's columns, batch and end, Output.writerFor, Batcher, the program and plan runners' streaming -- is
     *  the product's own, a LAYER; each door's CHOICE of writer to be its presenter's one decision, NOT DONE: see
     *  {@link #theDoorsChoicesOfWriterAreThePinnedOnes}); build G2. Still counted: the walk's cardinality holder and the body
     *  run's sink that wraps it (B3, walk-cardinality-holder), and a body's verdict answered as host rows (B4,
     *  verdict-as-answer), as the map lists them. */
    static final Map<String, Set<String>> RULED_LAYERS = Map.of(
            "com.legend.result.ResultSink", Set.of(
                    "com.legend.testexec.SideShapes$Cardinality#answers -> ResultSink.answers",
                    "com.legend.testexec.SideShapes$Cardinality#batch -> ResultSink.batch",
                    "com.legend.testexec.SideShapes$Cardinality#columns -> ResultSink.columns",
                    "com.legend.testexec.SideShapes$Cardinality#end -> ResultSink.end",
                    "com.legend.testexec.TestRunner$Moved#columns -> ResultSink.columns",
                    "com.legend.testexec.TestRunner$Moved#columns -> Output.writerFor",
                    "com.legend.testexec.SideShapes#host -> Output.writerFor",
                    "com.legend.testexec.SideShapes#host -> Batcher.start",
                    "com.legend.testexec.SideShapes#host -> Batcher.row",
                    "com.legend.testexec.SideShapes#host -> Batcher.end",
                    "com.legend.testexec.TestRunner#run -> SideShapes.host"));

    /** A site's key in {@link #RULED_LAYERS}: its caller's method and its target, no line. */
    static String layerKey(Site s) {
        return s.callerClass() + "#" + s.caller() + " -> " + s.target();
    }
    // (2026-12-06: the row "planner.AfterInlining at planner.StepAfterInlining" left with its seam: build 3 of the
    // one-edition program deleted the step, its commit Z, and the table is back to four places -- the user, 2026-12-04,
    // "Okay", piece 1's batch 3, row 5, AGENTS.md's one-seam table; on main since PR #148. The place AFTER_INLINING
    // stays in the guard's vocabulary with no hook of the product placed there: the bites plant their point in it)

    /** The comparison rule the typer applies, which the ruled-seams number also reads AS PART OF the edition's seam
     *  (reported beside it, not pinned: whether it is, is the user's to rule). */
    static final String CROSS_TYPE_RULE = "com.legend.compiler.spec.CrossTypeRule";

    /** Everything the guard measures, from one import. */
    record Scoreboard(Map<String, String> hookTypes, Map<String, Proposal> proposed, Map<String, Set<String>> hooked,
            Map<String, List<Site>> raw, Map<String, List<Site>> method, Map<String, List<Site>> ruled,
            int ruledWithCrossType, Map<String, List<Site>> counted,
            Map<String, List<Site>> layer, Map<String, List<Site>> atPlace, Map<String, List<Site>> waysIn,
            int literal, Set<String> ends, Set<String> flags, Map<String, List<String>> named, Map<String, Door> functionDoors,
            Map<String, Door> flagDoors, Map<String, String> edgeOnlyTypes, List<TypeCheckSites.Check> edgeOnlyChecks) {

        static int total(Map<String, List<Site>> m) {
            return m.values().stream().mapToInt(List::size).sum();
        }

        Map<String, Calls> calls() {
            Map<String, Calls> out = new TreeMap<>();
            hookTypes.keySet().forEach(h -> out.put(h, new Calls(raw.get(h).size(), method.get(h).size(),
                    ruled.get(h).size(), counted.get(h).size(), layer.get(h).size(), atPlace.get(h).size(),
                    waysIn.getOrDefault(h, List.of()).size())));
            return out;
        }

        /** The M4 flags at the method level: the "what am I" methods the edge overrides or implements. */
        Set<String> methodFlags() {
            Set<String> out = new TreeSet<>();
            for (String f : flags) {
                int hash = f.indexOf('#');
                if (hooked.getOrDefault(f.substring(0, hash), Set.of()).contains(f.substring(hash + 1) + "()")) {
                    out.add(f);
                }
            }
            return out;
        }

        static long unruled(Set<String> flags) {
            return flags.stream().filter(f -> !ruledFlag(f)).count();
        }

        /** The ways into each place under the proposal (the union of its hooks' ways in, each site once). */
        Map<String, Set<String>> waysIntoPlaces() {
            Map<String, Set<String>> out = new TreeMap<>();
            for (Place p : Place.values()) {
                out.put(p.name(), new TreeSet<>());
            }
            waysIn.forEach((h, s) -> s.forEach(site -> out.get(proposed.get(h).placed().place().name()).add(site.text())));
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

        Map<String, Integer> namedCounts() {
            Map<String, Integer> out = new TreeMap<>();
            named.forEach((f, r) -> out.put(f, r.size()));
            return out;
        }

        /** Whether {@code c} is written at a proposed place of its type's hook (reported beside it, still counted). */
        boolean atAProposedPlace(TypeCheckSites.Check c) {
            Proposal p = proposed.containsKey(c.type()) ? proposed.get(c.type()) : proposed.get(top(c.type()));
            return p != null && p.placed() != null && OneSeamScoreboardTest.atPlace(c.owner(), p.placed().placeClass());
        }

        /** M7's rows: every check. */
        Set<String> edgeOnlyCheckRows() {
            Set<String> out = new TreeSet<>();
            edgeOnlyChecks.forEach(c -> out.add(checkRow(c)));
            return out;
        }

        /** THE HEADLINE (the user's report line, three ways), then the ways into each point, then the rest. */
        String headline() {
            StringBuilder b = new StringBuilder();
            long through = raw.values().stream().flatMap(List::stream).filter(x -> !x.via().isEmpty()).count();
            int layered = total(layer);
            int placed = total(atPlace);
            b.append("calls from outside a hook's place, four ways (the user rules which is the headline):\n");
            b.append("  (iv)  THE RULED SEAMS ALONE, method level: ").append(total(ruled)).append(" -> 0 (the edition"
                    + " rows read in compiler.spec.edition, the harness's door table at its run entry, which doors a server serves"
                    + " in the server; the result writer a layer, its walk residue counted; ").append(ruledWithCrossType).append(" if CrossTypeRule is ruled part of"
                    + " the edition's seam)\n");
            b.append("  (i)   raw, no places: ").append(total(raw)).append(" -> 0 (").append(total(raw) - through)
                    .append(" direct, ").append(through).append(" through a wrapper, ").append(ends.size())
                    .append(" chains ending at a method that answers no hook, flag or part of one; the literal fixed"
                    + " point, every caller up to the doors, would read ").append(literal).append(")\n");
            b.append("  (ii)  method level, no places: ").append(total(method)).append(" -> 0 (the methods the edge"
                    + " overrides or implements)\n");
            b.append("  (iii) under the proposal (PROPOSED, NOT RULED): ").append(total(counted)).append(" -> 0 counted;")
                    .append(" at a layer ").append(layered).append(" (reported); at a place ").append(placed).append('\n');
            Set<String> mf = methodFlags();
            b.append("flags ").append(unruled(flags)).append(" -> 0 (method level ").append(unruled(mf))
                    .append("; beside them the edition rows' ").append(flags.size() - unruled(flags))
                    .append(", the ruled exception); hook types ").append(hookTypes.size()).append(", each listed (")
                    .append(proposed.values().stream().filter(p -> p.fate() == Fate.PLACE).count()).append(" PLACE, ")
                    .append(proposed.values().stream().filter(p -> p.fate() == Fate.LAYER).count()).append(" LAYER, ")
                    .append(proposed.values().stream().filter(p -> p.fate() == Fate.TO_GO).count()).append(" TO_GO, ")
                    .append(proposed.values().stream().filter(p -> p.fate() == Fate.OPEN).count())
                    .append(" OPEN, proposed)\n");
            b.append("ways into each point (under the proposal):");
            Set<String> held = new TreeSet<>();
            proposed.values().stream().filter(p -> p.placed() != null).forEach(p -> held.add(p.placed().place().name()));
            waysIntoPoints().forEach((p, n) -> b.append(' ').append(p).append(' ').append(n).append(n > 0 ? ""
                    : held.contains(p) ? " (not measured: no imported class calls it)" : " (no hook placed there)")
                    .append(" -> 1;"));
            b.append("  (layers, reported:");
            waysIntoPlaces().forEach((p, s) -> {
                if (Place.valueOf(p).kind == Kind.LAYER) {
                    b.append(' ').append(p).append(' ').append(s.size()).append(';');
                }
            });
            b.append(")\n");
            long kindFlag = flagDoorRows().stream().filter(r -> FLAG_DOORS.containsKey(r)
                    && FLAG_DOORS.get(r).kind() == DoorKind.FLAG).count();
            b.append("named objects ").append(named.size()).append(" (").append(named.values().stream()
                    .mapToInt(List::size).sum()).append(" reads from another class); function doors ")
                    .append(functionDoors.size()).append(" (").append(functionDoorRows().size())
                    .append(" rows with their edge classes); flag doors (kind FLAG) ").append(kindFlag)
                    .append(" -> 0 (").append(flagDoorRows().size()).append(" rows of ").append(flagDoors.size())
                    .append(" code units and fields, every kind); edge-only types checked outside the edge ")
                    .append(edgeOnlyCheckRows().size()).append(" -> 0 (").append(edgeOnlyChecks.stream()
                    .filter(c -> classTest(c.kind())).count()).append(" of them class tests, ")
                    .append(edgeOnlyChecks.stream().filter(c -> heldByEdgeOnlyData(c.type())).count())
                    .append(" of a type EdgeOnlyDataTest holds, ").append(edgeOnlyChecks.stream()
                    .filter(this::atAProposedPlace).count()).append(" at a proposed place)\n");
            return b.toString();
        }
    }

    /** The measure of {@code classes}, their pools and their type checks, with {@code proposed}. */
    static Scoreboard measure(JavaClasses classes, Map<String, ConstantPools.Pool> pools,
            List<TypeCheckSites.Check> checks, Map<String, Proposal> proposed) {
        Map<String, String> types = hookTypes(classes, pools);
        Index ix = new Index(classes, pools, types.keySet());
        Map<String, List<Site>> raw = new TreeMap<>();
        Map<String, List<Site>> method = new TreeMap<>();
        Map<String, List<Site>> ruled = new TreeMap<>();
        Set<String> ends = new TreeSet<>();
        int ruledWithCrossType = 0;
        Map<String, List<Site>> counted = new TreeMap<>();
        Map<String, List<Site>> layer = new TreeMap<>();
        Map<String, List<Site>> atPlace = new TreeMap<>();
        Map<String, List<Site>> ways = new TreeMap<>();
        int literal = 0;
        Map<String, Proposal> known = new TreeMap<>();
        for (String hook : types.keySet()) {
            Proposal p = proposed.getOrDefault(hook, open("NO PROPOSAL"));
            known.put(hook, p);
            Reach r = reach(ix, hook, null, null, false);
            raw.put(hook, r.counted());
            ends.addAll(r.ends());
            literal += reach(ix, hook, null, null, true).counted().size();
            List<Site> m = reach(ix, hook, ix.hooked.get(hook), null, false).counted();
            method.put(hook, m);
            List<Site> rs = RULED.containsKey(hook) ? reach(ix, hook, ix.hooked.get(hook), RULED.get(hook), false)
                    .counted() : RULED_LAYERS.containsKey(hook)
                    ? m.stream().filter(x -> RULED_LAYERS.get(hook).contains(layerKey(x))).toList() : m;
            ruled.put(hook, rs);
            ruledWithCrossType += hook.equals(CROSS_TYPE_RULE) ? reach(ix, hook, ix.hooked.get(hook),
                    RULED.get("com.legend.compiler.spec.edition.EditionRows"), false).counted().size() : rs.size();
            String placeClass = p.placed() == null ? null : p.placed().placeClass();
            Reach under = reach(ix, hook, null, placeClass, false);
            atPlace.put(hook, under.atPlace());
            counted.put(hook, p.fate() == Fate.LAYER ? List.of() : under.counted());
            layer.put(hook, p.fate() == Fate.LAYER ? under.counted() : List.of());
            if (placeClass != null) {
                ways.put(hook, waysIn(ix, hook, placeClass));
            }
        }
        Map<String, String> edgeOnly = edgeOnlyTypes(classes, pools);
        Predicate<String> hookish = n -> classes.contain(n) && ix.hookish(classes.get(n));
        return new Scoreboard(types, known, ix.hooked, raw, method, ruled, ruledWithCrossType, counted, layer, atPlace,
                ways, literal, ends, OneSeamLedgerTest.whatAmI(classes, types.keySet()), namedObjects(ix), functionDoors(classes),
                flagDoors(classes), edgeOnly, edgeOnlyChecks(checks, edgeOnly.keySet(), hookish));
    }

    private static Scoreboard measured;

    /** The measure of the system's jars (the guard target's product, authored-door and edge jars), made once. */
    static synchronized Scoreboard measured() {
        if (measured == null) {
            List<TypeCheckSites.Check> checks = TypeCheckSites.ofJars(ConstantPools.jars("legend.product.jars",
                    "legend.authored.jars", "legend.edge.jars"), n -> ours(n) && !inEdge(n), OneSeamScoreboardTest::ours);
            measured = measure(OneEditionFinishLineTest.imported(), OneEditionFinishLineTest.pools(), checks, PROPOSED);
        }
        return measured;
    }

    // ---- comparing a measure with its pins (exact: up refused, down pinned down in its change)

    /** The moves of {@code measured} against {@code pinned}, a count per row; empty when they are equal. With
     *  {@code labelsDecide}, a drop is refused while the labels moved ({@link #labelsMoved}). */
    static String countMoves(Map<String, Integer> pinned, Map<String, Integer> measured,
            Map<String, ? extends Collection<String>> detail, boolean labelsDecide, boolean labelsMoved) {
        return countMoves(pinned, measured, detail, labelsDecide, labelsMoved, Integer.MAX_VALUE);
    }

    /** {@link #countMoves(Map, Map, Map, boolean, boolean)}, a drop the labels decide pinned down only as far as
     *  {@code labelFree}, a label-free number, fell (the guard's second audit, fix 3); more is a label's drop. */
    static String countMoves(Map<String, Integer> pinned, Map<String, Integer> measured,
            Map<String, ? extends Collection<String>> detail, boolean labelsDecide, boolean labelsMoved, int labelFree) {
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
                boolean byLabel = labelsDecide && (labelsMoved || pin - now > labelFree);
                b.append("\n  DOWN ").append(pin).append(" -> ").append(now).append(byLabel
                        ? " (refused: the labels moved, or its label-free number fell " + Math.max(0, labelFree)
                        + ": a label's drop, the user's word): "
                        : " (pin it down in this change, with a dated note naming the step): ").append(k);
                if (!byLabel) {
                    continue;
                }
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

    /** The moves of each hook type's counts against their pins. Raw, method level and the ruled seams are label-free
     *  (the ruled seams move only on the user's word): a drop is pinned down. The proposal's numbers are a label's, so
     *  each drop is checked against a label-free number (the guard's second audit, fixes 3 and 4): a drop of the
     *  counted calls is pinned down only as far as the raw count fell, or the calls moved into the place (its at-place
     *  count and its ways in rose: a real consolidation, pinned with its dated note); a drop at a layer only as far as
     *  the raw count fell; anything more is a label's drop, refused. While the labels differ from their pin, every drop
     *  they decide is refused. */
    static String callMoves(Map<String, Calls> pinned, Map<String, Calls> now, boolean labelsMoved) {
        StringBuilder b = new StringBuilder();
        Set<String> keys = new TreeSet<>(pinned.keySet());
        keys.addAll(now.keySet());
        for (String k : keys) {
            Calls p = pinned.get(k);
            Calls n = now.get(k);
            if (p == null) {
                b.append("\n  NEW HOOK TYPE (refused: a glorified if, the user, 2026-12-03): ").append(k).append(" = ")
                        .append(n);
                continue;
            }
            if (n == null) {
                b.append("\n  GONE (take its row out in this change, with a dated note): ").append(k);
                continue;
            }
            int rawDrop = Math.max(0, p.raw() - n.raw());
            int moved = Math.max(0, n.at() - p.at()) + Math.max(0, n.ways() - p.ways());
            one(b, k, "raw", p.raw(), n.raw(), null);
            one(b, k, "method level", p.method(), n.method(), null);
            one(b, k, "the ruled seams alone", p.ruled(), n.ruled(), null);
            one(b, k, "counted under the proposal", p.counted(), n.counted(), labelsMoved ? "the labels moved"
                    : p.counted() - n.counted() > rawDrop + moved ? "the raw count fell " + rawDrop + " and "
                    + moved + " moved into the place: a label's drop, not the code's" : null);
            one(b, k, "at a layer", p.layer(), n.layer(), labelsMoved ? "the labels moved"
                    : p.layer() - n.layer() > rawDrop ? "the raw count fell " + rawDrop
                    + ": a label's drop, not the code's" : null);
            moved(b, k, "at its place", p.at(), n.at(), labelsMoved);
            moved(b, k, "ways in", p.ways(), n.ways(), labelsMoved);
        }
        return b.toString();
    }

    private static void one(StringBuilder b, String hook, String what, int pin, int now,
            @com.legend.base.Nullable String refusedDrop) {
        if (now > pin) {
            b.append("\n  UP ").append(pin).append(" -> ").append(now).append(" ").append(what)
                    .append(" (refused: a pin moves up only on the user's word): ").append(hook);
        } else if (now < pin) {
            b.append("\n  DOWN ").append(pin).append(" -> ").append(now).append(" ").append(what).append(refusedDrop != null
                    ? " (refused: " + refusedDrop + "; the user's word): "
                    : " (pin it down in this change, with a dated note naming the step): ").append(hook);
        }
    }

    /** A move of a count that rises when calls move INTO a place (its at-place count, its ways in): pinned with its
     *  dated note either way, refused while the labels moved. The point's own ways-in pin holds the target. */
    private static void moved(StringBuilder b, String hook, String what, int pin, int now, boolean labelsMoved) {
        if (now != pin) {
            b.append("\n  ").append(now > pin ? "UP " : "DOWN ").append(pin).append(" -> ").append(now).append(' ')
                    .append(what).append(labelsMoved ? " (refused: the labels moved; the user's word): "
                            : " (pin it in this change, with a dated note naming the step): ").append(hook);
        }
    }

    /** One total against its pin. */
    static String totalMove(String what, int pin, int now, boolean refuseDrop) {
        if (now > pin) {
            return "\n  " + what + " " + pin + " -> " + now + " (refused: up only on the user's word)";
        }
        if (now < pin) {
            return "\n  " + what + " " + pin + " -> " + now + (refuseDrop ? " (refused: the labels moved, or its"
                    + " label-free number fell less: a label's drop, not the code's; the user's word)"
                    : " (pin it down in this change, with a dated note naming the step)");
        }
        return "";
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
                .append(v instanceof String s ? "\"" + s + "\"" : v instanceof Calls x ? "c(" + x.raw() + ", "
                        + x.method() + ", " + x.ruled() + ", " + x.counted() + ", " + x.layer() + ", " + x.at() + ", "
                        + x.ways() + ")" : v).append("),\n"));
        return b.toString();
    }

    private static void check(String measure, String moves, String asPinned) {
        if (!moves.isEmpty()) {
            fail("THE ONE-SEAM SCOREBOARD (AGENTS.md, the one-seam goal and its amendment):\n" + measured().headline()
                    + "\n" + measure + " moved:" + moves + "\n\nThe measure, as pinned:\n" + asPinned);
        }
    }

    // ---- the pins. Re-read 2026-12-04 after the guard's independent audit (its fixes 1 to 9), on the working branch at
    // 6477455 merged into the guard's branch. Exact; up only on the user's word, down with a dated note naming the step.

    /** The grammar level's type name, as two of M6's rows spell it in their measured signatures: written in two parts
     *  because {@code ParserBoundaryArchTest.dialectIsConfinedToTheNamedClasses} reads every source for the whole name,
     *  and these rows name the type as data, referencing nothing (the guard writes its own patterns so). */
    private static final String GRAMMAR_LEVEL = "com.legend.parser." + "GrammarLevel";

    /** THE LABELS (fix 1 of the guard's audit, 2026-12-04): each hook type's proposal, each place's kind, each flag
     *  door's kind but DATA's, and DATA's count. A line that moves is refused until the user's word is quoted in a
     *  dated note beside it. First pinned 2026-12-04: the proposal as the orchestrator asked it that day (OrderedAsserts
     *  and the test-data planner's reads LAYERS, Extension and its codec OPEN rows), and the flag doors' kinds by the
     *  plan's test (fix 5). */
    static final Set<String> LABELS = Set.of(
            // 2026-12-06: first pinned on main (e515db55), at what the guard measures there, as its report prints it;
            // the rows' history before it is the guard's branch's (claude/build-guard-f4703r, build-5.md), the
            // changes on main in docs/records/build-guard-pin-2026-12-06/BUILD.md
            "flag door com.legend.Compiler.compileFailures(com.legend.protocol.Protocol$PureModelContextData, com.legend.compiler.spec.edition.Edition) <- com.legend.edge.ModelInput: EDITION",
            "flag door com.legend.Compiler.compileFailures(java.lang.String, " + GRAMMAR_LEVEL + ", com.legend.compiler.spec.edition.Edition) <- com.legend.edge.ModelInput: FLAG",
            "flag door com.legend.Compiler.compileModel(java.lang.String, " + GRAMMAR_LEVEL + ") <- com.legend.edge.ModelInput: FLAG",
            "flag door com.legend.TypedQuery.inEdition(com.legend.compiler.spec.edition.Edition) <- com.legend.edge.EngineComparisons: EDITION",
            "flag door com.legend.TypedQuery.inEdition(com.legend.compiler.spec.edition.Edition) <- com.legend.edge.PureComparisons: EDITION",
            "flag door com.legend.protocol.ModelComposer.model(com.legend.protocol.Protocol$PureModelContextData, com.legend.protocol.PureComposer$Style) <- com.legend.edge.PureV1Routes: FLAG",
            "flag door com.legend.protocol.PureComposer.lambda(com.legend.json.Json$Obj, com.legend.protocol.PureComposer$Style) <- com.legend.edge.PureV1Routes: FLAG",
            "flag door com.legend.protocol.PureComposer.lambda(java.lang.String, com.legend.protocol.PureComposer$Style) <- com.legend.edge.PureV1Routes: FLAG",
            "flag door com.legend.test.Audience.options(boolean) <- com.legend.compat.ServiceTestRunner: FLAG",
            "flag door com.legend.testdatagen.TestDataPlanner.seed(com.legend.compiler.element.ModelContext, com.legend.protocol.spec.LambdaFunction, java.lang.String, boolean, com.legend.testdatagen.TestDataPlanner$Queries) <- com.legend.edge.TestDataRoutes: FLAG",
            "flag door record com.legend.compiler.spec.edition.EditionRows$WhenTyped.<init>(com.legend.compiler.spec.edition.EditionRows$Fact, com.legend.model.FunctionId) <- com.legend.edge.EngineEditionRows: EDITION",
            "flag door record com.legend.compiler.spec.edition.EditionRows$WhenTyped.<init>(com.legend.compiler.spec.edition.EditionRows$Fact, com.legend.model.FunctionId) <- com.legend.edge.PureEditionRows: EDITION",
            "flag door record com.legend.compiler.spec.edition.EditionRows$WhenTyped.<init>(com.legend.compiler.spec.edition.EditionRows$Fact, com.legend.model.FunctionId) <- com.legend.edge.UpstreamTies: EDITION",
            "flag door record com.legend.compiler.spec.edition.EditionRows$WhenTyped.<init>(com.legend.compiler.spec.edition.EditionRows$Fact, com.legend.model.FunctionId, java.lang.String) <- com.legend.edge.EmptyCellTexts: EDITION",
            "flag door record com.legend.compiler.spec.typed.ExecutionContext$PostProcessors.<init>(java.util.Map, boolean, boolean) <- com.legend.compat.SqlTextAtTheDoor: FLAG",
            "flag door record com.legend.testexecutionplan.PrintedAnswer$BooleanValue.<init>(java.lang.Boolean) <- com.legend.compat.PrintedSides: EDGE_ALONE",
            "flag doors of kind DATA: 31",
            "hook com.legend.compiler.spec.CrossTypeRule: LAYER",
            // (hook com.legend.compiler.spec.OrderedAsserts$AtAssert: LAYER -- gone 2026-12-07, the one-seam goal's deletes build, item 5 (ordered-asserts-as-data): OrderedAsserts.found answers the order-dependent asserts as data (OrderedAsserts$Found); the product refuses them, the door (compat.UpstreamTestBodies) rewrites them with a generic typed-tree replace; a shrink)
            "hook com.legend.compiler.spec.edition.EditionRows: LAYER",
            "hook com.legend.compiler.spec.typed.TypedJudgedAtEdge$Judgment: PLACE DOOR_INPUT at com.legend.compiler.spec.typed.TypedJudgedAtEdge",
            "hook com.legend.compiler.spec.typed.TypedPrinted$Print: PLACE PRESENTER at com.legend.testplan.JudgePlans",
            // (hook com.legend.error.ErrorRecord$Words: LAYER -- gone 2026-12-07, the one-seam goal's deletes build, item 1 (error-words-as-data): ErrorRecord.sentence() words lite's code directly and ErrorRecord.wrapped(sentence) places any code sentence in the frames and after the position, data; edge.PureMessages words legend-engine's and legend-pure's from the record's code and values; a shrink)
            "hook com.legend.result.ResultSink: LAYER",
            "hook com.legend.server.LegendHttpServer$Mount: PLACE SERVER at com.legend.server.LegendHttpServer",
            "hook com.legend.server.LegendHttpServer$Routes: PLACE SERVER at com.legend.server.LegendHttpServer",
            "hook com.legend.server.LiteV1Api$Models: PLACE DOOR_INPUT at com.legend.server.LiteV1Api",
            "hook com.legend.server.LiteV1Api$Runner: PLACE DOOR_INPUT at com.legend.server.LiteV1Api",
            "hook com.legend.server.LiteV1Planning$Runner: PLACE DOOR_INPUT at com.legend.server.LiteV1Api",
            "hook com.legend.server.MountProvider: PLACE SERVER at com.legend.server.LegendHttpServer",
            "hook com.legend.test.Audience: PLACE HARNESS at com.legend.test.PureTestRunner",
            "hook com.legend.testdatagen.TestDataPlanner$Queries: LAYER",
            "hook com.legend.testdatagen.TestDataPlanner$Views: LAYER",
            "hook com.legend.testexec.EdgeHearing: PLACE HARNESS at com.legend.testexec.BodyRun",
            "hook com.legend.testexec.EdgeRun: PLACE HARNESS at com.legend.testexec.TestRunner",
            "hook com.legend.testexecutionplan.Edge: PLACE HARNESS at com.legend.testexec.TestRunner",
            "hook com.legend.testexecutionplan.Extension: OPEN",
            "hook com.legend.testexecutionplan.ExtensionCodec: OPEN",
            "hook com.legend.testplan.UpstreamPlans: PLACE HARNESS at com.legend.testplan.SeedSqlForms",
            "place AFTER_INLINING: POINT",
            "place DOOR_INPUT: POINT",
            "place HARNESS: POINT",
            "place PRESENTER: LAYER",
            "place SERVER: POINT",
            "place TYPE_CHECKER: LAYER",
            // 2026-12-07, build G2: the user, 2026-12-07 ~10:20Z, "Okay on the 6", to the one-seam map's six questions -- ruling 1 (the
            // result writer's plumbing a product LAYER, the map's B3 and B4 sites still counted until their builds) and
            // ruling 6 (SERVER, which doors a server serves, a place: the server's three hooks moved to it from
            // DOOR_INPUT, and ruled there)
            "ruled layer com.legend.result.ResultSink",
            "ruled layer com.legend.result.ResultSink, still counted until its build: com.legend.testexec.SideShapes#host -> Batcher.end",
            "ruled layer com.legend.result.ResultSink, still counted until its build: com.legend.testexec.SideShapes#host -> Batcher.row",
            "ruled layer com.legend.result.ResultSink, still counted until its build: com.legend.testexec.SideShapes#host -> Batcher.start",
            "ruled layer com.legend.result.ResultSink, still counted until its build: com.legend.testexec.SideShapes#host -> Output.writerFor",
            "ruled layer com.legend.result.ResultSink, still counted until its build: com.legend.testexec.SideShapes$Cardinality#answers -> ResultSink.answers",
            "ruled layer com.legend.result.ResultSink, still counted until its build: com.legend.testexec.SideShapes$Cardinality#batch -> ResultSink.batch",
            "ruled layer com.legend.result.ResultSink, still counted until its build: com.legend.testexec.SideShapes$Cardinality#columns -> ResultSink.columns",
            "ruled layer com.legend.result.ResultSink, still counted until its build: com.legend.testexec.SideShapes$Cardinality#end -> ResultSink.end",
            "ruled layer com.legend.result.ResultSink, still counted until its build: com.legend.testexec.TestRunner#run -> SideShapes.host",
            "ruled layer com.legend.result.ResultSink, still counted until its build: com.legend.testexec.TestRunner$Moved#columns -> Output.writerFor",
            "ruled layer com.legend.result.ResultSink, still counted until its build: com.legend.testexec.TestRunner$Moved#columns -> ResultSink.columns",
            "ruled seam com.legend.compiler.spec.edition.EditionRows: com.legend.compiler.spec.edition.",
            "ruled seam com.legend.server.LegendHttpServer$Mount: com.legend.server.LegendHttpServer",
            "ruled seam com.legend.server.LegendHttpServer$Routes: com.legend.server.LegendHttpServer",
            "ruled seam com.legend.server.MountProvider: com.legend.server.LegendHttpServer",
            "ruled seam com.legend.test.Audience: com.legend.test.PureTestRunner");

    /** M1: every hook type. */
    static final Set<String> HOOK_TYPES = Set.of(
            // 2026-12-06: first pinned on main (e515db55), at what the guard measures there, as its report prints it;
            // the rows' history before it is the guard's branch's (claude/build-guard-f4703r, build-5.md), the
            // changes on main in docs/records/build-guard-pin-2026-12-06/BUILD.md
            "com.legend.compiler.spec.CrossTypeRule",
            // (com.legend.compiler.spec.OrderedAsserts$AtAssert: gone 2026-12-07, the one-seam goal's deletes build, item 5 (ordered-asserts-as-data): OrderedAsserts.found answers the order-dependent asserts as data (OrderedAsserts$Found); the product refuses them, the door (compat.UpstreamTestBodies) rewrites them with a generic typed-tree replace; a shrink)
            "com.legend.compiler.spec.edition.EditionRows",
            "com.legend.compiler.spec.typed.TypedJudgedAtEdge$Judgment",
            "com.legend.compiler.spec.typed.TypedPrinted$Print",
            // (com.legend.error.ErrorRecord$Words: gone 2026-12-07, the one-seam goal's deletes build, item 1 (error-words-as-data): ErrorRecord.sentence() words lite's code directly and ErrorRecord.wrapped(sentence) places any code sentence in the frames and after the position, data; edge.PureMessages words legend-engine's and legend-pure's from the record's code and values; a shrink)
            "com.legend.result.ResultSink",
            "com.legend.server.LegendHttpServer$Mount",
            "com.legend.server.LegendHttpServer$Routes",
            "com.legend.server.LiteV1Api$Models",
            "com.legend.server.LiteV1Api$Runner",
            "com.legend.server.LiteV1Planning$Runner",
            "com.legend.server.MountProvider",
            "com.legend.test.Audience",
            "com.legend.testdatagen.TestDataPlanner$Queries",
            "com.legend.testdatagen.TestDataPlanner$Views",
            "com.legend.testexec.EdgeHearing",
            "com.legend.testexec.EdgeRun",
            "com.legend.testexecutionplan.Edge",
            "com.legend.testexecutionplan.Extension",
            "com.legend.testexecutionplan.ExtensionCodec",
            "com.legend.testplan.UpstreamPlans");

    /** M2: each hook type's counts -- c(raw, method level, counted under the proposal, at a layer). */
    static final Map<String, Calls> CALLS = Map.ofEntries(
            // 2026-12-06: first pinned on main (e515db55), at what the guard measures there, as its report prints it;
            // the rows' history before it is the guard's branch's (claude/build-guard-f4703r, build-5.md), the
            // changes on main in docs/records/build-guard-pin-2026-12-06/BUILD.md
            // 43 -> 40 raw, 40 -> 37 method level and ruled, 43 -> 40 at a layer (the placement-pass build, 2026-12-07, a shrink: the placing places
            // only mark a call -- compiler.spec.Placing -- and the one placement pass after store resolution decides it)
            // 40 -> 39 raw, 37 -> 36 method level and ruled, 40 -> 39 at a layer (the placement pass's audit fixes, 2026-12-07, a shrink: one
            // cross-type rule asked once outside a store query, OutsideAStoreQuery.acrossTypesAsPure; it asked twice)
            // 39 -> 36 raw, 36 -> 13 method level and ruled, 39 -> 36 at a layer (the placement-pass build's option 2, corrected, 2026-12-07 (the user's "Okay", relayed by the orchestrator), a shrink:
            // deleted the pass's call into the rule, OutsideAStoreQuery -> CrossTypeRule.inBody, and the chains through it;
            // a door's comparison outside a store query is answered by lite's own never-equal rule, no edition read)
            Map.entry("com.legend.compiler.spec.CrossTypeRule", c(36, 13, 13, 0, 36, 0, 0)),
            // (com.legend.compiler.spec.OrderedAsserts$AtAssert, c(4, 4, 4, 0, 4, 0, 0): gone 2026-12-07, the one-seam goal's deletes build, item 5 (ordered-asserts-as-data): OrderedAsserts.found answers the order-dependent asserts as data (OrderedAsserts$Found); the product refuses them, the door (compat.UpstreamTestBodies) rewrites them with a generic typed-tree replace; a shrink)
            // 147 -> 146 (the placement-pass build, 2026-12-07, a shrink, as CrossTypeRule's above)
            // 146 -> 143 (the placement pass's audit fixes, 2026-12-07, a shrink: puresCrossTypes asked once and through crossTypes, the one
            // reader of the rows' rule; the pass decides a slice through OutsideAStoreQuery.node, not a copy of it)
            // 143 -> 140 (the placement-pass build's option 2, corrected, 2026-12-07 (the user's "Okay", relayed by the orchestrator), a shrink: EditionRules.puresCrossTypes deleted)
            Map.entry("com.legend.compiler.spec.edition.EditionRows", c(140, 140, 0, 0, 140, 0, 0)),
            Map.entry("com.legend.compiler.spec.typed.TypedJudgedAtEdge$Judgment", c(0, 0, 0, 0, 0, 0, 0)),
            Map.entry("com.legend.compiler.spec.typed.TypedPrinted$Print", c(0, 0, 0, 0, 0, 0, 0)),
            // (com.legend.error.ErrorRecord$Words, c(15, 15, 15, 0, 15, 0, 0): gone 2026-12-07, the one-seam goal's deletes build, item 1 (error-words-as-data): ErrorRecord.sentence() words lite's code directly and ErrorRecord.wrapped(sentence) places any code sentence in the frames and after the position, data; edge.PureMessages words legend-engine's and legend-pure's from the record's code and values; a shrink)
            // 44 -> 42 (2026-12-06, PlanStyle deleted, the user's "agree on b - lets delete the code"; a shrink): the
            // styled overloads of Execution#run and #runOnProjectDatabases, each a caller of the writer, deleted
            // ruled 42 -> 11 (2026-12-07, build G2, ruling 1, the user, 2026-12-07 ~10:20Z, "Okay on the 6", to the one-seam map's six questions: the
            // writer's plumbing a product LAYER, 31 sites reclassified; the 11 the map leaves to B3 and B4 still counted)
            Map.entry("com.legend.result.ResultSink", c(42, 42, 11, 0, 42, 0, 0)),
            // ruled 1 -> 0 (2026-12-07, build G2, ruling 6: SERVER a place, its one call reclassified, at the place)
            Map.entry("com.legend.server.LegendHttpServer$Mount", c(1, 1, 0, 0, 0, 1, 2)),
            // 3 -> 2 raw, method level, ruled and at its place (2026-12-07, the one-seam goal's deletes build, item 3: the
            // server's read of the rawPath flag, ModuleHandler#handle, deleted with the flag; a shrink)
            // 2 -> 1 raw, method level and at its place, ruled 2 -> 0, ways in 2 -> 0 (2026-12-07, build G2, ruling 6:
            // the module's prefix is data, the key its mount names it by -- the call asking it deleted; its answer, the
            // one call left, reclassified at the place SERVER)
            Map.entry("com.legend.server.LegendHttpServer$Routes", c(1, 1, 0, 0, 0, 1, 0)),
            Map.entry("com.legend.server.LiteV1Api$Models", c(7, 7, 7, 1, 0, 3, 3)),
            Map.entry("com.legend.server.LiteV1Api$Runner", c(0, 0, 0, 0, 0, 0, 0)),
            Map.entry("com.legend.server.LiteV1Planning$Runner", c(2, 2, 2, 1, 0, 0, 0)),
            // 3 -> 1 raw, method level and at its place, ruled 3 -> 0 (2026-12-07, build G2, ruling 6: the provider asked
            // once, engines(), for its mounts by name -- the two calls asking its name and its mount deleted; the one
            // left reclassified at the place SERVER)
            Map.entry("com.legend.server.MountProvider", c(1, 1, 0, 0, 0, 1, 0)),
            Map.entry("com.legend.test.Audience", c(4, 4, 0, 0, 0, 4, 0)),
            Map.entry("com.legend.testdatagen.TestDataPlanner$Queries", c(2, 2, 2, 0, 2, 0, 0)),
            Map.entry("com.legend.testdatagen.TestDataPlanner$Views", c(2, 2, 2, 0, 2, 0, 0)),
            Map.entry("com.legend.testexec.EdgeHearing", c(7, 7, 7, 3, 0, 2, 2)),
            Map.entry("com.legend.testexec.EdgeRun", c(4, 4, 4, 0, 0, 1, 3)),
            Map.entry("com.legend.testexecutionplan.Edge", c(14, 14, 14, 4, 0, 5, 5)),
            Map.entry("com.legend.testexecutionplan.Extension", c(0, 0, 0, 0, 0, 0, 0)),
            Map.entry("com.legend.testexecutionplan.ExtensionCodec", c(14, 14, 14, 14, 0, 0, 0)),
            Map.entry("com.legend.testplan.UpstreamPlans", c(4, 4, 4, 0, 0, 2, 2)));

    /** M2's totals: the headline, three ways, and the proposal's layer. */
    // 2026-12-04, after the guard's audit (8ccb1b2): the headline three ways, and the proposal's layer
    // 2026-12-04, the guard's second audit (fix 1, the template calls; fix 2, the ruled seams): re-read on the guard's
    // branch; raw 639 -> 821, method level 398 -> 582, counted 60 -> 136, layer 533 -> 639 by the measure's change alone
    // 2026-12-06, first pinned on main (e515db55), at what the guard measures there (BUILD.md of
    // docs/records/build-guard-pin-2026-12-06): ruled 166, raw 320, method level 317, counted 23, layer 257. A first pin
    // at the measured value is no raise; from here each pin moves up only on the user's word
    // 2026-12-06, PlanStyle deleted (the user's "agree on b - lets delete the code"; a shrink): ruled 166 -> 164, raw
    // 320 -> 318, method level 317 -> 315, layer 257 -> 255 -- ResultSink's two callers, the styled Execution overloads
    // the placement-pass build, 2026-12-07, a shrink (deleted 3, reclassified 0): ruled 166 -> 163, raw 320 -> 316, method level 317 -> 313,
    // counted 23, layer 257 -> 253 -- the five calls that decided a call by where it runs as they found it, one pass
    // the placement pass's audit fixes, 2026-12-07, a shrink (deleted 1, reclassified 0): ruled 163 -> 162, raw 316 -> 312, method level
    // 313 -> 309, layer 253 -> 249 -- the duplicated cross-type and slice decisions deleted
    // the placement-pass build's option 2, corrected, 2026-12-07 (the user's "Okay", relayed by the orchestrator), a shrink (deleted 1 call site and the
    // 23 chains through it, reclassified 0): ruled 162 -> 139, raw 312 -> 306, method level 309 -> 283, layer 249 -> 243
    // -- the pass's call into the cross-type rule and EditionRules.puresCrossTypes deleted
    // merged onto main's PlanStyle deletion (2026-12-07): main's ruled 164, raw 318, method level 315, layer 255, less this
    // build's own shrinks above (ruled -27, raw -14, method level -34, layer -14)
    // 2026-12-07, the one-seam goal's deletes build, item 1 (error-words-as-data, a shrink): ruled 164 -> 149, raw
    // 318 -> 303, method level 315 -> 300, layer 255 -> 240 -- ErrorRecord$Words's 15 calls, the type deleted
    // 2026-12-07, item 3 of the same build (server-rawpath-flag, a shrink): ruled 149 -> 148, raw 303 -> 302, method
    // level 300 -> 299 -- the server's read of Routes#rawPath, the flag deleted
    // 2026-12-07, item 5 of the same build (ordered-asserts-as-data, a shrink): ruled 148 -> 144, raw 302 -> 298,
    // method level 299 -> 295, layer 240 -> 236 -- OrderedAsserts$AtAssert's 4 calls, the type deleted
    // landing train 1 (2026-12-07): the placement-pass build and the deletes build merged onto main with the backfill
    // build; the totals measured on the merged tree, both builds' shrinks together (deleted, no rise): ruled 137 -> 117,
    // raw 304 -> 284, method level 281 -> 261, layer 241 -> 222; counted 23 unchanged
    // 2026-12-07, build G2 (rulings 1 and 6, the user, 2026-12-07 ~10:20Z, "Okay on the 6", to the one-seam map's six questions; deleted 3, reclassified
    // 34): ruled 117 -> 80, raw 284 -> 281, method level 261 -> 258 -- deleted: Routes#prefix's call, MountProvider's two
    // calls (its name and its mount, asked once now); reclassified: ResultSink's 31 plumbing sites (a LAYER), and the
    // server's three calls left (the provider, the mount, a module's answer) at the place SERVER
    static final int RULED_TOTAL = 80;
    static final int RAW_TOTAL = 281;
    static final int METHOD_TOTAL = 258;
    static final int COUNTED_TOTAL = 23;
    static final int LAYER_TOTAL = 222;

    /** M2's chain ends: every method where a wrapper's chain ends (the raw view), a label in effect. */
    static final Set<String> CHAIN_ENDS = Set.of(
            // 2026-12-06: first pinned on main (e515db55), at what the guard measures there, as its report prints it;
            // the rows' history before it is the guard's branch's (claude/build-guard-f4703r, build-5.md), the
            // changes on main in docs/records/build-guard-pin-2026-12-06/BUILD.md
            "com.legend.compiler.spec.CastChecker#check",
            "com.legend.compiler.spec.CrossTypeRule#inGenericBody",
            // (com.legend.compiler.spec.OrderedAsserts#refuse: gone 2026-12-07, the one-seam goal's deletes build, item 5 (ordered-asserts-as-data): OrderedAsserts.found answers the order-dependent asserts as data (OrderedAsserts$Found); the product refuses them, the door (compat.UpstreamTestBodies) rewrites them with a generic typed-tree replace; a shrink)
            "com.legend.compiler.spec.SpecCompiler#<init>",
            "com.legend.compiler.spec.Typer#asItsAuthors",
            "com.legend.compiler.spec.Typer#atTheCall",
            "com.legend.compiler.spec.Typer#compared",
            "com.legend.compiler.spec.Typer#inEditionOf",
            "com.legend.compiler.spec.Typer#inFunctionScope",
            "com.legend.compiler.spec.Typer#synth",
            "com.legend.compiler.spec.Typer#typeBody",
            "com.legend.compiler.spec.UserCallInliner#inlineBody",
            "com.legend.compiler.spec.UserCallInliner#inlineFrameQuery",
            "com.legend.compiler.spec.UserCallInliner#reduceVerdictSource",
            "com.legend.compiler.spec.edition.EditionRules#calledFunction",
            "com.legend.compiler.spec.edition.EditionRules#comparisonFunction",
            "com.legend.compiler.spec.edition.EditionRules#generatedTimestampText",
            "com.legend.compiler.spec.edition.EditionRules#puresOwn",
            "com.legend.compiler.spec.edition.EditionRules#traceWords",
            "com.legend.compiler.spec.edition.EditionRules#typedFunction",
            // (OutsideAStoreQuery#all: gone, the placement-pass build, 2026-12-07 -- the placing places mark a call, the one
            // placement pass decides it. OutsideAStoreQuery#node, main's row, back: the pass decides every call and slice
            // through it, the audit's fix of 2026-12-07; the build's own end, OutsideAStoreQuery#call, is private and gone.
            // OutsideAStoreQuery#node gone again, the placement-pass build's option 2, corrected, 2026-12-07 (the user's "Okay", relayed by the orchestrator): it reaches no hook)
            // (com.legend.error.ErrorRecord#sentence: gone 2026-12-07, the one-seam goal's deletes build, item 1 (error-words-as-data): ErrorRecord.sentence() words lite's code directly and ErrorRecord.wrapped(sentence) places any code sentence in the frames and after the position, data; edge.PureMessages words legend-engine's and legend-pure's from the record's code and values; a shrink)
            "com.legend.exec.ProductRun#onProjectDatabases",
            "com.legend.exec.ProductRun#run",
            "com.legend.exec.ProgramRunner$Through#answers",
            "com.legend.exec.ProgramRunner$Through#batch",
            "com.legend.exec.ProgramRunner$Through#columns",
            "com.legend.exec.ProgramRunner$Through#end",
            "com.legend.result.Batcher#end",
            "com.legend.result.Batcher#row",
            "com.legend.result.Batcher#start",
            "com.legend.server.LiteV1Api#operate",
            "com.legend.server.LiteV1Api#route",
            "com.legend.server.LiteV1Planning#queryRun",
            "com.legend.testdatagen.TestDataPlanner#plan",
            "com.legend.testdatagen.TestDataPlanner#seed",
            "com.legend.testexec.BodyRun#caughtMessage",
            "com.legend.testexec.BodyRun#judged",
            "com.legend.testexec.SideShapes#host",
            "com.legend.testexec.SideShapes$Cardinality#answers",
            "com.legend.testexec.SideShapes$Cardinality#batch",
            "com.legend.testexec.SideShapes$Cardinality#columns",
            "com.legend.testexec.SideShapes$Cardinality#end",
            "com.legend.testexec.TestRunner#run",
            "com.legend.testexec.TestRunner#runOpening",
            "com.legend.testexec.TestRunner$Moved#batch",
            "com.legend.testexec.TestRunner$Moved#columns",
            "com.legend.testexec.TestRunner$Moved#effectRan",
            "com.legend.testexec.TestRunner$Moved#end",
            "com.legend.testexec.TestRunner$Moved#seeded",
            "com.legend.testexec.TestRunner$Moved#sides",
            "com.legend.testexecutionplan.HostJson#rHost",
            "com.legend.testexecutionplan.TestPlanJson#extension",
            "com.legend.testexecutionplan.TestPlanJson#readBack",
            "com.legend.testexecutionplan.TestPlanJson#readSide",
            "com.legend.testexecutionplan.TestPlanJson#side",
            "com.legend.testexecutionplan.TestPlanJson#write",
            "com.legend.testplan.SeedSqlForms#assertForm",
            "com.legend.testplan.TestDoor#planned");

    /** M3: the ways into each POINT place under the proposal (target 1 each). */
    static final Map<String, Integer> WAYS_INTO_POINTS = Map.ofEntries(
            // 2026-12-06: first pinned on main (e515db55), at what the guard measures there, as its report prints it;
            // the rows' history before it is the guard's branch's (claude/build-guard-f4703r, build-5.md), the
            // changes on main in docs/records/build-guard-pin-2026-12-06/BUILD.md
            Map.entry("AFTER_INLINING", 0),
            // 5 -> 3 (2026-12-07, build G2, ruling 6, the user, 2026-12-07 ~10:20Z, "Okay on the 6", to the one-seam map's six questions: the server's
            // hooks left DOOR_INPUT for the place SERVER, and their two ways in with them)
            Map.entry("DOOR_INPUT", 3),
            Map.entry("HARNESS", 9),
            // new (2026-12-07, build G2, ruling 6, the same word: SERVER a place): the shipped server's two starts,
            // edge.EdgeServer#loopback and #main, the ways into it the label brought from DOOR_INPUT (no new code)
            Map.entry("SERVER", 2));

    /** M4: the "what am I" methods of the hook types, at the raw level (target: none but the edition rows' own, the
     *  ruled exception). */
    static final Set<String> FLAGS = Set.of(
            // 2026-12-06: first pinned on main (e515db55), at what the guard measures there, as its report prints it;
            // the rows' history before it is the guard's branch's (claude/build-guard-f4703r, build-5.md), the
            // changes on main in docs/records/build-guard-pin-2026-12-06/BUILD.md
            "com.legend.compiler.spec.CrossTypeRule#answersAKeptComparisonByItsTypes",
            "com.legend.compiler.spec.CrossTypeRule#readsBodies",
            "com.legend.compiler.spec.edition.EditionRows#edition",
            "com.legend.compiler.spec.edition.EditionRows#impossibleCastIsTheDatabases",
            // (com.legend.server.LegendHttpServer$Routes#rawPath: gone 2026-12-07, the one-seam goal's deletes build, item 3 (server-rawpath-flag): every module is handed the request's URI and reads the raw or the decoded path it needs, Routes#answer(method, uri, body); the flag the server branched on is deleted; a shrink)
            "com.legend.testexecutionplan.Edge#records");

    /** M4 at the method level: the flags the edge overrides or implements. */
    static final Set<String> METHOD_FLAGS = Set.of(
            // 2026-12-06: first pinned on main (e515db55), at what the guard measures there, as its report prints it;
            // the rows' history before it is the guard's branch's (claude/build-guard-f4703r, build-5.md), the
            // changes on main in docs/records/build-guard-pin-2026-12-06/BUILD.md
            "com.legend.compiler.spec.CrossTypeRule#readsBodies",
            "com.legend.compiler.spec.edition.EditionRows#edition",
            "com.legend.compiler.spec.edition.EditionRows#impossibleCastIsTheDatabases",
            // (com.legend.server.LegendHttpServer$Routes#rawPath: gone 2026-12-07, the one-seam goal's deletes build, item 3 (server-rawpath-flag): every module is handed the request's URI and reads the raw or the decoded path it needs, Routes#answer(method, uri, body); the flag the server branched on is deleted; a shrink)
            "com.legend.testexecutionplan.Edge#records");

    /** The named objects, each with its reads from another class (fix 7 of the guard's audit). */
    static final Map<String, Integer> NAMED_OBJECTS = Map.ofEntries(
            // 2026-12-06: first pinned on main (e515db55), at what the guard measures there, as its report prints it;
            // the rows' history before it is the guard's branch's (claude/build-guard-f4703r, build-5.md), the
            // changes on main in docs/records/build-guard-pin-2026-12-06/BUILD.md
            // (com.legend.compiler.spec.CrossTypeRule.AS_WRITTEN, 1: gone 2026-12-06, B1a of the one-edition program -- moved to
            // the edge as legend-engine's own rule, edge.EngineCrossTypes.RULE, its one user's; 7 -> 6 named objects)
            Map.entry("com.legend.compiler.spec.LiteCrossTypeRule.INSTANCE (com.legend.compiler.spec.LiteCrossTypeRule)", 4),
            Map.entry("com.legend.server.LiteV1Api$Models.COMPILED (com.legend.server.LiteV1Api$Models)", 1),
            Map.entry("com.legend.test.Audience.PRODUCT (com.legend.test.Audience)", 1),
            Map.entry("com.legend.testexec.NoEdgeRun.NONE (com.legend.testexec.NoEdgeRun)", 1),
            Map.entry("com.legend.testexecutionplan.NoEdge.NONE (com.legend.testexecutionplan.NoEdge)", 2),
            Map.entry("com.legend.testplan.NoUpstreamPlans.NONE (com.legend.testplan.NoUpstreamPlans)", 1));

    /** M5: the function doors, each with an edge class that fills it ("what it is <- the edge's top-level class"). */
    static final Set<String> FUNCTION_DOORS = Set.of(
            // 2026-12-06: first pinned on main (e515db55), at what the guard measures there, as its report prints it;
            // the rows' history before it is the guard's branch's (claude/build-guard-f4703r, build-5.md), the
            // changes on main in docs/records/build-guard-pin-2026-12-06/BUILD.md
            "com.legend.compiler.spec.AssertConditions.unrolledElement(com.legend.compiler.spec.SpecCompiler, java.util.List, com.legend.compiler.spec.typed.TypedLambda, com.legend.compiler.spec.typed.TypedSpec, java.util.function.BiFunction) <- com.legend.compat.SqlTextAtTheDoor",
            "com.legend.compiler.spec.typed.ExecutionContext$Reader.bind(java.util.function.UnaryOperator) <- com.legend.compat.SqlTextAtTheDoor",
            "com.legend.compiler.spec.typed.ExecutionContext$Reader.bind(java.util.function.UnaryOperator) <- com.legend.edge.RuntimeContexts",
            "com.legend.compiler.spec.typed.TypedSpec.mapChildren(java.util.function.UnaryOperator) <- com.legend.compat.UpstreamDdlTexts",
            "com.legend.compiler.spec.typed.TypedSpec.mapChildren(java.util.function.UnaryOperator) <- com.legend.compat.UpstreamTestBodies",
            "com.legend.result.ArrowWriter.<init>(java.io.OutputStream, java.util.function.Function) <- com.legend.edge.EngineAnswers",
            "com.legend.result.ArrowWriter.<init>(java.io.OutputStream, java.util.function.Function) <- com.legend.edge.HostAnswers",
            "com.legend.server.LiteV1Api$Models.with(java.lang.String, java.util.function.Function) <- com.legend.edge.ModelInput",
            "com.legend.testdatagen.TestDataPlanner.underMapping(com.legend.protocol.spec.LambdaFunction, java.lang.String, java.lang.String, java.util.function.Function) <- com.legend.edge.TestDataRoutes",
            "planner.Boundary.withModelText(java.lang.String, java.util.function.Function) <- com.legend.edge.wasm.EdgeBoundary",
            "planner.Folded.http(java.util.function.Supplier) <- com.legend.edge.wasm.EngineExports");

    /** A flag door's kind: the DETECTION is mechanical, the KIND is a reviewer's judgement in one line (below), checked
     *  mechanically where it can be, and pinned in {@link #LABELS}. */
    enum DoorKind {
        /** A value that is carried, written, bound or counted, which no product or test-runner code branches on, or a
         *  value set by no door: the program's or the request's own, the plan's own reference, a piece of a statement or
         *  a program the edge composes (a spelling written out), a counter's key, a sample bound to a parameter, and
         *  connection data, which the goal's table rules data. */
        DATA,
        /** DATA, and the code unit is the edge's alone: no class outside the edge calls it. Checked: a row of this kind
         *  whose code unit gains a caller outside the edge fails. */
        EDGE_ALONE,
        /** The code's edition, or an edition row's data, read by the type-checker's one reader: the ruled permanent
         *  exception, not a flag (AGENTS.md, the six tenets, tenet 6's "One exception, the edition", the user,
         *  2026-11-25: "Edition seems best of all options"). Checked per parameter: every boolean or enumeration of the
         *  row is {@code compiler.spec.edition.Edition} or an edition row's own type (nested in {@code EditionRows}); a
         *  flag beside the edition fails. */
        EDITION,
        /** THE PLAN'S TEST (checklist line 2 of the build plan's section 1a): "a value a door, the harness or an
         *  edition sets, directly or as data on a node or a plan record, and that product or test-runner code branches
         *  on, is a FLAG, whatever it is called." Each FLAG row's reason ends with its status: "to go: how", or "for the
         *  user: what is asked". The headline counts these, to zero. */
        FLAG
    }

    /** A flag door's kind, with its one-line reason. */
    record Kinded(DoorKind kind, String reason) {
    }

    /** M6: the flag doors, each row "(signature) <- (the edge's top-level class)" with its KIND and reason. THE ONE PLACE
     *  THIS GUARD HOLDS A LIST A PERSON KEEPS, said plainly: the rows are found from the compiled classes (a new row of any
     *  kind fails the build), but whether a value is set by a door and branched on is a judgement -- no reading of the
     *  classes can tell a literal the program wrote from a constant a door chose -- so each kind is a reviewer's, with its
     *  reason beside it, pinned in {@link #LABELS}, and checked mechanically where it can be (EDGE_ALONE, EDITION). THE
     *  FLAG COUNT'S HISTORY, all 2026-12-04: 11 at the first reading (the author's kinds); 6, then 5, after re-kinds that
     *  loosened the plan's test to "the product's own callers pass every value the edge passes" (the guard's audit, F16);
     *  8 now, by the plan's own test (the audit's fix 5): the three composer rows (the door's default layout), the two
     *  grammar rows, the harness's session policy, the test-data route's viewRoot, and the door's nonExecutable
     *  post-processor. */
    static final Map<String, Kinded> FLAG_DOORS = Map.ofEntries(
            // 2026-12-06: first pinned on main (e515db55), at what the guard measures there, as its report prints it;
            // the rows' history before it is the guard's branch's (claude/build-guard-f4703r, build-5.md), the
            // changes on main in docs/records/build-guard-pin-2026-12-06/BUILD.md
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
            // RENAMED, not added (2026-12-06, PlanStyle deleted, the user's "yes put settings on the connection"): the same
            // door, PlanStyle.dialect(DatabaseType) until then -- the connection data's dialect is the product's
            // Databases given the data's session settings; the rows 47 and the FLAG kind 8 unchanged
            Map.entry("com.legend.database.Databases.dialect(com.legend.model.ConnectionDefinition$DatabaseType, java.util.List) <- com.legend.edge.PureText",
                    new Kinded(DoorKind.DATA, "the connection's database type and its session settings: connection data, which the goal's table rules data, not a hook")),
            Map.entry("com.legend.error.ModelException.<init>(com.legend.error.LegendCompileException$Phase, java.lang.String) <- com.legend.compat.UpstreamTestBodies",
                    new Kinded(DoorKind.DATA, "the phase of an error the door raises: the record's own value, which the product spells; it branches on one phase in one place, never on the one the door passes (server.LiteV1Api#refusal reads PARSE; the door passes TYPE; the guard's second audit, 2026-12-04)")),
            Map.entry("com.legend.executionplan.DataStores.read(com.legend.executionplan.DataRef$Namespace, java.lang.String) <- com.legend.compat.CompatEdge",
                    new Kinded(DoorKind.DATA, "the namespace of the plan's own data reference, read as the plan's load read it")),
            Map.entry("com.legend.json.Json$Obj.getBoolOr(java.lang.String, boolean) <- com.legend.edge.TestDataRoutes",
                    new Kinded(DoorKind.DATA, "a field of the request, read with the JSON library's default")),
            Map.entry("com.legend.json.Json$Writer.writeBool(boolean) <- com.legend.edge.Presenter",
                    new Kinded(DoorKind.DATA, "a Boolean value the presenter writes")),
            Map.entry("com.legend.json.Json.bool(boolean) <- com.legend.edge.Presenter",
                    new Kinded(DoorKind.DATA, "a Boolean value the presenter writes")),
            Map.entry("com.legend.protocol.ModelComposer.model(com.legend.protocol.Protocol$PureModelContextData, com.legend.protocol.PureComposer$Style) <- com.legend.edge.PureV1Routes",
                    new Kinded(DoorKind.FLAG, "the layout: the request's renderStyle, or PRETTY where it names none -- legend-engine's default, the door's choice -- and the product composer lays out by it (the plan's test, checklist line 2: a value a door sets that product code branches on; the guard's audit, fix 5, 2026-12-04). Status: for the user: the default a door's own (presentation at the door), or the layout the request's own option on every door (then DATA)")),
            Map.entry("com.legend.protocol.PureComposer.lambda(com.legend.json.Json$Obj, com.legend.protocol.PureComposer$Style) <- com.legend.edge.PureV1Routes",
                    new Kinded(DoorKind.FLAG, "the layout: the request's renderStyle, or PRETTY where it names none -- legend-engine's default, the door's choice -- and the product composer lays out by it (the plan's test, checklist line 2: a value a door sets that product code branches on; the guard's audit, fix 5, 2026-12-04). Status: for the user: the default a door's own (presentation at the door), or the layout the request's own option on every door (then DATA)")),
            Map.entry("com.legend.protocol.PureComposer.lambda(java.lang.String, com.legend.protocol.PureComposer$Style) <- com.legend.edge.PureV1Routes",
                    new Kinded(DoorKind.FLAG, "the layout: the request's renderStyle, or PRETTY where it names none -- legend-engine's default, the door's choice -- and the product composer lays out by it (the plan's test, checklist line 2: a value a door sets that product code branches on; the guard's audit, fix 5, 2026-12-04). Status: for the user: the default a door's own (presentation at the door), or the layout the request's own option on every door (then DATA) (called by the edge alone)")),
            Map.entry("com.legend.sql.SqlExpr$Call.of(com.legend.sql.SqlFn, [Lcom.legend.sql.SqlExpr;) <- com.legend.edge.TestDataRoutes",
                    new Kinded(DoorKind.DATA, "an operator of the statement the edge writes")),
            Map.entry("com.legend.test.Audience.options(boolean) <- com.legend.compat.ServiceTestRunner",
                    new Kinded(DoorKind.FLAG, "the harness's session policy (FRESH_PER_TEST, or the test's effects) handed to the audience's own options; the product's audience ignores it. Status: to go: the harness's audience makes its session choice itself")),
            Map.entry("com.legend.testdatagen.TestDataPlanner.plan(com.legend.compiler.element.ModelContext, com.legend.protocol.spec.LambdaFunction, java.lang.String, java.util.List, com.legend.testdatagen.TestDataGenerator$MilestoningDates, boolean, com.legend.testdatagen.TestDataPlanner$Views, com.legend.testdatagen.TestDataPlanner$Seed, com.legend.testdatagen.LitePrinting) <- com.legend.edge.TestDataRoutes",
                    new Kinded(DoorKind.DATA, "hashStrings, the program's own argument to planTestDataGeneration, read from the request: set by the person asking, not by the door")),
            Map.entry("com.legend.testdatagen.TestDataPlanner.seed(com.legend.compiler.element.ModelContext, com.legend.protocol.spec.LambdaFunction, java.lang.String, boolean, com.legend.testdatagen.TestDataPlanner$Queries) <- com.legend.edge.TestDataRoutes",
                    new Kinded(DoorKind.FLAG, "viewRoot=true is passed by legend-engine's test-data route alone (the test runner passes false); the planner words its refusal by it. Status: to go: the route words its own refusal (the presenter), the planner refusing one way")),
            Map.entry("com.legend.testexecutionplan.TestCensus.inc(com.legend.testexecutionplan.TestCensus$Key) <- com.legend.compat.CompiledPureHostForms",
                    new Kinded(DoorKind.DATA, "a counter's key: the census counts it, nothing branches on it")),
            Map.entry("com.legend.values.PureDateLiteral$Precision.atLeast(com.legend.values.PureDateLiteral$Precision) <- com.legend.edge.Presenter",
                    new Kinded(DoorKind.DATA, "the precision compared: a computation the edge asks of a value, its answer the edge's to use")),
            Map.entry("com.legend.values.PureDateLiteral$Precision.atLeast(com.legend.values.PureDateLiteral$Precision) <- com.legend.edge.PureValueText",
                    new Kinded(DoorKind.DATA, "the precision compared: a computation the edge asks of a value, its answer the edge's to use")),
            Map.entry("record com.legend.compiler.spec.edition.EditionRows$WhenTyped.<init>(com.legend.compiler.spec.edition.EditionRows$Fact, com.legend.model.FunctionId) <- com.legend.edge.EngineEditionRows",
                    new Kinded(DoorKind.EDITION, "an edition row's own data, read by the type-checker's one reader")),
            Map.entry("record com.legend.compiler.spec.edition.EditionRows$WhenTyped.<init>(com.legend.compiler.spec.edition.EditionRows$Fact, com.legend.model.FunctionId) <- com.legend.edge.PureEditionRows",
                    new Kinded(DoorKind.EDITION, "an edition row's own data, read by the type-checker's one reader")),
            Map.entry("record com.legend.compiler.spec.edition.EditionRows$WhenTyped.<init>(com.legend.compiler.spec.edition.EditionRows$Fact, com.legend.model.FunctionId) <- com.legend.edge.UpstreamTies",
                    new Kinded(DoorKind.EDITION, "an edition row's own data, read by the type-checker's one reader")),
            Map.entry("record com.legend.compiler.spec.edition.EditionRows$WhenTyped.<init>(com.legend.compiler.spec.edition.EditionRows$Fact, com.legend.model.FunctionId, java.lang.String) <- com.legend.edge.EmptyCellTexts",
                    new Kinded(DoorKind.EDITION, "an edition row's own data, read by the type-checker's one reader")),
            Map.entry("record com.legend.compiler.spec.typed.ExecutionContext$PostProcessors.<init>(java.util.Map, boolean, boolean) <- com.legend.compat.SqlTextAtTheDoor",
                    new Kinded(DoorKind.FLAG, "the door writes nonExecutable on a program's context where the program declared none (compat.SqlTextAtTheDoor), for legend-engine's toNonExecutableSQLString (toSQLString.pure:83-86), and the planner branches on it (ProductStatements, BodyPlanner): a value a door sets that product code branches on, carried as data on a record (the plan's test, checklist line 2; the audit's F16 and fix 5, 2026-12-04, reversing the re-kind to DATA of the same day). Status: for the user: legend-engine's definition of toNonExecutableSQLString, one test")),
            Map.entry("record com.legend.compiler.spec.typed.ExecutionContext.<init>(java.util.Optional, java.util.Optional, java.util.List, java.util.Map, java.util.List, java.util.List, java.lang.String, java.lang.String, boolean, java.util.List, com.legend.compiler.spec.typed.ExecutionContext$PostProcessors, java.util.Set) <- com.legend.compat.SqlTextAtTheDoor",
                    new Kinded(DoorKind.DATA, "a copy of the program's own context, its booleans as written; the door's choice is the PostProcessors row (the guard's branch's kind for the same call, carried over: build 3, PR #148, took the context's connection fields out of its signature; first pinned on main, 2026-12-06)")),
            Map.entry("record com.legend.compiler.spec.typed.TypedCBoolean.<init>(boolean, com.legend.compiler.element.type.ExprType) <- com.legend.compat.LineageTreeLines",
                    new Kinded(DoorKind.DATA, "the lineage function's own default for an argument the program leaves out")),
            Map.entry("record com.legend.compiler.spec.typed.TypedCBoolean.<init>(boolean, com.legend.compiler.element.type.ExprType) <- com.legend.compat.SqlTextReferee",
                    new Kinded(DoorKind.DATA, "a sample value the referee's replay binds to a Boolean parameter")),
            Map.entry("record com.legend.compiler.spec.typed.TypedCBoolean.<init>(boolean, com.legend.compiler.element.type.ExprType) <- com.legend.compat.UpstreamPrints",
                    new Kinded(DoorKind.DATA, "a value the run answered, read back as a literal")),
            Map.entry("record com.legend.compiler.spec.typed.TypedCBoolean.<init>(boolean, com.legend.compiler.element.type.ExprType) <- com.legend.compat.UpstreamTestBodies",
                    new Kinded(DoorKind.DATA, "the condition the door writes for assertSize(S->at(i), 1), the literal true once the row's reach is asserted: a value of the program the door rewrites, which no product code branches on as a door's choice (piece 2A, PR #152; first pinned on main, 2026-12-06, a reviewer's kind)")),
            Map.entry("record com.legend.compiler.spec.typed.TypedCBoolean.<init>(boolean, com.legend.compiler.element.type.ExprType) <- com.legend.edge.PureCrossTypes",
                    new Kinded(DoorKind.DATA, "legend-pure's answer to a cross-type comparison the program wrote: false, as its edition defines it (the door's ruled rewrite)")),
            Map.entry("record com.legend.compiler.spec.typed.TypedCrossTypeComparison.<init>(com.legend.compiler.spec.typed.TypedSpec, com.legend.compiler.spec.typed.TypedCrossTypeComparison$Kind, java.lang.String, com.legend.compiler.element.type.Type, com.legend.compiler.element.type.Type, com.legend.protocol.SourceInfo) <- com.legend.edge.PureCrossTypes",
                    new Kinded(DoorKind.DATA, "the comparison's kind, computed by the product (EqualityClasses.heldCrossing) from the call the program wrote")),
            Map.entry("record com.legend.executionplan.ExecutionPlan$Column.<init>(java.lang.String, java.lang.String, com.legend.executionplan.ExecutionPlan$Multiplicity, java.lang.String, com.legend.sql.SqlDdl$ColumnType, com.legend.executionplan.ExecutionPlan$Precision) <- com.legend.edge.PureV1Writer",
                    new Kinded(DoorKind.DATA, "a result column's multiplicity and precision")),
            Map.entry("record com.legend.model.ConnectionDefinition.<init>(java.lang.String, java.lang.String, com.legend.model.ConnectionDefinition$DatabaseType, com.legend.model.ConnectionSpecification, com.legend.model.AuthenticationSpec) <- com.legend.compat.ServiceTestRunner",
                    new Kinded(DoorKind.DATA, "the test runtime's connection: connection data, which the goal's table rules data, not a hook")),
            Map.entry("record com.legend.protocol.spec.AppliedFunction.<init>(java.lang.String, java.util.List, java.util.List, com.legend.protocol.SourceInfo, boolean, boolean, boolean) <- com.legend.compat.UpstreamPrints",
                    new Kinded(DoorKind.DATA, "how a call of the program the door's rewrite writes is spelled (property call, grouped, infix): plainly")),
            Map.entry("record com.legend.protocol.spec.KeyExpression.<init>(com.legend.protocol.spec.ValueSpecification, boolean, boolean) <- com.legend.compat.UpstreamPrints",
                    new Kinded(DoorKind.DATA, "how a key of the program the door's rewrite writes is spelled (isAdd, isLocal): plainly")),
            Map.entry("record com.legend.sql.SqlDdl$CreateSchema.<init>(java.lang.String, boolean) <- com.legend.edge.EnginePlans",
                    new Kinded(DoorKind.DATA, "whether the schema's name is written quoted (the record's one boolean, quoted), a piece of the DDL statement the edge composes (reason corrected 2026-12-06: it is no IF NOT EXISTS)")),
            Map.entry("record com.legend.sql.SqlDdl$CreateSchema.<init>(java.lang.String, boolean) <- com.legend.edge.EngineSeedText",
                    new Kinded(DoorKind.DATA, "whether the schema's name is written quoted (the record's one boolean, quoted), a piece of the DDL statement the edge composes (reason corrected 2026-12-06: it is no IF NOT EXISTS)")),
            Map.entry("record com.legend.sql.SqlDdl$DropSchema.<init>(java.lang.String, boolean) <- com.legend.edge.EnginePlans",
                    new Kinded(DoorKind.DATA, "whether the schema's name is written quoted (the record's one boolean, quoted), a piece of the DDL statement the edge composes; EDGE_ALONE on the guard\'s branch, DATA since the test planner makes the record too (testplan.SetupTextReader, the setup-SQL build\'s part 6, 85546560, PR #153; re-kinded when first pinned on main, 2026-12-06: the kind's own check refuses EDGE_ALONE once a class outside the edge calls it)")),
            Map.entry("record com.legend.sql.SqlDdl$DropSchema.<init>(java.lang.String, boolean) <- com.legend.edge.EngineSeedText",
                    new Kinded(DoorKind.DATA, "whether the schema's name is written quoted (the record's one boolean, quoted), a piece of the DDL statement the edge composes; EDGE_ALONE on the guard\'s branch, DATA since the test planner makes the record too (testplan.SetupTextReader, the setup-SQL build\'s part 6, 85546560, PR #153; re-kinded when first pinned on main, 2026-12-06: the kind's own check refuses EDGE_ALONE once a class outside the edge calls it)")),
            Map.entry("record com.legend.sql.SqlExpr$BoolLit.<init>(boolean) <- com.legend.edge.EngineSeedText",
                    new Kinded(DoorKind.DATA, "a Boolean literal of the statement the edge writes")),
            Map.entry("record com.legend.sql.SqlExpr$Case.<init>(java.util.List, com.legend.sql.SqlExpr, com.legend.sql.SqlExpr$Reason) <- com.legend.edge.TestDataRoutes",
                    new Kinded(DoorKind.DATA, "why the CASE stands in the statement: copied, or its declared type")),
            Map.entry("record com.legend.sql.SqlExpr$Cast.<init>(com.legend.sql.SqlExpr, com.legend.sql.SqlType, com.legend.sql.SqlExpr$Reason) <- com.legend.edge.TestDataRoutes",
                    new Kinded(DoorKind.DATA, "why the cast stands in the statement: copied, or its declared type")),
            Map.entry("record com.legend.sql.SqlExpr$JsonArrayAgg$Key.<init>(com.legend.sql.SqlExpr, boolean) <- com.legend.edge.TestDataRoutes",
                    new Kinded(DoorKind.DATA, "the aggregate's own sort direction")),
            Map.entry("record com.legend.sql.SqlSelect.<init>(java.util.List, boolean, com.legend.sql.SqlSource, com.legend.sql.SqlExpr, java.util.List, com.legend.sql.SqlExpr, com.legend.sql.SqlExpr, java.util.List, java.lang.Long, java.lang.Long, java.util.List) <- com.legend.edge.TestDataRoutes",
                    new Kinded(DoorKind.DATA, "the statement's own DISTINCT")),
            Map.entry("record com.legend.testexecutionplan.PrintedAnswer$BooleanValue.<init>(java.lang.Boolean) <- com.legend.compat.PrintedSides",
                    new Kinded(DoorKind.EDGE_ALONE, "made by the edge alone (the ruled hook EdgeHearing#printed's answer, build C)")));

    /** M6's rows, every kind: the label-free number a drop of the FLAG rows is checked against. */
    static final int FLAG_DOOR_ROWS = 47;   // 2026-12-06, first pinned on main (e515db55): 47 rows, as pinned in FLAG_DOORS

    /** M6's headline: the measured rows of kind FLAG (target none). */
    // 2026-12-04, after the guard's audit (its fix 5, the plan's test): 11 first, 6 then 5 after re-kinds, 8 now
    // 2026-12-06, first pinned on main (e515db55): 8, the same eight rows
    static final int FLAG_DOORS_OF_KIND_FLAG = 8;

    /** Whether a flag-typed parameter is the edition's: {@code Edition}, or an edition row's own type. */
    static boolean editionShaped(String type) {
        return type.equals("com.legend.compiler.spec.edition.Edition")
                || type.startsWith("com.legend.compiler.spec.edition.EditionRows$");
    }

    /** What is wrong with the kinds of {@code doors}' rows, mechanically: an EDGE_ALONE row with a caller outside the
     *  edge, an EDITION row with a flag beside its edition or no edition in it. */
    static String kindProblems(Map<String, Door> doors, Map<String, Kinded> kinds) {
        StringBuilder b = new StringBuilder();
        for (Door d : doors.values()) {
            for (String row : d.rows()) {
                Kinded k = kinds.get(row);
                if (k == null) {
                    continue;
                }
                if (k.kind() == DoorKind.EDGE_ALONE && d.productCalls()) {
                    b.append("\n  KINDED EDGE_ALONE BUT CALLED OUTSIDE THE EDGE (its kind is a label: the user's word): ")
                            .append(row);
                }
                if (k.kind() == DoorKind.EDITION) {
                    if (d.taken().stream().noneMatch(OneSeamScoreboardTest::editionShaped)) {
                        b.append("\n  KINDED EDITION BUT NO EDITION IN IT (its kind is a label: the user's word): ")
                                .append(row);
                    } else if (!d.taken().stream().allMatch(OneSeamScoreboardTest::editionShaped)) {
                        b.append("\n  KINDED EDITION BUT A FLAG BESIDE THE EDITION (a FLAG, by the plan's test: the user's"
                                + " word): ").append(row);
                    }
                }
            }
        }
        return b.toString();
    }

    /** The measured rows of {@code rows} kinded FLAG by {@code kinds}. */
    static long flagKinded(Set<String> rows, Map<String, Kinded> kinds) {
        return rows.stream().filter(r -> kinds.containsKey(r) && kinds.get(r).kind() == DoorKind.FLAG).count();
    }

    /** M7: the edge-only types checked outside the edge, and the class tests ("type <- checking class (kind)"); target
     *  none. */
    static final Set<String> EDGE_ONLY_CHECKS = Set.of(
            // 2026-12-06: first pinned on main (e515db55), at what the guard measures there, as its report prints it;
            // the rows' history before it is the guard's branch's (claude/build-guard-f4703r, build-5.md), the
            // changes on main in docs/records/build-guard-pin-2026-12-06/BUILD.md
            "com.legend.compiler.spec.edition.EditionRows <- com.legend.compiler.spec.edition.EditionRules (cast)",
            "com.legend.compiler.spec.edition.EditionRows <- com.legend.compiler.spec.edition.OfTheDatabase (cast)",
            "com.legend.compiler.spec.edition.EditionRows$DatabaseRow <- com.legend.compiler.spec.edition.OfTheDatabase (cast)",
            "com.legend.compiler.spec.edition.EditionRows$WhenTyped <- com.legend.compiler.spec.edition.EditionRules (cast)",
            "com.legend.compiler.spec.typed.TypedJudgedAtEdge <- com.legend.compiler.spec.StatementEffects (instanceof)",
            "com.legend.compiler.spec.typed.TypedJudgedAtEdge <- com.legend.lowering.CollectionLanes (switch_label)",
            "com.legend.compiler.spec.typed.TypedJudgedAtEdge <- com.legend.lowering.Lowerer (instanceof)",
            "com.legend.compiler.spec.typed.TypedJudgedAtEdge <- com.legend.testplan.AssertVerdicts (instanceof)",
            "com.legend.compiler.spec.typed.TypedJudgedAtEdge <- com.legend.testplan.TestPlanner (instanceof)",
            "com.legend.compiler.spec.typed.TypedPrinted <- com.legend.compiler.spec.OrderView (instanceof)",
            "com.legend.compiler.spec.typed.TypedPrinted <- com.legend.lowering.CollectionLanes (switch_label)",
            "com.legend.compiler.spec.typed.TypedPrinted <- com.legend.lowering.Lowerer (instanceof)",
            "com.legend.compiler.spec.typed.TypedPrinted <- com.legend.testplan.HostAsserts (instanceof)",
            "com.legend.compiler.spec.typed.TypedPrinted <- com.legend.testplan.HostJudge (instanceof)",
            "com.legend.compiler.spec.typed.TypedPrinted <- com.legend.testplan.HostSides (instanceof)",
            "com.legend.compiler.spec.typed.TypedPrinted <- com.legend.testplan.JudgePlans (instanceof)",
            "com.legend.compiler.spec.typed.TypedPrinted$Print <- com.legend.testplan.JudgePlans (get_class)",
            "com.legend.server.MountProvider <- com.legend.server.LegendHttpServer (cast)",
            "com.legend.testexecutionplan.Extension <- com.legend.testexecutionplan.TestPlanJson (cast)",
            "com.legend.testexecutionplan.Extension <- com.legend.testexecutionplan.TestPlanJson (get_class)",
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
        r.append(String.format(Locale.ROOT, "%-58s %6s %6s %6s %7s %6s %6s %5s  %s%n", "hook type", "ruled", "raw",
                "method", "counted", "layer", "place", "ways", "proposal (NOT RULED)"));
        for (String hook : m.hookTypes().keySet()) {
            Calls x = m.calls().get(hook);
            r.append(String.format(Locale.ROOT, "%-58s %6d %6d %6d %7d %6d %6d %5d  %s%n", hook.replace("com.legend.", ""),
                    x.ruled(), x.raw(), x.method(), x.counted(), x.layer(), x.at(), x.ways(),
                    m.proposed().get(hook).label() + (RULED.containsKey(hook) ? "; RULED at " + RULED.get(hook) : "")));
        }
        r.append("\nWAYS INTO EACH PLACE (under the proposal; M3's open point: counted by call site, not by calling"
                + " class)\n");
        m.waysIntoPlaces().forEach((p, s) -> {
            r.append("  ").append(p).append(" (").append(Place.valueOf(p).kind).append("): ").append(s.size()).append('\n');
            s.forEach(x -> r.append("      ").append(x).append('\n'));
        });
        r.append("\nM4 FLAGS (a hook type's \"what am I\" methods; * at the method level; R the ruled exception)\n");
        Set<String> mf = m.methodFlags();
        m.flags().forEach(f -> r.append("  ").append(mf.contains(f) ? "* " : "  ").append(ruledFlag(f) ? "R " : "  ")
                .append(f).append('\n'));
        r.append("\nTHE NAMED OBJECTS (the product choosing its own hook implementation by name)\n");
        m.named().forEach((f, reads) -> {
            r.append("  ").append(f).append("   x").append(reads.size()).append('\n');
            reads.forEach(x -> r.append("      ").append(x).append('\n'));
        });
        r.append("\nM5 FUNCTION DOORS (a code unit or field of the core's or the test runner's typed as a JDK function,"
                + " filled by the edge)\n");
        doorReport(r, m.functionDoors(), Map.of());
        r.append("\nM6 FLAG DOORS (a code unit or field of the core's or the test runner's with a boolean or"
                + " enumeration, called or set by the edge), with each row's kind\n");
        doorReport(r, m.flagDoors(), FLAG_DOORS);
        r.append("\nM7 EDGE-ONLY TYPES CHECKED OUTSIDE THE EDGE, AND CLASS TESTS\n");
        m.edgeOnlyChecks().forEach(c -> r.append("  ").append(heldByEdgeOnlyData(c.type())
                ? "(a type EdgeOnlyDataTest holds) " : "").append(m.atAProposedPlace(c) ? "(at a proposed place) " : "")
                .append(c.text()).append('\n'));
        r.append("  the edge-only types (").append(m.edgeOnlyTypes().size()).append("):\n");
        m.edgeOnlyTypes().forEach((t, why) -> r.append("    ").append(t).append("  [").append(why).append("]\n"));
        r.append("\nPER HOOK TYPE\n");
        for (String hook : m.hookTypes().keySet()) {
            Proposal p = m.proposed().get(hook);
            r.append('\n').append(hook).append("  [").append(m.hookTypes().get(hook)).append("]\n    proposal (NOT RULED): ")
                    .append(p.label()).append(" -- ").append(p.why()).append("\n    the methods the edge overrides or"
                    + " implements: ").append(m.hooked().get(hook)).append('\n');
            Set<String> methodLevel = new TreeSet<>();
            m.method().get(hook).forEach(s -> methodLevel.add(s.text()));
            m.raw().get(hook).forEach(s -> r.append("    ").append(methodLevel.contains(s.text()) ? "RAW+METHOD " : "RAW        ")
                    .append(s.text()).append('\n'));
            m.atPlace().get(hook).forEach(s -> r.append("    at place   ").append(s.text()).append('\n'));
            m.waysIn().getOrDefault(hook, List.of()).forEach(s -> r.append("    way in     ").append(s.text()).append('\n'));
        }
        Map<String, Calls> calls = m.calls();
        r.append("\nTHE MEASURE, AS PINNED\n\nLABELS\n").append(asPinnedRows(labelLines(PROPOSED, FLAG_DOORS)))
                .append("\nHOOK_TYPES\n").append(asPinnedRows(m.hookTypes().keySet()))
                .append("\nCALLS\n").append(asPinnedCounts(calls))
                .append("\nCHAIN_ENDS\n").append(asPinnedRows(m.ends()))
                .append("\nTOTALS\n").append(totals(m))
                .append("\nWAYS_INTO_POINTS\n").append(asPinnedCounts(m.waysIntoPoints()))
                .append("\nFLAGS\n").append(asPinnedRows(m.flags()))
                .append("\nMETHOD_FLAGS\n").append(asPinnedRows(m.methodFlags()))
                .append("\nNAMED_OBJECTS\n").append(asPinnedCounts(m.namedCounts()))
                .append("\nFUNCTION_DOORS\n").append(asPinnedRows(m.functionDoorRows()))
                .append("\nFLAG_DOORS\n").append(flagDoorsAsPinned(m))
                .append("\nFLAG_COUNT\n    static final int FLAG_DOORS_OF_KIND_FLAG = ")
                .append(flagKinded(m.flagDoorRows(), FLAG_DOORS)).append(";\n")
                .append("\nEDGE_ONLY_CHECKS\n").append(asPinnedRows(m.edgeOnlyCheckRows()));
        write("one-seam-scoreboard.txt", r.toString());
    }

    private static String totals(Scoreboard m) {
        return "    static final int RULED_TOTAL = " + Scoreboard.total(m.ruled()) + ";\n"
                + "    static final int RAW_TOTAL = " + Scoreboard.total(m.raw()) + ";\n"
                + "    static final int METHOD_TOTAL = " + Scoreboard.total(m.method()) + ";\n"
                + "    static final int COUNTED_TOTAL = " + Scoreboard.total(m.counted()) + ";\n"
                + "    static final int LAYER_TOTAL = " + Scoreboard.total(m.layer()) + ";\n";
    }

    private static String flagDoorsAsPinned(Scoreboard m) {
        StringBuilder b = new StringBuilder();
        m.flagDoorRows().forEach(r -> b.append("            Map.entry(\"").append(r.replace("\"", "\\\""))
                .append("\",\n                    new Kinded(DoorKind.").append(FLAG_DOORS.containsKey(r)
                        ? FLAG_DOORS.get(r).kind().name() + ", \"" + FLAG_DOORS.get(r).reason().replace("\"", "\\\"")
                        + "\"))" : "FLAG, \"NEW: its kind and reason, a reviewer's\"))").append(",\n"));
        return b.toString();
    }

    private static void write(String name, String text) {
        System.out.println(text);
        String dir = System.getenv("TEST_UNDECLARED_OUTPUTS_DIR");
        if (dir != null) {
            try {
                Files.writeString(Path.of(dir, name), text);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    private static void doorReport(StringBuilder r, Map<String, Door> doors, Map<String, Kinded> kinds) {
        doors.values().forEach(d -> {
            r.append("  ").append(d.what()).append("   x").append(d.edgeSites().size())
                    .append(d.productCalls() ? "   (a product caller too)" : "   (the edge's alone)").append('\n');
            d.rows().forEach(row -> {
                if (kinds.containsKey(row)) {
                    r.append("      KIND ").append(kinds.get(row).kind()).append(" <- ")
                            .append(row.substring(row.lastIndexOf(" <- ") + 4)).append(": ")
                            .append(kinds.get(row).reason()).append('\n');
                }
            });
            d.edgeSites().forEach(s -> r.append("      ").append(s).append('\n'));
        });
    }

    /** THE LABELS move only on the user's word: each hook type's proposal, each place's kind, each flag door's kind.
     *  Every hook type has a proposal (an OPEN row at least), and a proposal names a hook type. */
    @Test
    void labels_moveOnlyOnTheUsersWord() {
        Scoreboard m = measured();
        StringBuilder b = new StringBuilder(labelMoves(LABELS, labelLines(PROPOSED, FLAG_DOORS),
                m.hookTypes().keySet()));
        m.hookTypes().keySet().stream().filter(h -> !PROPOSED.containsKey(h)).forEach(h -> b.append("\n  A HOOK TYPE"
                + " WITH NO PROPOSAL (give it an OPEN row: a label, the user's word): ").append(h));
        PROPOSED.keySet().stream().filter(h -> !m.hookTypes().containsKey(h)).sorted().forEach(h -> b.append("\n  A"
                + " PROPOSAL FOR A TYPE THAT IS NO HOOK (take its row out, with a dated note): ").append(h));
        check("THE LABELS", b.toString(), asPinnedRows(labelLines(PROPOSED, FLAG_DOORS)));
    }

    /** M1: the hook types are the pinned ones; a new hook type is refused. */
    @Test
    void m1_theHookTypesAreThePinnedOnes() {
        Scoreboard m = measured();
        StringBuilder b = new StringBuilder();
        m.hookTypes().keySet().stream().filter(h -> !HOOK_TYPES.contains(h)).forEach(h -> b.append("\n  NEW HOOK TYPE"
                + " (refused: a glorified if, the user, 2026-12-03): ").append(h).append(" [")
                .append(m.hookTypes().get(h)).append(']'));
        HOOK_TYPES.stream().filter(h -> !m.hookTypes().containsKey(h)).sorted().forEach(h -> b.append("\n  GONE (take"
                + " its row out in this change, with a dated note): ").append(h));
        check("M1, the hook types", b.toString(), asPinnedRows(m.hookTypes().keySet()));
    }

    /** M2: each hook type's calls, three ways, and the totals, are the pinned ones. */
    @Test
    void m2_theCallsIntoEachHookAreThePinnedOnes() {
        Scoreboard m = measured();
        boolean moved = labelsMoved();
        int raw = Scoreboard.total(m.raw());
        int counted = Scoreboard.total(m.counted());
        int layer = Scoreboard.total(m.layer());
        // a drop of the proposal's totals is checked against the label-free numbers, as each hook type's is
        int rawDrop = Math.max(0, RAW_TOTAL - raw);
        int intoPlaces = Math.max(0, m.calls().values().stream().mapToInt(Calls::at).sum() - CALLS.values().stream()
                .mapToInt(Calls::at).sum()) + Math.max(0, m.calls().values().stream().mapToInt(Calls::ways).sum()
                - CALLS.values().stream().mapToInt(Calls::ways).sum());
        String moves = callMoves(CALLS, m.calls(), moved)
                + totalMove("THE RULED SEAMS' TOTAL", RULED_TOTAL, Scoreboard.total(m.ruled()), false)
                + totalMove("THE RAW TOTAL", RAW_TOTAL, raw, false)
                + totalMove("THE METHOD-LEVEL TOTAL", METHOD_TOTAL, Scoreboard.total(m.method()), false)
                + totalMove("THE PROPOSAL'S COUNTED TOTAL", COUNTED_TOTAL, counted, moved
                        || COUNTED_TOTAL - counted > rawDrop + intoPlaces)
                + totalMove("THE PROPOSAL'S LAYER TOTAL", LAYER_TOTAL, layer, moved || LAYER_TOTAL - layer > rawDrop);
        check("M2, the calls into each hook", moves, asPinnedCounts(m.calls()) + totals(m));
    }

    /** M2's chain ends, a LABEL in effect (the guard's second audit, fix 5): where a wrapper's chain ends is decided by
     *  a return type (a method answering a hook, a part of one, a boolean or an enumeration hands it on; one answering
     *  anything else ends the chain), so a session could move calls across the cut by changing a return type -- a
     *  boolean made a one-field record -- the decision unchanged. Every method where a chain ends is pinned: a new one
     *  is refused, the user's word; one that went is pinned down. */
    @Test
    void m2_theChainEndsAreThePinnedOnes() {
        Scoreboard m = measured();
        StringBuilder b = new StringBuilder();
        m.ends().stream().filter(e -> !CHAIN_ENDS.contains(e)).forEach(e -> b.append("\n  A CHAIN ENDS AT A NEW METHOD"
                + " (refused: where a chain ends is decided by a return type; a new end is the user's word): ").append(e));
        CHAIN_ENDS.stream().filter(e -> !m.ends().contains(e)).sorted().forEach(e -> b.append("\n  GONE (pin it down:"
                + " take its row out in this change, with a dated note naming the step): ").append(e));
        check("M2's chain ends", b.toString(), asPinnedRows(m.ends()));
    }

    /** M3: the ways into each POINT place are the pinned ones (target one each); a layer's are reported. */
    @Test
    void m3_theWaysIntoEachPointAreThePinnedOnes() {
        Scoreboard m = measured();
        // a drop of a point's ways in is pinned down only as far as the raw total fell (a way in is a raw caller of
        // the place's own methods): more is a label's drop (the guard's second audit, fix 3)
        int rawDrop = Math.max(0, RAW_TOTAL - Scoreboard.total(m.raw()));
        check("M3, the ways into each point", countMoves(WAYS_INTO_POINTS, m.waysIntoPoints(), m.waysIntoPlaces(), true,
                labelsMoved(), rawDrop), asPinnedCounts(m.waysIntoPoints()));
    }

    /** M4: the flags, at the raw and the method level, are the pinned ones. */
    @Test
    void m4_theFlagsAreThePinnedOnes() {
        Scoreboard m = measured();
        check("M4, the flags", rowMoves(FLAGS, m.flags()) + rowMoves(METHOD_FLAGS, m.methodFlags()),
                asPinnedRows(m.flags()) + "\n  at the method level:\n" + asPinnedRows(m.methodFlags()));
    }

    /** The named objects and their reads are the pinned ones. */
    @Test
    void theNamedObjectsAreThePinnedOnes() {
        Scoreboard m = measured();
        check("the named objects", countMoves(NAMED_OBJECTS, m.namedCounts(), m.named(), false, false),
                asPinnedCounts(m.namedCounts()));
    }

    /** M5: the function doors and the edge classes that fill them are the pinned ones. */
    @Test
    void m5_theFunctionDoorsAreThePinnedOnes() {
        Scoreboard m = measured();
        check("M5, the function doors", rowMoves(FUNCTION_DOORS, m.functionDoorRows()),
                asPinnedRows(m.functionDoorRows()));
    }

    /** M6: the flag doors are the pinned rows, each with its kind, the kinds checked where they can be; the measured
     *  rows of kind FLAG are counted. */
    @Test
    void m6_theFlagDoorsAreThePinnedOnes() {
        Scoreboard m = measured();
        long flags = flagKinded(m.flagDoorRows(), FLAG_DOORS);
        // a drop of the FLAG rows is pinned down only as far as the rows the code removed (any kind): a re-kind is a
        // label's drop (the guard's second audit, fix 3)
        int rowsGone = Math.max(0, FLAG_DOOR_ROWS - m.flagDoorRows().size());
        String moves = rowMoves(FLAG_DOORS.keySet(), m.flagDoorRows()) + kindProblems(m.flagDoors(), FLAG_DOORS)
                + totalMove("THE FLAG DOORS' ROWS", FLAG_DOOR_ROWS, m.flagDoorRows().size(), false)
                + totalMove("THE ROWS OF KIND FLAG", FLAG_DOORS_OF_KIND_FLAG, (int) flags, labelsMoved()
                        || FLAG_DOORS_OF_KIND_FLAG - flags > rowsGone);
        check("M6, the flag doors", moves, flagDoorsAsPinned(m));
    }

    /** M7: the edge-only types checked outside the edge, and the class tests, are the pinned ones (the goal: none). */
    @Test
    void m7_theEdgeOnlyTypesCheckedOutsideTheEdgeAreThePinnedOnes() {
        Scoreboard m = measured();
        check("M7, the edge-only types checked outside the edge", rowMoves(EDGE_ONLY_CHECKS, m.edgeOnlyCheckRows()),
                asPinnedRows(m.edgeOnlyCheckRows()));
    }

    /** THE DOORS' CHOICES OF WRITER, MEASURED (build G2, 2026-12-07): every class of ours that makes an
     *  {@code Output} -- the result library's form for "this answer is written by that writer" -- with how many places
     *  in it make one. What it counts: constructor calls to {@code com.legend.result.Output}'s variants, per top-level
     *  class. What it does not see: a writer chosen with no {@code Output} (the host halves, {@code edge.HostAnswers},
     *  which hand a receiver to the host's run directly), and a choice made through a helper that makes the
     *  {@code Output} for its caller (one place here, however many callers choose). So it is a floor of the choices, not
     *  the one decision per door.
     *  NOT DONE (the user's ruling 1 of 2026-12-07, "Okay on the 6", asked that each door's CHOICE of writer become ONE
     *  presenter decision per door): legend-engine's door still chooses in four places, three routes of
     *  {@code edge.PureV1Routes} (a lifted print's rows, the execute answer, the Arrow answer) and one of
     *  {@code edge.TestDataRoutes} (a generator's one text), plus the host halves; making that one decision is a
     *  redesign of the door's request path (the routes stop choosing; the door presents once after the run), the next
     *  build's. Until then this pins what is true: a new class or a further place is refused (the user's word), one that
     *  went is pinned down with a dated note. */
    static Map<String, Integer> writerChoices(JavaClasses classes) {
        Map<String, Integer> out = new TreeMap<>();
        for (JavaClass c : classes) {
            if (!ours(c.getName())) {
                continue;
            }
            c.getConstructorCallsFromSelf().stream()
                    .filter(call -> call.getTargetOwner().getName().startsWith("com.legend.result.Output$"))
                    .forEach(call -> out.merge(top(c.getName()), 1, Integer::sum));
        }
        return out;
    }

    // 2026-12-07, first pinned (build G2, at the true per-class numbers after the landing audit's B1: a helper that made
    // the Output for four routes was reverted, as it only wrapped the choice)
    static final Map<String, Integer> WRITER_CHOICES = Map.of(
            "com.legend.compat.ServiceTestRunner", 1,
            "com.legend.edge.PureV1Routes", 3,
            "com.legend.edge.TestDataRoutes", 1,
            "com.legend.server.LiteV1Planning", 1);

    @Test
    void theDoorsChoicesOfWriterAreThePinnedOnes() {
        Map<String, Integer> now = writerChoices(OneEditionFinishLineTest.imported());
        check("the doors' choices of writer", countMoves(WRITER_CHOICES, now, Map.of(), false, false),
                asPinnedCounts(now));
    }

    /** The writer choices' bite: a class pinned at one choice that makes a second is refused. */
    @Test
    void theWriterChoicesBite() {
        Map<String, Integer> now = writerChoices(
                new ClassFileImporter().importClasses(com.legend.compat.PlantedWriterChoices.class));
        String moves = countMoves(Map.of("com.legend.compat.PlantedWriterChoices", 1), now, Map.of(), false, false);
        if (!moves.contains("UP 1 -> 2")) {
            throw new AssertionError("the writer choices' bite did not bite: " + now + moves);
        }
    }

    /** A ruled layer's still-counted sites each name a site the measure finds (a stale row is pinned down). */
    @Test
    void theRuledLayersStillCountedSitesAreFound() {
        Scoreboard m = measured();
        StringBuilder b = new StringBuilder();
        RULED_LAYERS.forEach((h, toGo) -> {
            Set<String> found = new TreeSet<>();
            m.method().getOrDefault(h, List.of()).forEach(x -> found.add(layerKey(x)));
            toGo.stream().filter(k -> !found.contains(k)).sorted().forEach(k -> b.append("\n  GONE (take its row out,"
                    + " with a dated note naming the build that deleted it): ").append(h).append(": ").append(k));
        });
        check("the ruled layers' still-counted sites", b.toString(), "");
    }

    /** THE FINISH TABLE (report only): every hook type with its three counts and its PROPOSED label, and the bottom
     *  line three ways. */
    @Test
    void theFinishTableReportsTheProposal() {
        Scoreboard m = measured();
        StringBuilder t = new StringBuilder("THE FINISH TABLE (every label PROPOSED, NOT RULED)\n\n");
        t.append(String.format(Locale.ROOT, "%-50s %-6s %-14s %5s %5s %6s %7s %5s %5s  %s%n", "hook type", "fate",
                "place", "ruled", "raw", "method", "counted", "layer", "at", "the one class / why"));
        int toGo = 0;
        for (String hook : m.hookTypes().keySet()) {
            Proposal p = m.proposed().get(hook);
            Calls x = m.calls().get(hook);
            if (p.fate() == Fate.TO_GO) {
                toGo += x.counted();
            }
            t.append(String.format(Locale.ROOT, "%-50s %-6s %-14s %5d %5d %6d %7d %5d %5d  %s%n",
                    hook.replace("com.legend.", ""), p.fate(), p.placed() == null ? "-" : p.placed().place().name(),
                    x.ruled(), x.raw(), x.method(), x.counted(), x.layer(), x.at(), (p.placed() == null ? ""
                            : p.placed().placeClass().replace("com.legend.", "") + ": ") + p.why()));
            if (p.fate() != Fate.LAYER && x.counted() > 0 && x.counted() <= 12) {
                m.counted().get(hook).forEach(s -> t.append("        remains  ").append(s.text()).append('\n'));
            }
        }
        t.append("\nTHE BOTTOM LINE, four ways:\n")
                .append("  (iv)  the ruled seams alone, method level ").append(Scoreboard.total(m.ruled()))
                .append(" (").append(m.ruledWithCrossType()).append(" with CrossTypeRule in the edition's seam)\n")
                .append("  (i)   raw ").append(Scoreboard.total(m.raw())).append('\n')
                .append("  (ii)  method level ").append(Scoreboard.total(m.method())).append('\n')
                .append("  (iii) under the proposal: counted ").append(Scoreboard.total(m.counted())).append(" (of them TO GO ")
                .append(toGo).append(", counted until their builds land); reported at a LAYER ")
                .append(Scoreboard.total(m.layer())).append("; at a place ").append(Scoreboard.total(m.atPlace()))
                .append('\n');
        t.append("  ways into each point under the proposal (M3's open point: counted by call site, not by calling"
                + " class):");
        m.waysIntoPoints().forEach((pl, n) -> t.append(' ').append(pl).append(' ').append(n).append(" -> 1;"));
        t.append('\n');
        write("one-seam-finish-table.txt", t.toString());
        assertFalse(m.hookTypes().isEmpty(), "the finish table found no hook type");
    }

    // ---- the bites: each measure fails on a planted violation (the planted seam, its edge and an outsider, test classes
    // planted for this alone: testplan.PlantedScoreboardSeam, compat.PlantedScoreboardEdge, testexec.PlantedScoreboardOutsider)

    static final String SEAM = "com.legend.testplan.PlantedScoreboardSeam";
    static final String HOOK = SEAM + "$Hook";
    static final String STEP = SEAM + "$Step";
    static final String WRITER = SEAM + "$Writer";
    static final String EDGE = "com.legend.compat.PlantedScoreboardEdge";
    static final String OUTSIDER = "com.legend.testexec.PlantedScoreboardOutsider";

    /** The planted hook's proposal: placed at the planted step, a POINT. */
    static final Map<String, Proposal> PLANTED_PROPOSED = Map.of(HOOK, place(Place.AFTER_INLINING, STEP, "planted"));

    /** The scoreboard of the planted classes alone. */
    static Scoreboard planted() {
        Class<?>[] planted = {com.legend.testplan.PlantedScoreboardSeam.class,
                com.legend.testplan.PlantedScoreboardSeam.Hook.class,
                com.legend.testplan.PlantedScoreboardSeam.SubHook.class,
                com.legend.testplan.PlantedScoreboardSeam.Product.class,
                com.legend.testplan.PlantedScoreboardSeam.Gate.class,
                com.legend.testplan.PlantedScoreboardSeam.Relay.class,
                com.legend.testplan.PlantedScoreboardGate.class,
                com.legend.testplan.PlantedScoreboardSeam.Holder.class,
                com.legend.testplan.PlantedScoreboardSeam.Writer.class,
                com.legend.testplan.PlantedScoreboardSeam.Step.class,
                com.legend.testplan.PlantedScoreboardSeam.FunctionDoor.class,
                com.legend.testplan.PlantedScoreboardSeam.FunctionDoor.Carried.class,
                com.legend.testplan.PlantedScoreboardSeam.FlagDoor.class,
                com.legend.testplan.PlantedScoreboardSeam.FlagDoor.Mode.class,
                com.legend.testplan.PlantedScoreboardSeam.FlagDoor.Carried.class,
                com.legend.testplan.PlantedScoreboardSeam.EdgeOnly.class,
                com.legend.testplan.PlantedScoreboardSeam.EdgeOnly.Made.class,
                com.legend.compat.PlantedScoreboardEdge.class, com.legend.compat.PlantedScoreboardEdge.Writer.class,
                com.legend.testexec.PlantedScoreboardOutsider.class};
        Map<String, ConstantPools.Pool> pools = new TreeMap<>();
        List<TypeCheckSites.Check> checks = new ArrayList<>();
        for (Class<?> c : planted) {
            byte[] bytes = ConstantPools.bytesOf(c);
            pools.put(c.getName(), ConstantPools.pool(bytes));
            checks.addAll(TypeCheckSites.of(bytes));
        }
        return measure(new ClassFileImporter().importClasses(planted), pools, checks, PLANTED_PROPOSED);
    }

    /** A site as "caller class#method -> target", a method reference marked with "&". */
    static List<String> pairs(List<Site> sites) {
        return sites.stream().map(s -> s.callerClass() + "#" + s.caller() + " -> " + s.target()
                + (s.reference() ? " &" : "")).sorted().toList();
    }

    /** M1 and M2 bite: the planted hook is found; every call into it outside the edge is counted, raw -- a direct call,
     *  a method reference, a product decorator's calls of the hook it holds and the call through the sub-interface that
     *  reaches the decorator by dispatch, a static wrapper's caller (the wrapper reaching the hook through a private
     *  helper), its forwarder's caller in another top-level class and that one's caller, an instance wrapper's caller,
     *  and the place's callers; under the proposal the place's own call is at the place and its callers are ways
     *  in; against a pin of none, UP. */
    @Test
    void m2_bitesEveryWayACallReachesAHook() {
        Scoreboard m = planted();
        assertEquals(Set.of(HOOK, WRITER), m.hookTypes().keySet(), "the planted hooks unseen");
        String s = "PlantedScoreboardSeam$";
        String gate = "com.legend.testplan.PlantedScoreboardGate";
        List<String> wrapped = List.of(
                gate + "#isTheEdges -> " + s + "Gate.isTheEdges",
                gate + "#relay -> " + s + "Holder.act",
                OUTSIDER + "#through -> " + s + "Gate.isTheEdges",
                OUTSIDER + "#through -> PlantedScoreboardGate.isTheEdges",
                OUTSIDER + "#through -> " + s + "Holder.act",
                OUTSIDER + "#through -> " + s + "Hook.act");
        List<String> direct = List.of(
                SEAM + "$Gate#answer -> " + s + "Hook.isTheEdges",
                SEAM + "$Holder#act -> " + s + "Hook.act",
                SEAM + "$Relay#act -> " + s + "Hook.act",
                SEAM + "$Relay#isTheEdges -> " + s + "Hook.isTheEdges",
                OUTSIDER + "#once -> " + s + "Hook.act",
                OUTSIDER + "#through -> " + s + "Hook.act &");
        List<String> atTheStep = List.of(SEAM + "$Step#<init> -> " + s + "Hook.act", SEAM + "$Step#step -> " + s
                + "Hook.act");
        List<String> intoTheStep = List.of(OUTSIDER + "#again -> " + s + "Step.step",
                OUTSIDER + "#make -> " + s + "Step.<init>", OUTSIDER + "#once -> " + s + "Step.step");
        List<String> raw = new ArrayList<>(wrapped);
        raw.addAll(direct);
        raw.addAll(atTheStep);
        raw.addAll(intoTheStep);
        assertEquals(raw.stream().sorted().toList(), pairs(m.raw().get(HOOK)), "the raw calls into the hook miscounted");
        assertFalse(pairs(m.raw().get(HOOK)).stream().anyMatch(x -> x.startsWith(OUTSIDER + "#stop")),
                "the chain did not stop at the holder, which answers nothing");
        assertEquals(pairs(m.raw().get(HOOK)), pairs(m.method().get(HOOK)), "the edge implements every method of it");
        List<String> under = new ArrayList<>(wrapped);
        under.addAll(direct);
        assertEquals(under.stream().sorted().toList(), pairs(m.counted().get(HOOK)),
                "the calls from outside the place miscounted");
        assertEquals(atTheStep, pairs(m.atPlace().get(HOOK)).stream().sorted().toList(),
                "the calls at the place miscounted");
        assertEquals(Set.of(SEAM + "$Holder#act", SEAM + "$Relay#act", SEAM + "$Step#<init>", SEAM + "$Step#step",
                SEAM + "$Writer#render"), m.ends(), "the chain ends miscounted");
        assertTrue(callMoves(Map.of(HOOK, c(0, 0, 0, 0, 0, 2, 4)), Map.of(HOOK, m.calls().get(HOOK)), false)
                .contains("UP 0 -> 17 raw"), "a call into a hook above its pin passed");
    }

    /** M1 and M2 bite at the method level: the concrete writer the edge subclasses is a hook type, its hook the one
     *  method the edge overrides; a call of a method the edge does not override counts raw, not at the method level, and
     *  the writer calling itself counts nowhere. */
    @Test
    void m2_bitesTheConcreteSuperclassAtTheMethodLevel() {
        Scoreboard m = planted();
        assertTrue(m.hookTypes().get(WRITER).contains("concrete"), "the concrete superclass path unseen");
        assertEquals(Set.of("raw(java.lang.String)"), m.hooked().get(WRITER), "the overridden method miscounted");
        String s = "PlantedScoreboardSeam$";
        List<String> calls = List.of(OUTSIDER + "#through -> " + s + "Writer.raw", OUTSIDER + "#through -> " + s
                + "Writer.render", SEAM + "$Writer#render -> " + s + "Writer.raw");
        assertEquals(calls, pairs(m.raw().get(WRITER)), "the raw calls into the writer miscounted");
        assertEquals(calls, pairs(m.method().get(WRITER)), "the method level missed the writer's own call of the method"
                + " the edge overrides (a template method: the override runs there), or its caller");
    }

    /** THE LABELS bite: a label that moves is refused, and a drop of the proposal's count the raw count does not match is
     *  refused even with the labels' pin moved beside it. */
    @Test
    void labels_biteAMoveAndADropByALabel() {
        Map<String, Proposal> moved = Map.of(HOOK, layer("planted: a session's edit"));
        String moves = labelMoves(labelLines(PLANTED_PROPOSED, Map.of()), labelLines(moved, Map.of()), Set.of(HOOK));
        assertTrue(moves.contains("A LABEL MOVED IN (refused") && moves.contains("A LABEL MOVED OUT (refused"),
                "a label's move passed: " + moves);
        assertTrue(labelMoves(labelLines(PLANTED_PROPOSED, Map.of()), labelLines(Map.of(), Map.of()), Set.of())
                .contains("GONE WITH ITS HOOK TYPE (take the line out"), "a deleted hook type's label refused");
        assertTrue(callMoves(Map.of(HOOK, c(14, 14, 14, 11, 0, 1, 2)), Map.of(HOOK, c(14, 14, 14, 0, 11, 1, 2)), false)
                .contains("DOWN 11 -> 0 counted under the proposal (refused: the raw count fell 0 and 0 moved into the"
                        + " place: a label's drop"), "a drop by a label passed");
        assertTrue(callMoves(Map.of(HOOK, c(14, 14, 14, 11, 0, 1, 2)), Map.of(HOOK, c(13, 13, 13, 0, 0, 11, 3)), false)
                .contains("DOWN 11 -> 0 counted under the proposal (pin it down"), "a real consolidation into the place"
                + " (eleven calls moved in, one way in more, the raw count down one) was refused");
        assertTrue(callMoves(Map.of(HOOK, c(14, 14, 14, 11, 0, 1, 2)), Map.of(HOOK, c(3, 3, 3, 0, 0, 1, 2)), false)
                .contains("DOWN 11 -> 0 counted under the proposal (pin it down"), "a drop the code made was refused");
        assertTrue(countMoves(Map.of("x", 2), Map.of("x", 1), Map.of(), true, true).contains("refused: the labels moved"),
                "a drop the moved labels decide passed");
        assertTrue(countMoves(Map.of("x", 3), Map.of("x", 1), Map.of(), true, false, 1).contains("a label's drop"),
                "a drop of a point's ways in that the raw count does not match passed");
        assertTrue(countMoves(Map.of("x", 3), Map.of("x", 1), Map.of(), true, false, 2).contains("pin it down"),
                "a drop of a point's ways in the raw count matches was refused");
        // a flag door's kind is a label: a re-kind is refused both ways
        String row = SEAM + "$FlagDoor.take(boolean, " + SEAM + "$FlagDoor$Mode) <- " + EDGE;
        String kinds = labelMoves(labelLines(PLANTED_PROPOSED, Map.of(row, new Kinded(DoorKind.FLAG, "planted"))),
                labelLines(PLANTED_PROPOSED, Map.of(row, new Kinded(DoorKind.DATA, "planted"))), Set.of(HOOK));
        assertTrue(kinds.contains("A LABEL MOVED OUT (refused") && kinds.contains("flag door " + row + ": FLAG")
                && kinds.contains("A LABEL MOVED IN (refused") && kinds.contains("flag doors of kind DATA: 1"),
                "a flag door re-kinded passed: " + kinds);
    }

    /** M3 bites: four ways into the planted point -- the outsider's two calls of its step, the outsider's call of its
     *  constructor, and the edge's call -- against a pin of one read UP. */
    @Test
    void m3_bitesASecondWayIntoAPoint() {
        Scoreboard m = planted();
        assertEquals(Map.of("AFTER_INLINING", 4, "DOOR_INPUT", 0, "HARNESS", 0, "SERVER", 0), m.waysIntoPoints(),
                "the ways into the planted point miscounted");
        String s = "PlantedScoreboardSeam$";
        assertEquals(List.of(EDGE + "#enter -> " + s + "Step.step", OUTSIDER + "#again -> " + s + "Step.step",
                OUTSIDER + "#make -> " + s + "Step.<init>", OUTSIDER + "#once -> " + s + "Step.step"),
                pairs(m.waysIn().get(HOOK)), "a constructor's way in, or the edge's, unseen");
        assertTrue(countMoves(Map.of("AFTER_INLINING", 1, "DOOR_INPUT", 0, "HARNESS", 0, "SERVER", 0), m.waysIntoPoints(), Map.of(),
                true, false).contains("UP 1 -> 4"), "a second way into a point passed");
    }

    /** M4 bites: the planted hook's "what am I" method is a flag at both levels; the writer's capability question, which
     *  the edge never overrides, at the raw level alone; a new one is refused. */
    @Test
    void m4_bitesAWhatAmIMethod() {
        Scoreboard m = planted();
        assertEquals(Set.of(HOOK + "#isTheEdges", WRITER + "#quick"), m.flags(), "the planted flags unseen");
        assertEquals(Set.of(HOOK + "#isTheEdges"), m.methodFlags(), "the method-level flags miscounted");
        assertTrue(rowMoves(Set.of(), m.flags()).contains("NEW"), "a new flag passed");
    }

    /** The named objects bite: the product's do-nothing object of the hook, read by name from another class. */
    @Test
    void namedObjects_biteAProductObjectChosenByName() {
        Scoreboard m = planted();
        assertEquals(Set.of(SEAM + ".NONE (" + HOOK + ")"), m.named().keySet(), "the named object unseen");
        assertEquals(1, m.named().get(SEAM + ".NONE (" + HOOK + ")").size(), "its read miscounted");
        assertTrue(countMoves(Map.of(), m.namedCounts(), Map.of(), false, false).contains("NEW"),
                "a new named object passed");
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

    /** M6 bites: a boolean and an enumeration the edge hands over, a record's Boolean component it sets, and the edition
     *  handed over with a flag beside it; each kind check: EDGE_ALONE with a caller outside the edge, EDITION with a flag
     *  beside the edition and with none, and the rows of kind FLAG going up. */
    @Test
    void m6_bitesAFlagTheEdgeHandsOverAndEachKindCheck() {
        Scoreboard m = planted();
        String take = SEAM + "$FlagDoor.take(boolean, " + SEAM + "$FlagDoor$Mode) <- " + EDGE;
        String typed = SEAM + "$FlagDoor.typed(com.legend.compiler.spec.edition.Edition, boolean) <- " + EDGE;
        assertEquals(Set.of(take, typed, "record " + SEAM + "$FlagDoor$Carried.<init>(java.lang.Boolean) <- " + EDGE),
                m.flagDoorRows(), "the planted flag doors miscounted");
        assertTrue(rowMoves(Set.of(), m.flagDoorRows()).contains("NEW"), "a new flag door passed");
        assertTrue(kindProblems(m.flagDoors(), Map.of(take, new Kinded(DoorKind.EDGE_ALONE, "planted")))
                .contains("KINDED EDGE_ALONE BUT CALLED OUTSIDE THE EDGE"), "EDGE_ALONE with a product caller passed");
        assertTrue(kindProblems(m.flagDoors(), Map.of(typed, new Kinded(DoorKind.EDITION, "planted")))
                .contains("A FLAG BESIDE THE EDITION"), "a flag beside the edition passed");
        assertTrue(kindProblems(m.flagDoors(), Map.of(take, new Kinded(DoorKind.EDITION, "planted")))
                .contains("NO EDITION IN IT"), "EDITION with no edition passed");
        long flags = flagKinded(m.flagDoorRows(), Map.of(take, new Kinded(DoorKind.FLAG, "planted")));
        assertTrue(totalMove("THE ROWS OF KIND FLAG", 0, (int) flags, false).contains("0 -> 1 (refused"),
                "a FLAG row more passed");
    }

    /** M7 bites: the edge-only type's variant tested by an instanceof, the type by a pattern switch's label and by a
     *  standalone cast, the hook's class tested, the product's object of it compared by identity, and its class literal
     *  compared, outside the edge. */
    @Test
    void m7_bitesAnEdgeOnlyTypeCheckedAndAClassTestedOutsideTheEdge() {
        Scoreboard m = planted();
        assertTrue(m.edgeOnlyTypes().containsKey(SEAM + "$EdgeOnly")
                && m.edgeOnlyTypes().containsKey(SEAM + "$EdgeOnly$Made"), "the planted edge-only types unseen: "
                + m.edgeOnlyTypes());
        assertEquals(Set.of(SEAM + "$EdgeOnly$Made <- " + OUTSIDER + " (instanceof)",
                SEAM + "$EdgeOnly <- " + OUTSIDER + " (switch_label)",
                SEAM + "$EdgeOnly <- " + OUTSIDER + " (cast)",
                HOOK + " <- " + OUTSIDER + " (get_class)",
                HOOK + " <- " + OUTSIDER + " (identity)",
                SEAM + "$Product <- " + OUTSIDER + " (class_literal)"), m.edgeOnlyCheckRows(),
                "the planted checks miscounted");
        assertTrue(rowMoves(Set.of(), m.edgeOnlyCheckRows()).contains("NEW"), "a new edge-only check passed");
    }
}
