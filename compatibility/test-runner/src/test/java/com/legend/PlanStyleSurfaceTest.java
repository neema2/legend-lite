// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.database.PlanStyle;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE PLAN STYLE'S SURFACE, PINNED (the GUARD stream, step 2's C.9; the edge audit of 2026-11-17, section C.9). The
 * plan style is how a door hands the planner its connection data: a new method on the style, a new part, or a new
 * class implementing its one hook is a new door. Each is pinned here exactly:
 * <ul>
 *   <li>{@link PlanStyle}'s declared methods, each by its modifiers and its signature, and its whole surface;</li>
 *   <li>that it is a record, so no class extends it (javac refuses one);</li>
 *   <li>criterion (a) on its one hook, {@link PlanStyle.Writers}: an interface of bare signatures -- no default or
 *   static method, no field, no nested type;</li>
 *   <li>who replaces its writers ({@code withWriters}): the tests' harness alone.</li>
 * </ul>
 * Build 4 of the one-edition program, 2026-12-04: until then the style was an interface each door implemented, and
 * this guard pinned its implementers and their overrides, and criterion (a) on each two-form kind
 * ({@code PlanStyleFacets.TWO_FORMS}, deleted with the kinds). A record has no implementers, and its one hook is a
 * named part.
 */
@Tag("guardrail")
class PlanStyleSurfaceTest {

    // (KINDS, the facet kinds in order: gone 2026-12-03 with the list and the style's facet, census C07a and C07b of the
    // one-edition program -- its last kind, com.legend.planner.UpstreamPlans, deleted, the plan texts the step after
    // inlining the tests' harness's door installs. Before it: com.legend.testplan.EngineTestText left the list
    // 2026-11-30 with step 9's S3; com.legend.lowering.RelationTexts went 2026-11-25, stage B's B2b S5c;
    // com.legend.lowering.ResultEnvelopes 2026-11-30, part B's B8a; com.legend.lowering.PureOnlyTexts 2026-12-02, L4,
    // census C08. Shrinks.)

    /** KEPT EMPTY FOR ONE CHANGE (2026-12-04, PR #148), with {@link #OVERRIDERS}: build 4 deleted both pins with what
     *  they guarded, and CI's shrink-only check reads the MERGE-BASE's watch list, which still names them: a watched pin
     *  that is gone fails whatever this change's list says ("such a move takes two changes, the lists first",
     *  tools/guards/shrink_only.py). This change is the first, the list's edit; the next change deletes these two
     *  constants. Nothing reads them. */
    static final Map<String, String> TWO_FORM_EXCEPTIONS = Map.of();

    /** Kept empty for one change, as {@link #TWO_FORM_EXCEPTIONS} says. */
    static final Map<String, Set<String>> OVERRIDERS = Map.of();

    // (TWO_FORM_EXCEPTIONS, the members of a two-form kind that broke criterion (a): empty since 2026-11-17, and gone
    // with the two-form kinds, build 4 of the one-edition program, 2026-12-04 -- PlanStyle.twoForm and
    // PlanStyleFacets.TWO_FORMS deleted, the edition the type-checker's alone; criterion (a) is held on the style's one
    // hook instead, theWritersHookMeetsCriterionA)

    /** PlanStyle's declared methods. Build 4 of the one-edition program, 2026-12-04: the style a record of connection
     *  data. Gone (a down move): {@code twoForm} (the door's edition, the type-checker's alone since). Kept:
     *  {@code dialect}, {@code objectReferenceConnection} (a record component's accessor now). GROWN, the orchestrator's reading, 2026-12-04, of the user's "Okay" to batch 2 as it was put to them (FOR-THE-USER.md, "Batch 2 AS IT WAS PUT", row 6: "{@code PlanStyle}'s writer hook and its 12 guard rows", accepted as temporary, "deleted in piece 3"); this row was not named to the user by itself:
     *  {@code settings()} and {@code writers()} (the record's other two components: H2's session settings, which a
     *  door's style handed its dialect inside {@code dialect} until then, and the one hook), {@code withWriters} (the
     *  harness's DuckDB and Postgres; until then the harness wrapped a style, {@code HarnessText.Style}), and the
     *  record's {@code equals}, {@code hashCode} and {@code toString}. */
    static final Set<String> STYLE_METHODS = Set.of(
            "public com.legend.sql.dialect.SqlDialect dialect(com.legend.model.ConnectionDefinition$DatabaseType)",
            "public java.lang.String objectReferenceConnection()",
            "public java.util.List<com.legend.sql.dialect.SqlDialect$Setting> settings()",
            "public com.legend.database.PlanStyle$Writers writers()",
            "public com.legend.database.PlanStyle withWriters(com.legend.database.PlanStyle$Writers)",
            "public final boolean equals(java.lang.Object)",
            "public final int hashCode()",
            "public final java.lang.String toString()");
            // (facet(kind), facet(kind, refusal), judgesEngineText()/answers(Class), traceCell(), errorWords,
            // graphKeyDate, graphKeyString, siteWords, plainRaises: gone before build 4, each a down move with its date)

    // (ALL and OVERRIDERS, each implementer of PlanStyle and the style methods it declared -- PlanStyle$1 (the
    // product's), PureText$1, $2 and $3 (legend-pure's, the pure/v1 routes', legend-engine's tests') and
    // compat.HarnessText$Style: gone with build 4 of the one-edition program, 2026-12-04 -- the style is a record, which
    // no class implements; the doors hand one value of connection data, PureText.EDGE_CONNECTION; a down move)

    private static String signature(Method m) {
        return m.getName() + Arrays.stream(m.getGenericParameterTypes()).map(java.lang.reflect.Type::getTypeName)
                .collect(Collectors.joining(", ", "(", ")"));
    }

    private static String described(Method m) {
        String mods = Modifier.toString(m.getModifiers() & Modifier.methodModifiers());
        // a type variable's bounds (the review of 7c37c88d7d, 2026-11-17: <F> and <F extends X> read alike before)
        String vars = m.getTypeParameters().length == 0 ? "" : Arrays.stream(m.getTypeParameters())
                .map(v -> v.getName() + Arrays.stream(v.getBounds()).map(java.lang.reflect.Type::getTypeName)
                        .filter(b -> !b.equals("java.lang.Object")).map(b -> " extends " + b)
                        .collect(Collectors.joining(" &")))
                .collect(Collectors.joining(", ", "<", "> "));
        return (m.isDefault() ? "default " : "") + (mods.isEmpty() ? "" : mods + " ") + vars
                + m.getGenericReturnType().getTypeName() + " " + signature(m);
    }

    /** What breaks criterion (a) in {@code kind}: "Kind#member (what)", its superinterfaces' breaks behind
     *  "Kind<-Super", and every member of a nested type it holds (the review of 7c37c88d7d, 2026-11-17: a superinterface's
     *  default and an excepted nested type's growth were unseen). */
    static List<String> breaksOfA(Class<?> kind) {
        List<String> out = new ArrayList<>();
        String k = kind.getName().substring(kind.getName().lastIndexOf('.') + 1);
        for (Class<?> sup : kind.getInterfaces()) {
            if (!sup.getName().startsWith("java.")) {
                for (String b : breaksOfA(sup)) {
                    out.add(k + "<-" + b);
                }
            }
        }
        if (!kind.isInterface()) {
            out.add(k + " (no interface)");
        }
        for (Method m : kind.getDeclaredMethods()) {
            if (m.isSynthetic()) {
                continue;
            }
            if (Modifier.isStatic(m.getModifiers())) {
                out.add(k + "#" + signature(m) + " (static method)");
            } else if (m.isDefault() || !Modifier.isAbstract(m.getModifiers())) {
                out.add(k + "#" + signature(m) + " (method with a body)");
            }
        }
        for (Field f : kind.getDeclaredFields()) {
            if (!f.isSynthetic()) {
                out.add(k + "#" + f.getName() + " (field)");
            }
        }
        for (Class<?> n : kind.getDeclaredClasses()) {
            out.add(k + "#" + n.getSimpleName() + " (nested type)");
            for (String m : OpenClassMembersTest.membersOf(n)) {
                out.add(k + "#" + n.getSimpleName() + "#" + m + " (in a nested type)");
            }
        }
        return out;
    }

    private static JavaClasses classes(String... properties) {
        List<java.util.jar.JarFile> jars = new ArrayList<>();
        try {
            for (String property : properties) {
                for (java.nio.file.Path jar : com.legend.testing.Runfile.listed(property)) {
                    jars.add(new java.util.jar.JarFile(jar.toFile()));
                }
            }
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
        return new ClassFileImporter().importJars(jars);
    }

    // (overriders(classes), each concrete class assignable to PlanStyle and the style methods it declared: gone with
    // build 4, 2026-12-04, as OVERRIDERS above)

    /** The style's one hook meets criterion (a): bare signatures, nothing the product could hand upstream's form
     *  through (build 4 of the one-edition program, 2026-12-04: until then each two-form kind,
     *  eachTwoFormKindMeetsCriterionA). */
    @Test
    void theWritersHookMeetsCriterionA() {
        assertEquals(List.of(), breaksOfA(PlanStyle.Writers.class), "the style's writers break criterion (a)"
                + " (signatures only)");
    }

    /** The style is a record, so no class extends it: a door hands connection data, never an implementation (build 4,
     *  2026-12-04: theStylesOverridersArePinned until then, the implementers pinned). */
    @Test
    void theStyleIsARecord() {
        assertTrue(PlanStyle.class.isRecord() && Modifier.isFinal(PlanStyle.class.getModifiers()),
                "PlanStyle is a final record");
    }

    @Test
    void thePlanStylesMethodsArePinned() {
        Set<String> declared = new TreeSet<>();
        for (Method m : PlanStyle.class.getDeclaredMethods()) {
            if (!m.isSynthetic()) {
                declared.add(described(m));
            }
        }
        assertEquals(new TreeSet<>(STYLE_METHODS), declared, "PlanStyle's methods: one added is a new door for the"
                + " edge's forms -- list it here with its ruling");
    }

    /** PlanStyle's whole surface as the open-class walk reads it (the review of 7c37c88d7d, 2026-11-17). Re-measured with
     *  build 4 of the one-edition program, 2026-12-04, the style a record: gone (a down move), the product's anonymous
     *  style {@code $1} and its members, and {@code twoForm}; GROWN, the orchestrator's reading, 2026-12-04, of the user's "Okay" to batch 2 as it was put to them (FOR-THE-USER.md, "Batch 2 AS IT WAS PUT", row 6: "{@code PlanStyle}'s writer hook and its 12 guard rows", accepted as temporary, "deleted in piece 3"); this row was not named to the user by itself, the record's three
     *  components and their accessors, its constructor, {@code withWriters}, {@code equals}, {@code hashCode},
     *  {@code toString}, the nested hook {@code Writers} and its one method, and the product's writers {@code PRODUCTS}
     *  (each named in {@link #STYLE_METHODS}' note). */
    static final Set<String> STYLE_SURFACE = Set.of(
            "private final java.util.List<com.legend.sql.dialect.SqlDialect$Setting> settings",
            "private final java.lang.String objectReferenceConnection",
            "private final com.legend.database.PlanStyle$Writers writers",
            "public static final com.legend.database.PlanStyle$Writers PRODUCTS",
            "public static final com.legend.database.PlanStyle PRODUCT",
            "public com.legend.sql.dialect.SqlDialect dialect(com.legend.model.ConnectionDefinition$DatabaseType)",
            "public java.lang.String objectReferenceConnection()",
            "public java.util.List<com.legend.sql.dialect.SqlDialect$Setting> settings()",
            "public com.legend.database.PlanStyle$Writers writers()",
            "public com.legend.database.PlanStyle withWriters(com.legend.database.PlanStyle$Writers)",
            "public final boolean equals(java.lang.Object)",
            "public final int hashCode()",
            "public final java.lang.String toString()",
            "public <init>(java.util.List<com.legend.sql.dialect.SqlDialect$Setting>, java.lang.String,"
                    + " com.legend.database.PlanStyle$Writers)",
            "public abstract static Writers (class)",
            "Writers#public abstract com.legend.sql.dialect.SqlDialect of(com.legend.model.ConnectionDefinition$DatabaseType,"
                    + " java.util.List<com.legend.sql.dialect.SqlDialect$Setting>)",
            "static {}");

    @Test
    void thePlanStylesWholeSurfaceIsPinned() {
        Set<String> surface = OpenClassMembersTest.membersOf(PlanStyle.class);
        assertEquals(new TreeSet<>(STYLE_SURFACE), new TreeSet<>(surface), "PlanStyle's nested types, fields or its"
                + " PRODUCT's anonymous class changed: pin it with its ruling");
    }

    /** THE HARNESS'S WRITERS ARE THE HARNESS'S ALONE (2026-11-26, the edition program's step 9, slice 2; the outside
     *  audit's finding 1; step 9's S11, 2026-11-30): the tests' harness's DuckDB and Postgres are handed to the edge's
     *  connection data by the harness's two constants alone, in the harness's own jar. A second caller fails here
     *  ({@code SystemArchitectureTest.connectionDataIsMadeByTheEdgeAndEveryDoorThatReadsItAdmits} holds the package).
     *  Build 4 of the one-edition program, 2026-12-04: until then a private style of the harness's wrapping the edge's,
     *  {@code HarnessText.Style}, made by those two constants. */
    @Test
    void onlyTheHarnessHandsItsWriters() {
        Set<String> callers = new TreeSet<>();
        for (JavaClass c : classes("legend.product.jars", "legend.edge.jars", "legend.authored.jars")) {
            for (com.tngtech.archunit.core.domain.JavaMethodCall a : c.getMethodCallsFromSelf()) {
                if (a.getTargetOwner().getName().equals(PlanStyle.class.getName()) && a.getName().equals("withWriters")
                        && !a.getOrigin().getOwner().getName().equals(PlanStyle.class.getName())) {
                    callers.add(a.getOrigin().getOwner().getName() + "." + a.getOrigin().getName());
                }
            }
        }
        assertEquals(Set.of("com.legend.compat.HarnessText.<clinit>"), callers,
                "the harness's writers are handed by the harness's two constants alone");
    }

    /** Planted: a kind holding a static, a default, a field and a nested type breaks (a) four ways. (A planted style
     *  overriding one method: gone with build 4, 2026-12-04 -- a record cannot be extended, javac refuses the plant.) */
    @Test
    void theGuardBites() {
        String k = "PlanStyleSurfaceTest$PlantedKind#";
        List<String> breaks = breaksOfA(PlantedKind.class);
        assertTrue(breaks.containsAll(List.of(k + "twice(int) (method with a body)", k + "of() (static method)",
                k + "ZERO (field)", k + "Product (nested type)", k + "Product#public int one(int) (in a nested type)",
                "PlanStyleSurfaceTest$PlantedKind<-PlanStyleSurfaceTest$PlantedHelper#helper() (method with a body)")),
                "four breaks of its own, a nested type's member, and a superinterface's default: " + breaks);
    }

    /** A planted helper a kind extends: its default breaks (a) through the kind. */
    interface PlantedHelper {
        default int helper() {
            return 0;
        }
    }

    /** A planted hook kind breaking (a) four ways, and a fifth through its superinterface. */
    interface PlantedKind extends PlantedHelper {
        int ZERO = 0;

        int one(int x);

        default int twice(int x) {
            return one(x) * 2;
        }

        static PlantedKind of() {
            return x -> x;
        }

        enum Product implements PlantedKind {
            ONLY;

            @Override
            public int one(int x) {
                return x;
            }
        }
    }
}
