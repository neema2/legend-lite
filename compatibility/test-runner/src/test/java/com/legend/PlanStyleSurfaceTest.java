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
 * THE PLAN STYLE'S SURFACE, PINNED (the GUARD stream, step 2's C.9; the edge audit of 2026-11-17, section C.9: "KINDS,
 * TWO_FORMS and PlanStyle's methods pinned exactly; criterion (a) applied to TWO_FORMS; the overrider set pinned"). The
 * plan style is how the edge hands upstream's forms in: a new facet kind, a new two-form kind, a new method on the style
 * or a new class overriding one is a new door. Each is pinned here exactly:
 * <ul>
 *   <li>({@code PlanStyleFacets.KINDS}, the closed list of facet kinds: gone 2026-12-03 with the style's facet, census
 *   C07a and C07b of the one-edition program);</li>
 *   <li>criterion (a) on every {@code PlanStyleFacets.TWO_FORMS} kind (HookRulingTest pins the list itself): an interface
 *   of bare signatures -- no default or static method, no field, no nested type -- but for the pinned exceptions
 *   ({@link #TWO_FORM_EXCEPTIONS}), each found by this guard and reported with its reason;</li>
 *   <li>{@link PlanStyle}'s declared methods, each by its modifiers, its default-ness and its signature;</li>
 *   <li>every class of the product's and the edge's jars implementing {@link PlanStyle}, with the style methods it
 *   declares itself (its overrides).</li>
 * </ul>
 */
@Tag("guardrail")
class PlanStyleSurfaceTest {

    // (KINDS, the facet kinds in order: gone 2026-12-03 with the list and the style's facet, census C07a and C07b of the
    // one-edition program -- its last kind, com.legend.planner.UpstreamPlans, deleted, the plan texts the step after
    // inlining the tests' harness's door installs. Before it: com.legend.testplan.EngineTestText left the list
    // 2026-11-30 with step 9's S3; com.legend.lowering.RelationTexts went 2026-11-25, stage B's B2b S5c;
    // com.legend.lowering.ResultEnvelopes 2026-11-30, part B's B8a; com.legend.lowering.PureOnlyTexts 2026-12-02, L4,
    // census C08. Shrinks.)

    /** Members of a TWO_FORMS kind that break criterion (a), each with its reason: found 2026-11-17. */
    static final Map<String, String> TWO_FORM_EXCEPTIONS = Map.of();
    // every exception closed 2026-11-17 by train 6 (E-Java's C.9, 6086df9819's train; d-stage 6240a5147): each product form
    // moved out of its kind into its own class -- LiteCrossKindNumbers, LiteDateLiteralTexts, LiteGoldenNullWord,
    // LiteRenderedTextRule, and LoweringForms' PRODUCT field into ProductLoweringForms (TestDataPlanner$Printing#CLEAN
    // closed earlier by K12, testdatagen.LitePrinting): re-cut on d-stage c37207858 by the GUARD stream

    /** PlanStyle's declared methods. */
    static final Set<String> STYLE_METHODS = Set.of(
            // (facet(kind): deleted 2026-12-03, L7 of the one-edition program, census C07a and C07b, the user's "Yes to the first two" -- the plan texts are answered after inlining by the step the harness's door installs, planner.AfterInlining, never asked of the style; a down move)
            // (facet(kind, refusal): deleted 2026-12-03, L4 of the one-edition plan of record, census C08 -- legend-pure's texts are refused by lite's edition where they are typed, never by a style at lowering; a down move under its item 22 (3))
            "public abstract <F> F twoForm(java.lang.Class<F>, F)",
            // (judgesEngineText(): the facet question answers(Class) since step 9's S7, 2026-11-30; answers(Class) deleted
            // 2026-12-02, the one-edition program's L8, census C09: the SQL-text arm is installed in a run's options by the
            // harness's door, never asked of the style; a down move)
            // (traceCell() and its type TraceCell: deleted 2026-12-03, C05 of the one-edition program -- an activity's comment in legend-engine's words is its edition's, the type-checker's, compiler.spec.edition.TraceComments; a down move)
            "public abstract com.legend.sql.dialect.SqlDialect dialect(com.legend.model.ConnectionDefinition$DatabaseType)",
            // (errorWords: deleted 2026-11-20, stage B's B1: a planned failure carries lite's message and its kinded part as data; a down move)
            // (graphKeyDate, graphKeyString and their helper dateTimeText: deleted 2026-12-03, C06 of the one-edition program, the user's rulings of that day -- a key with arguments is the property call as Pure writes it on every door, and legend-engine's presenter re-spells it, edge.Presenter#engineKeys; a down move)
            // + 2026-12-03 (the one-edition program's L7, census C12d, the user's "Connection - okay", plan of record item 35):
            // an object reference's connection, CONNECTION DATA beside the dialect's (L6's kind) -- the two-form kind
            // lowering.LoweringForms, which held it as a form, deleted with it; the member leaves with the style at L9
            "public abstract java.lang.String objectReferenceConnection()");
            // (siteWords(String, List<RaiseSite>), the planner's offer of each statement and its sites to the edge's
            // recorder (K10b, 2026-11-17): deleted, stage B's B1, 2026-11-20, errors as records: the edge words a site from its record after the run; a down move, the user's standing approval and D2 of 2026-11-20 ~17:00)
            // (plainRaises(): gone from the style 2026-11-17, d-int6)

    /** Every style method by name: each style implements them all today. */
    private static final Set<String> ALL = Set.of("dialect", "objectReferenceConnection",
            "twoForm");   // + objectReferenceConnection (2026-12-03, C12d); - graphKeyDate, graphKeyString (2026-12-03, C06);
                          // - facet (2026-12-03, C07a and C07b)
            // (answers: 2026-11-30, step 9's S7, judgesEngineText() became the facet question answers(Class), a rename;
            // deleted 2026-12-02, L8, census C09, a down move)

    /** Each implementer of PlanStyle -> the style methods it declares. */
    static final Map<String, Set<String>> OVERRIDERS = Map.ofEntries(
            // the product's style (PlanStyle.PRODUCT) and the edge's (PureText.UPSTREAM, PureText.PURE_V1, and
            // PureText.ENGINE_TESTS below)
            Map.entry("com.legend.database.PlanStyle$1", ALL),
            Map.entry("com.legend.edge.PureText$1", ALL),
            Map.entry("com.legend.edge.PureText$2", ALL),
            // 2026-11-26 (the edition program's step 3): legend-engine's own tests' style (PureText.ENGINE_TESTS, the
            // relational corpus's door) -- UPSTREAM in every method but twoForm's edition, which is legend-engine's
            // tests' (the queries a test's execute()s run are legend-engine's, the test's own code Pure's). A third
            // style because the corpus and PCT are two audiences that shared UPSTREAM until now.
            // The same day, later: the class is PureText.withEdition's, a base style with another edition -- the
            // corpus's (UPSTREAM with legend-engine's tests' edition), PCT's legend-engine run's too since L5 of the
            // one-edition program (2026-12-03: PureText.ENGINE_PCT, PURE_V1 with an edition whose programs all ran
            // in the store, deleted; one class, one style)
            Map.entry("com.legend.edge.PureText$3", ALL),
            // 2026-11-26 (the edition program's step 9, slice 2, the orchestrator's rulings): the class
            // PureText.withDialects made -- UPSTREAM or ENGINE_TESTS in every method but dialect, which is the tests'
            // harness's (HarnessText, core/src/edge_harness). It exists for the move of the corpus's two dialect hooks
            // from the edge's DuckDB and Postgres to the harness's subclasses of them. A private final class since the
            // outside audit of the slice the same day (finding 1; until then an anonymous class, PureText$4, and a
            // package-private marker interface, PureText$OfTheEdge, two rows): nothing outside PureText can make or
            // implement one, and the factory's one caller is the harness, held by
            // onlyTheHarnessMakesAStyleWithItsDialects below. The shipped edge jar gained this class and the factory;
            // no style the product or a door hands the planner gained a row.
            // Step 9's S11, 2026-11-30 (the user: "Can we put the dialect extensions in the test side instead and not
            // make them public?"): the class is the tests' harness's own, compat.HarnessText.Style, a private wrapper of
            // the edge's style there; PureText$Redialected and its factory are gone from the shipped edge jar, which
            // opens nothing for the harness. A rename of the row, held by onlyTheHarnessMakesItsStyle below
            Map.entry("com.legend.compat.HarnessText$Style", ALL));
            // (the edge's recorder of one planning call's raise-site words, K10b of 2026-11-17: deleted, stage B's B1, 2026-11-20, errors as records: the edge words a site from its record after the run; a down move, the user's standing approval and D2 of 2026-11-20 ~17:00)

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

    /** Each concrete class of {@code classes} assignable to PlanStyle (PlanStyle aside) -> the style's method names it
     *  declares itself. */
    static Map<String, Set<String>> overriders(Iterable<JavaClass> classes) {
        Set<String> styleMethods = Arrays.stream(PlanStyle.class.getMethods()).map(Method::getName)
                .collect(Collectors.toSet());
        Map<String, Set<String>> out = new TreeMap<>();
        for (JavaClass c : classes) {
            if (c.getName().equals(PlanStyle.class.getName()) || !c.isAssignableTo(PlanStyle.class.getName())) {
                continue;
            }
            Set<String> own = new TreeSet<>();
            c.getMethods().stream().filter(m -> m.getOwner().equals(c) && styleMethods.contains(m.getName())
                    && !m.getModifiers().contains(com.tngtech.archunit.core.domain.JavaModifier.SYNTHETIC)
                    && !m.getModifiers().contains(com.tngtech.archunit.core.domain.JavaModifier.BRIDGE))
                    .forEach(m -> own.add(m.getName()));
            out.put(c.getName(), own);
        }
        return out;
    }

    @Test
    void eachTwoFormKindMeetsCriterionA() {
        List<String> breaks = new ArrayList<>();
        com.legend.edge.PlanStyleFacets.TWO_FORMS.forEach(k -> breaks.addAll(breaksOfA(k)));
        assertEquals(new TreeSet<>(TWO_FORM_EXCEPTIONS.keySet()), new TreeSet<>(breaks), "a TWO_FORMS kind breaks"
                + " criterion (a) (signatures only) beyond its pinned exceptions: move the product's form out of the kind,"
                + " or rule it here");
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

    /** PlanStyle's whole surface as the open-class walk reads it (the review of 7c37c88d7d, 2026-11-17: its nested types
     *  Activity and TraceCell, its PRODUCT field and that anonymous class were unpinned). Measured 2026-11-17; TraceCell
     *  gone 2026-12-03 (C05). */
    static final Set<String> STYLE_SURFACE = Set.of(
            "$1 (anonymous or local class)",
            "$1#<init>()",
            // ($1#facet(kind): deleted 2026-12-03, L7 of the one-edition program, census C07a and C07b, the user's "Yes to the first two" -- the plan texts are answered after inlining by the step the harness's door installs, planner.AfterInlining, never asked of the style; a down move)
            // (facet(kind, refusal): deleted 2026-12-03, L4 of the one-edition plan of record, census C08 -- legend-pure's texts are refused by lite's edition where they are typed, never by a style at lowering; a down move under its item 22 (3))
            "$1#public F twoForm(java.lang.Class<F>, F)",
            "$1#public com.legend.sql.dialect.SqlDialect dialect(com.legend.model.ConnectionDefinition$DatabaseType)",
            // ($1#errorWords: deleted 2026-11-20, stage B's B1: a planned failure carries lite's message and its kinded part as data; a down move)
            // (graphKeyDate, graphKeyString and their helper dateTimeText: deleted 2026-12-03, C06 of the one-edition program, the user's rulings of that day -- a key with arguments is the property call as Pure writes it on every door, and legend-engine's presenter re-spells it, edge.Presenter#engineKeys; a down move)
            // + 2026-12-03 (the one-edition program's L7, census C12d, the user's "Connection - okay", plan of record item 35):
            // an object reference's connection, CONNECTION DATA beside the dialect's (L6's kind) -- the two-form kind
            // lowering.LoweringForms, which held it as a form, deleted with it; the member leaves with the style at L9
            "$1#public java.lang.String objectReferenceConnection()",
            // (siteWords, K10b's offer of a statement and its sites: deleted, stage B's B1, 2026-11-20, errors as records: the edge words a site from its record after the run; a down move, the user's standing approval and D2 of 2026-11-20 ~17:00)
            // (facet(kind): deleted 2026-12-03, L7 of the one-edition program, census C07a and C07b, the user's "Yes to the first two" -- the plan texts are answered after inlining by the step the harness's door installs, planner.AfterInlining, never asked of the style; a down move)
            // (facet(kind, refusal): deleted 2026-12-03, L4 of the one-edition plan of record, census C08 -- legend-pure's texts are refused by lite's edition where they are typed, never by a style at lowering; a down move under its item 22 (3))
            "public abstract F twoForm(java.lang.Class<F>, F)",
            // (traceCell() and its type TraceCell: deleted 2026-12-03, C05 of the one-edition program -- an activity's comment in legend-engine's words is its edition's, the type-checker's, compiler.spec.edition.TraceComments; a down move)
            "public abstract com.legend.sql.dialect.SqlDialect dialect(com.legend.model.ConnectionDefinition$DatabaseType)",
            // (errorWords: deleted 2026-11-20, stage B's B1: a planned failure carries lite's message and its kinded part as data; a down move)
            // (graphKeyDate, graphKeyString, dateTimeText: deleted 2026-12-03, C06, as above)
            "public abstract java.lang.String objectReferenceConnection()",   // + 2026-12-03, C12d, as above
            "public static final com.legend.database.PlanStyle PRODUCT",
            "static {}");

    @Test
    void thePlanStylesWholeSurfaceIsPinned() {
        Set<String> surface = OpenClassMembersTest.membersOf(PlanStyle.class);
        assertEquals(new TreeSet<>(STYLE_SURFACE), new TreeSet<>(surface), "PlanStyle's nested types, fields or its"
                + " PRODUCT's anonymous class changed: pin it with its ruling");
    }

    /** THE HARNESS'S STYLES ARE THE HARNESS'S ALONE (2026-11-26, the edition program's step 9, slice 2; the outside
     *  audit's finding 1; step 9's S11, 2026-11-30): the harness's style ({@code compat.HarnessText.Style}, one of the
     *  edge's styles with the harness's dialects of DuckDB and Postgres) is a private class of the harness, made by
     *  its two constants alone, in the harness's own jar -- the shipped jars hold no factory for it (the edge's
     *  {@code PureText.withDialects} and its {@code Redialected} until this slice). A second maker fails here. */
    @Test
    void onlyTheHarnessMakesItsStyle() throws ClassNotFoundException {
        Set<String> makers = new TreeSet<>();
        for (JavaClass c : classes("legend.product.jars", "legend.edge.jars", "legend.authored.jars")) {
            for (com.tngtech.archunit.core.domain.JavaConstructorCall a : c.getConstructorCallsFromSelf()) {
                if (a.getTargetOwner().getName().equals("com.legend.compat.HarnessText$Style")) {
                    makers.add(a.getOrigin().getOwner().getName() + "." + a.getOrigin().getName());
                }
            }
        }
        assertEquals(Set.of("com.legend.compat.HarnessText.<clinit>"), makers,
                "the harness's style is made by the harness's two constants alone");
        assertEquals(true, java.lang.reflect.Modifier.isPrivate(
                Class.forName("com.legend.compat.HarnessText$Style").getModifiers()), "the harness's style is private");
    }

    @Test
    void theStylesOverridersArePinned() {
        Map<String, Set<String>> found = overriders(classes("legend.product.jars", "legend.edge.jars",
                "legend.authored.jars"));
        assertEquals(new TreeMap<>(OVERRIDERS), found, "a class implementing PlanStyle, or a style method it declares,"
                + " differs from the pinned set");
    }

    /** Planted: a kind holding a static, a default, a field and a nested type breaks (a) four ways; a planted style that
     *  overrides one method is an overrider of that method alone. */
    @Test
    void theGuardBites() {
        String k = "PlanStyleSurfaceTest$PlantedKind#";
        List<String> breaks = breaksOfA(PlantedKind.class);
        assertTrue(breaks.containsAll(List.of(k + "twice(int) (method with a body)", k + "of() (static method)",
                k + "ZERO (field)", k + "Product (nested type)", k + "Product#public int one(int) (in a nested type)",
                "PlanStyleSurfaceTest$PlantedKind<-PlanStyleSurfaceTest$PlantedHelper#helper() (method with a body)")),
                "four breaks of its own, a nested type's member, and a superinterface's default: " + breaks);
        Map<String, Set<String>> found = overriders(new ClassFileImporter().importClasses(PlantedStyle.class));
        assertEquals(1, found.size());
        assertEquals(Set.of("objectReferenceConnection"), found.values().iterator().next(), "its one override is read");
    }

    /** A planted helper a kind extends: its default breaks (a) through the kind. */
    interface PlantedHelper {
        default int helper() {
            return 0;
        }
    }

    /** A planted two-form kind breaking (a) four ways, and a fifth through its superinterface. */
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

    /** A planted style: one method overridden. */
    /** spike A2, 2026-12-03: a style is a record, so nothing can plant an override of it. */
    abstract static class PlantedStyle {
        public String objectReferenceConnection() {
            return "planted";
        }
    }
}
