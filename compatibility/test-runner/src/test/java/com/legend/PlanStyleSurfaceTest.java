// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.database.PlanStyle;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE PLAN STYLE'S SURFACE, PINNED (the GUARD stream, step 2's C.9; the edge audit of 2026-11-17, section C.9). The
 * plan style is how a door hands the planner its connection data: a new method on the style or a new part is a new
 * door. Each is pinned here exactly:
 * <ul>
 *   <li>{@link PlanStyle}'s declared methods, each by its modifiers and its signature, and its whole surface;</li>
 *   <li>that it is a record, so no class extends it (javac refuses one);</li>
 * </ul>
 * Build 4 of the one-edition program, 2026-12-04: until then the style was an interface each door implemented, and
 * this guard pinned its implementers and their overrides, and criterion (a) on each two-form kind
 * ({@code PlanStyleFacets.TWO_FORMS}, deleted with the kinds). A record has no implementers, and its one hook is a
 * named part.
 * The one-edition program's raw-SQL build, 2026-12-04, deleted that hook (its writers, which the tests' harness
 * supplied), with criterion (a) on it and who handed it: the style is two values of connection data.
 */
@Tag("guardrail")
class PlanStyleSurfaceTest {

    // (KINDS, the facet kinds in order: gone 2026-12-03 with the list and the style's facet, census C07a and C07b of the
    // one-edition program -- its last kind, com.legend.planner.UpstreamPlans, deleted, the plan texts the step after
    // inlining the tests' harness's door installs. Before it: com.legend.testplan.EngineTestText left the list
    // 2026-11-30 with step 9's S3; com.legend.lowering.RelationTexts went 2026-11-25, stage B's B2b S5c;
    // com.legend.lowering.ResultEnvelopes 2026-11-30, part B's B8a; com.legend.lowering.PureOnlyTexts 2026-12-02, L4,
    // census C08. Shrinks.)

    // (TWO_FORM_EXCEPTIONS, the members of a two-form kind that broke criterion (a): empty since 2026-11-17, and gone
    // with the two-form kinds, build 4 of the one-edition program, 2026-12-04 -- PlanStyle.twoForm and
    // PlanStyleFacets.TWO_FORMS deleted, the edition the type-checker's alone; criterion (a) was held on the style's
    // one hook instead until the one-edition program's raw-SQL build, 2026-12-04, deleted the hook)

    /** PlanStyle's declared methods. Build 4 of the one-edition program, 2026-12-04: the style a record of connection
     *  data. Gone (a down move): {@code twoForm} (the door's edition, the type-checker's alone since); and with the
     *  one-edition program's raw-SQL build, 2026-12-04, {@code writers()} and {@code withWriters} (the style's one hook, which the tests' harness supplied its DuckDB and
     *  Postgres through, the product's own adapting legend-engine's H2 text since). Kept: {@code dialect},
     *  {@code objectReferenceConnection} and {@code settings} (the record's two components' accessors), and the record's
     *  {@code equals}, {@code hashCode} and {@code toString}. */
    static final Set<String> STYLE_METHODS = Set.of(
            "public com.legend.sql.dialect.SqlDialect dialect(com.legend.model.ConnectionDefinition$DatabaseType)",
            "public java.lang.String objectReferenceConnection()",
            "public java.util.List<com.legend.sql.dialect.SqlDialect$Setting> settings()",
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

    // (breaksOfA and theWritersHookMeetsCriterionA, criterion (a) on the style's one hook, its writers -- on each
    // two-form kind before build 4: gone with the one-edition program's raw-SQL build, 2026-12-04, the style a record of
    // data with no hook to hold to it; a down move)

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
     *  build 4 of the one-edition program, 2026-12-04, the style a record, and with the one-edition program's raw-SQL
     *  build, 2026-12-04: gone, the third component {@code writers} and its accessor, {@code withWriters}, the nested hook {@code Writers} and its method, the
     *  product's writers {@code PRODUCTS} (a down move). */
    static final Set<String> STYLE_SURFACE = Set.of(
            "private final java.util.List<com.legend.sql.dialect.SqlDialect$Setting> settings",
            "private final java.lang.String objectReferenceConnection",
            "public static final com.legend.database.PlanStyle PRODUCT",
            "public com.legend.sql.dialect.SqlDialect dialect(com.legend.model.ConnectionDefinition$DatabaseType)",
            "public java.lang.String objectReferenceConnection()",
            "public java.util.List<com.legend.sql.dialect.SqlDialect$Setting> settings()",
            "public final boolean equals(java.lang.Object)",
            "public final int hashCode()",
            "public final java.lang.String toString()",
            "public <init>(java.util.List<com.legend.sql.dialect.SqlDialect$Setting>, java.lang.String)",
            "static {}");

    @Test
    void thePlanStylesWholeSurfaceIsPinned() {
        Set<String> surface = OpenClassMembersTest.membersOf(PlanStyle.class);
        assertEquals(new TreeSet<>(STYLE_SURFACE), new TreeSet<>(surface), "PlanStyle's nested types, fields or its"
                + " PRODUCT's anonymous class changed: pin it with its ruling");
    }

    // (onlyTheHarnessHandsItsWriters, the harness's writers handed by HarnessText's constants alone; theGuardBites and
    // its planted kinds, criterion (a)'s bite: gone with the one-edition program's raw-SQL build, 2026-12-04, the writers
    // and HarnessText deleted; a down move)
}
