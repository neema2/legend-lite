// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaConstructorCall;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * NO PLACEMENT BY DEFAULT AFTER THE TYPE-CHECKER (the placement-pass build, 2026-12-07; the orchestrator's ruling
 * (ii) of that day, on invariant 4 of AGENTS.md: a call whose placement mark a rebuild dropped would be decided by the
 * one placement pass as placed inside a store query, a silent wrong answer). Read from the compiled classes of the
 * core's jars: in the store resolver, the planner, the inliner and the placement pass, a typed call
 * ({@code compiler.spec.typed.TypedNativeCall}) is made only through a method that names its placement --
 * {@code mintedInside}, {@code placedAs}, {@code placedOutside}, or a rewrite of a call that keeps it ({@code with},
 * {@code calling}, {@code withChildren}) -- and a slice ({@code TypedSlice}) through its canonical constructor, which
 * states the placement, or {@code mintedInside}; never through a constructor that defaults it. Pinned at 0, and bitten by a planted class
 * ({@link #theGuardBitesAPlantedDefault}).
 */
@Tag("guardrail")
class NoDefaultPlacementTest {

    /** Each placed type, to the number of parameters of the one constructor that states the placement, or -1 where
     *  none does: a call's placement shares its one component of notes with what its code wrote
     *  ({@code TypedNativeCall.Notes}), so a constructor handed {@code c.written()} would drop it -- a call is made only
     *  through the methods that name its placement. */
    private static final Map<String, Integer> CANONICAL = Map.of(
            "com.legend.compiler.spec.typed.TypedNativeCall", -1,
            "com.legend.compiler.spec.typed.TypedSlice", 6);

    /** The packages after the type-checker, held whole. */
    private static final List<String> PACKAGES = List.of("com.legend.resolver.", "com.legend.planner.");

    /** The inliner and the placement pass. */
    private static final Set<String> CLASSES = Set.of("com.legend.compiler.spec.UserCallInliner",
            "com.legend.compiler.spec.edition.EditionPass", "com.legend.compiler.spec.edition.OutsideAStoreQuery",
            "com.legend.compiler.spec.edition.OfTheDatabase");

    private static final int PIN = 0;

    @Test
    void afterTheTypeCheckerNoCallOrSliceIsPlacedByDefault() {
        JavaClasses core = coreClasses();
        Set<String> found = defaults(core);
        assertEquals(PIN, found.size(), "a call or slice placed by default after the type-checker: " + found);
        for (String c : List.of("com.legend.resolver.StoreResolver", "com.legend.resolver.Substitution",
                "com.legend.planner.BodyPlanner", "com.legend.compiler.spec.UserCallInliner",
                "com.legend.compiler.spec.edition.EditionPass")) {
            assertTrue(core.contain(c), "the import holds " + c);
        }
    }

    /** A planted resolver class making a call through a constructor that defaults its placement. */
    @Test
    void theGuardBitesAPlantedDefault() {
        Set<String> found = defaults(new ClassFileImporter().importClasses(
                com.legend.resolver.PlantedDefaultPlacement.class));
        assertTrue(found.stream().anyMatch(f -> f.contains("TypedNativeCall")), "a defaulted call unseen: " + found);
        assertTrue(found.stream().anyMatch(f -> f.contains("TypedSlice")), "a defaulted slice unseen: " + found);
    }

    /** Each construction, by a class in scope, of a placed type through a constructor that defaults its placement. */
    static Set<String> defaults(JavaClasses classes) {
        Set<String> out = new TreeSet<>();
        for (JavaClass c : classes) {
            String top = c.getName().contains("$") ? c.getName().substring(0, c.getName().indexOf('$')) : c.getName();
            if (!CLASSES.contains(top) && PACKAGES.stream().noneMatch(top::startsWith)) {
                continue;
            }
            for (JavaConstructorCall call : c.getConstructorCallsFromSelf()) {
                Integer canonical = CANONICAL.get(call.getTargetOwner().getName());
                if (canonical != null && call.getTarget().getRawParameterTypes().size() != canonical) {
                    out.add(c.getName() + " -> " + call.getTargetOwner().getSimpleName() + " ("
                            + call.getTarget().getRawParameterTypes().size() + " parameters) at line "
                            + call.getLineNumber());
                }
            }
        }
        return out;
    }

    /** The core's jars, as {@code //core:guardrails} lists them ({@code legend.product.jars}: {@code :core_jars}). */
    private static JavaClasses coreClasses() {
        List<java.util.jar.JarFile> jars = new java.util.ArrayList<>();
        try {
            for (java.nio.file.Path jar : com.legend.testing.Runfile.listed("legend.product.jars")) {
                jars.add(new java.util.jar.JarFile(jar.toFile()));
            }
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
        return new ClassFileImporter().importJars(jars);
    }
}
