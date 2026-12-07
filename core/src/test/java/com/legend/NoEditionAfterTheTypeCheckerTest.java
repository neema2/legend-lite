// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.tngtech.archunit.core.domain.JavaAccess;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaCodeUnit;
import com.tngtech.archunit.core.domain.JavaField;
import com.tngtech.archunit.core.domain.JavaFieldAccess;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * NOTHING AFTER THE TYPE-CHECKER HOLDS OR IS HANDED AN EDITION (the placement-pass build, 2026-12-07; invariant 2.1 of
 * docs/records/ARCHITECTURE-TARGET-2026-12-07.md, ruled by the user that day, and the build's design point 4: "Nothing
 * after the type-checker holds or is handed an edition value"). Read from the compiled classes of the core's jars: no
 * class of the store resolver, the planner, the lowering or exec, nor the one placement pass after store resolution
 * ({@code compiler.spec.edition.EditionPass} and the two classes it decides a call through, {@code OutsideAStoreQuery}
 * and {@code OfTheDatabase}), has a field, a parameter or a return of the edition's type
 * ({@code compiler.spec.edition.Edition}), reads one of its constants or calls one of its members, or calls any method
 * or constructor whose signature takes or returns one. A local of the edition's type is seen through the last three:
 * a local is only ever filled by a parameter, a field, a constant or a call; and ONE CALL AWAY: a call of a method
 * outside them that itself reads the edition on the caller's behalf (the audit of the placement-pass build,
 * 2026-12-07: {@code EditionRules.puresCrossTypes()} takes and returns no edition, and reads {@code Edition.PURE}).
 * Pinned at 0, and bitten by planted classes ({@link #theGuardBitesAPlantedHolder}, {@link #theGuardBitesAPlantedCall}).
 *
 * <p>The pass reads a function's facts by the function's id ({@code EditionRules.puresOwn}, {@code puresCrossTypes},
 * the database rows), never the edition the code is in.
 */
@Tag("guardrail")
class NoEditionAfterTheTypeCheckerTest {

    private static final String EDITION = "com.legend.compiler.spec.edition.Edition";

    /** The packages after the type-checker, held whole. */
    private static final List<String> PACKAGES = List.of("com.legend.resolver.", "com.legend.planner.",
            "com.legend.lowering.", "com.legend.exec.");

    /** The one placement pass, and the classes it decides a call through. */
    private static final Set<String> THE_PASS = Set.of("com.legend.compiler.spec.edition.EditionPass",
            "com.legend.compiler.spec.edition.OutsideAStoreQuery", "com.legend.compiler.spec.edition.OfTheDatabase");

    /** The measure, pinned at zero: holders and handlers of the edition after the type-checker. */
    private static final int PIN = 0;

    /** THE RULED EXCEPTIONS, each with its reason: a finding the user rules may stand, read here and nowhere else. EMPTY
     *  until the user rules (the orchestrator's ruling of 2026-12-07 on the audit of the placement-pass build, finding
     *  6, option (a)): the one read this guard finds one call away is
     *  "com.legend.compiler.spec.edition.OutsideAStoreQuery: calls EditionRules.puresCrossTypes, which reads
     *  Edition.PURE" -- Pure's meaning outside a store query, legend-pure's cross-type rule; on main since before the
     *  build (OutsideAStoreQuery's {@code EditionRules.crossTypes(Edition.PURE)}), renamed by it. Until the entry is
     *  ruled in, {@link #nothingAfterTheTypeCheckerHoldsOrIsHandedAnEdition} is red on that row alone, by design. */
    private static final Set<String> RULED = Set.of();

    @Test
    void nothingAfterTheTypeCheckerHoldsOrIsHandedAnEdition() {
        JavaClasses core = coreClasses();
        Set<String> found = violations(core);
        found.removeAll(RULED);
        assertEquals(PIN, found.size(), "an edition held or handed after the type-checker: " + found);
        // the subject is there: a guard over no class passes vacuously
        for (String c : THE_PASS) {
            assertTrue(core.contain(c), "the import holds " + c);
        }
        for (String c : List.of("com.legend.resolver.StoreResolver", "com.legend.planner.BodyPlanner",
                "com.legend.lowering.Lowerer", "com.legend.exec.PlanRunner")) {
            assertTrue(core.contain(c), "the import holds " + c);
        }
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

    /** A planted planning class with a parameter of the edition's type, reading its constant. */
    @Test
    void theGuardBitesAPlantedHolder() {
        Set<String> found = violations(new ClassFileImporter().importClasses(
                com.legend.planner.PlantedEditionReader.class));
        assertTrue(found.stream().anyMatch(f -> f.contains("parameter")), "a parameter unseen: " + found);
        assertTrue(found.stream().anyMatch(f -> f.contains("Edition.ENGINE")), "a constant's read unseen: " + found);
    }

    /** A planted resolver class calling a method that takes an edition, handing it no value of its own. */
    @Test
    void theGuardBitesAPlantedCall() {
        Set<String> found = violations(new ClassFileImporter().importClasses(
                com.legend.resolver.PlantedEditionCall.class));
        assertTrue(found.stream().anyMatch(f -> f.contains("EditionRules.crossTypes")), "a call unseen: " + found);
    }

    /** A planted resolver class calling a method that takes and returns no edition but reads one for it. */
    @Test
    void theGuardBitesAReadOneCallAway() {
        Set<String> found = violations(new ClassFileImporter().importClasses(
                com.legend.resolver.PlantedEditionCall.class, com.legend.compiler.spec.edition.EditionRules.class));
        assertTrue(found.stream().anyMatch(f -> f.contains("calls EditionRules.puresCrossTypes, which reads Edition.PURE")),
                "a read one call away unseen: " + found);
    }

    /** Each holding or handing of the edition by a class in scope, "class: what". */
    static Set<String> violations(JavaClasses classes) {
        Set<String> out = new TreeSet<>();
        for (JavaClass c : classes) {
            if (!inScope(c.getName())) {
                continue;
            }
            for (JavaField f : c.getFields()) {
                if (f.getRawType().getName().equals(EDITION)) {
                    out.add(c.getName() + ": field " + f.getName());
                }
            }
            for (JavaCodeUnit u : c.getCodeUnits()) {
                for (JavaClass p : u.getRawParameterTypes()) {
                    if (p.getName().equals(EDITION)) {
                        out.add(c.getName() + ": parameter of " + u.getName());
                    }
                }
                if (u.getRawReturnType().getName().equals(EDITION)) {
                    out.add(c.getName() + ": " + u.getName() + " returns one");
                }
            }
            for (JavaAccess<?> a : c.getAccessesFromSelf()) {
                String owner = a.getTargetOwner().getName();
                String what = owner.substring(owner.lastIndexOf('.') + 1) + "." + a.getName();
                if (owner.equals(EDITION)) {
                    out.add(c.getName() + ": reads " + what);
                } else if (a instanceof JavaFieldAccess fa && fa.getTarget().getRawType().getName().equals(EDITION)) {
                    out.add(c.getName() + ": reads " + what);
                } else if (takesOrGives(a)) {
                    out.add(c.getName() + ": calls " + what);
                } else if (!inScope(owner)) {
                    String read = readsAnEdition(a);
                    if (read != null) {
                        out.add(c.getName() + ": calls " + what + ", which reads " + read);
                    }
                }
            }
        }
        return out;
    }

    private static boolean inScope(String name) {
        String top = name.contains("$") ? name.substring(0, name.indexOf('$')) : name;
        return THE_PASS.contains(top) || PACKAGES.stream().anyMatch(top::startsWith);
    }

    /** The edition the code unit {@code a} calls reads itself (a constant or member of the edition's type, or a call
     *  that takes or returns one), or null: one call away. */
    private static @com.legend.base.Nullable String readsAnEdition(JavaAccess<?> a) {
        if (!(a.getTarget() instanceof com.tngtech.archunit.core.domain.AccessTarget.CodeUnitAccessTarget t)) {
            return null;
        }
        String handed = null;
        for (JavaCodeUnit unit : t.resolveMember().stream().toList()) {
            for (JavaAccess<?> inner : unit.getAccessesFromSelf()) {
                String owner = inner.getTargetOwner().getName();
                String what = owner.substring(owner.lastIndexOf('.') + 1) + "." + inner.getName();
                if (owner.equals(EDITION) || inner instanceof JavaFieldAccess fa
                        && fa.getTarget().getRawType().getName().equals(EDITION)) {
                    return what;   // the edition's own value named: the read itself
                }
                if (handed == null && takesOrGives(inner)) {
                    handed = what;
                }
            }
        }
        return handed;
    }

    /** Whether the member {@code a} calls takes or returns the edition's type. */
    private static boolean takesOrGives(JavaAccess<?> a) {
        if (!(a.getTarget() instanceof com.tngtech.archunit.core.domain.AccessTarget.CodeUnitAccessTarget t)) {
            return false;
        }
        for (JavaClass p : t.getRawParameterTypes()) {
            if (p.getName().equals(EDITION)) {
                return true;
            }
        }
        return t.getRawReturnType().getName().equals(EDITION);
    }
}
