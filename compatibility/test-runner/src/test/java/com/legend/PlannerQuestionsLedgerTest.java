// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaCodeUnit;
import com.tngtech.archunit.core.domain.JavaField;
import com.tngtech.archunit.core.domain.JavaMethod;
import com.tngtech.archunit.core.domain.JavaMethodCall;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * THE PLANNER'S QUESTIONS OF A PROGRAM (piece 2(b), 2026-12-06): what {@code OneSeamLedgerTest} cannot see, because its
 * hooks are the types the edge, compatibility or the harness implement, and {@code planner.ProgramKinds} -- the
 * program road's extension point, whose one implementation beside the product's is the test runner's
 * ({@code testplan.TestKinds}) -- is neither. Read from the COMPILED classes (the system's jars, as the one-seam guard
 * reads them), never from a list a session keeps, and pinned EXACTLY: a new question, read or caller fails the build
 * (a raise is the user's word alone), and a shrink is pinned down in its change.
 *
 * <ul>
 *   <li>{@code ProgramKinds}' methods, and its "what am I" methods (no parameter, a boolean answer: a flag by the
 *       one-seam goal's definition);</li>
 *   <li>the call sites, in the planner's package, of {@code ProgramKinds}' methods: each a place the planner asks the
 *       program's kinds something;</li>
 *   <li>the call sites of the test door's two entries into the planner, {@code PlanMaker.program} and
 *       {@code PlanMaker.answer};</li>
 *   <li>the call sites of the inliner's test-verdict mode, {@code UserCallInliner.forVerdictSource};</li>
 *   <li>a member, in any class, named as the deleted test-body question was ({@link #DELETED}): none.</li>
 * </ul>
 * Its bite ({@link #theGuardSeesAPlantedQuestion}): a planted class that asks each is counted.
 */
@Tag("guardrail")
class PlannerQuestionsLedgerTest {

    static final String KINDS = "com.legend.planner.ProgramKinds";
    static final String PLAN_MAKER = "com.legend.planner.PlanMaker";
    static final String INLINER = "com.legend.compiler.spec.UserCallInliner";

    /** The names of the deleted test-body question and what carried it (piece 2(b), 2026-12-06). */
    static final Set<String> DELETED = Set.of("answersAsATest", "asATestAnswers", "ofTestBody", "ofATestBody",
            "testBody", "stampedTestCode", "unplannedOnTheTestDoor", "frameAnswered");

    /** The pins, measured on piece 2(b)'s build (2026-12-06). Main's before it (e515db55), read from its sources: ProgramKinds
     *  methods 6, its "what am I" methods 3 (answersAsATest, ownsItsTarget, catalogPreloaded); the planner's call sites of
     *  them 13 (PlanMaker's {@code kinds.} calls); PlanMaker.program 1, PlanMaker.answer 1, forVerdictSource 1; members
     *  named as the deleted question 10. */
    static final Map<String, Integer> PINS = Map.of(
            "ProgramKinds methods", 5,
            "ProgramKinds what-am-I methods", 2,
            "the planner's call sites of ProgramKinds", 9,
            "call sites of PlanMaker.program", 1,
            "call sites of PlanMaker.answer", 1,
            "call sites of UserCallInliner.forVerdictSource", 1,
            "members named as the deleted test-body question", 0);

    @Test
    void thePlannersQuestionsOfAProgramAreThePinnedOnes() {
        JavaClasses classes = OneEditionFinishLineTest.imported();
        Map<String, Integer> measured = measure(classes);
        assertEquals(new TreeMap<>(PINS), measured, "the planner's questions of a program moved: a new question, read"
                + " or caller is refused (a raise is the user's word alone), a shrink is pinned down in its change."
                + " Members named as the deleted question: " + deletedNames(classes) + "; the planner's reads of the"
                + " kinds: " + sites(classes, c -> c.getTargetOwner().getName().equals(KINDS)
                        && c.getOriginOwner().getPackageName().equals("com.legend.planner")));
    }

    /** The guard bites: a planted class asking each question is counted once for each. */
    @Test
    void theGuardSeesAPlantedQuestion() {
        JavaClasses planted = new ClassFileImporter().importClasses(
                com.legend.planner.PlantedPlannerQuestion.class);
        Map<String, Integer> measured = measure(planted);
        assertEquals(1, measured.get("the planner's call sites of ProgramKinds"), measured.toString());
        assertEquals(1, measured.get("call sites of PlanMaker.program"), measured.toString());
        assertEquals(1, measured.get("call sites of PlanMaker.answer"), measured.toString());
        assertEquals(1, measured.get("call sites of UserCallInliner.forVerdictSource"), measured.toString());
        assertEquals(1, measured.get("members named as the deleted test-body question"), measured.toString());
        assertEquals(Set.of("com.legend.planner.PlantedPlannerQuestion#answersAsATest"), deletedNames(planted));
    }

    static Map<String, Integer> measure(JavaClasses classes) {
        Map<String, Integer> out = new TreeMap<>();
        Set<JavaMethod> kindsMethods = classes.contain(KINDS) ? classes.get(KINDS).getMethods() : Set.of();
        out.put("ProgramKinds methods", (int) kindsMethods.stream().filter(m -> !m.getModifiers().contains(
                com.tngtech.archunit.core.domain.JavaModifier.SYNTHETIC)).count());
        out.put("ProgramKinds what-am-I methods", (int) kindsMethods.stream().filter(m -> m.getRawParameterTypes()
                .isEmpty() && m.getRawReturnType().getName().equals("boolean")).count());
        out.put("the planner's call sites of ProgramKinds", sites(classes, c -> c.getTargetOwner().getName()
                .equals(KINDS) && c.getOriginOwner().getPackageName().equals("com.legend.planner")).size());
        out.put("call sites of PlanMaker.program", sites(classes, c -> c.getTargetOwner().getName().equals(PLAN_MAKER)
                && c.getName().equals("program")).size());
        out.put("call sites of PlanMaker.answer", sites(classes, c -> c.getTargetOwner().getName().equals(PLAN_MAKER)
                && c.getName().equals("answer")).size());
        out.put("call sites of UserCallInliner.forVerdictSource", sites(classes, c -> c.getTargetOwner().getName()
                .equals(INLINER) && c.getName().equals("forVerdictSource")).size());
        out.put("members named as the deleted test-body question", deletedNames(classes).size());
        return out;
    }

    /** Each call (its caller and its line) that {@code p} accepts. */
    static Set<String> sites(JavaClasses classes, java.util.function.Predicate<JavaMethodCall> p) {
        Set<String> out = new TreeSet<>();
        for (JavaClass c : classes) {
            for (JavaCodeUnit u : c.getCodeUnits()) {
                for (JavaMethodCall call : u.getMethodCallsFromSelf()) {
                    if (p.test(call)) {
                        out.add(u.getFullName() + ":" + call.getLineNumber() + "->" + call.getName());
                    }
                }
            }
        }
        return out;
    }

    /** Every method and field, in any class, named as the deleted test-body question was. */
    static Set<String> deletedNames(JavaClasses classes) {
        Set<String> out = new TreeSet<>();
        for (JavaClass c : classes) {
            for (JavaMethod m : c.getMethods()) {
                if (DELETED.contains(m.getName())) {
                    out.add(c.getName() + "#" + m.getName());
                }
            }
            for (JavaField f : c.getFields()) {
                if (DELETED.contains(f.getName())) {
                    out.add(c.getName() + "#" + f.getName());
                }
            }
        }
        return out;
    }
}
