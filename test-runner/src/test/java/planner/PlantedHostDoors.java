// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package planner;

/**
 * Classes PLANTED in a host's package (the boundary's, {@code planner}) for tests alone (the GUARD stream's C.5,
 * 2026-11-17): each a defect one rule of {@code SystemArchitectureTest.hostDoorRules} refuses
 * ({@code SystemArchitectureTest.theWidenedRulesBiteAPlantedHostDoor}; the edge reach's is {@code PlantedHostEdgeReach}, in
 * the edge's test library). Test classes: the rules' real checks read the product's and the hosts' jars, never these.
 */
public final class PlantedHostDoors {

    private PlantedHostDoors() {
    }

    /** A host writing SQL as a dialect of its own (the interface, so no database is named). */
    public abstract static class Dialect implements com.legend.sql.dialect.SqlDialect {
    }

    /** A host picking a plan style through a door that takes one. */
    public static final class Spells {

        private Spells() {
        }

        public static com.legend.executionplan.ExecutionPlan plan(com.legend.TypedQuery typed) {
            // a door's connection data handed outside the edge (2026-12-06: a plan style until PlanStyle was deleted)
            return typed.withConnectionData(new com.legend.model.ConnectionData(
                    com.legend.model.ConnectionData.PRODUCT_SESSION_SETTINGS, "planted"))
                    .executionPlan(null, java.util.Set.of());
        }
    }

    /** A host discovering a type by name. */
    public static final class Reflects {

        private Reflects() {
        }

        public static Class<?> find(String name) throws ClassNotFoundException {
            return Class.forName(name);
        }
    }

    /** A host implementing the test planner's plan texts (a style's facet, planner.UpstreamPlans, until 2026-12-03:
     *  census C07a and C07b of the one-edition program). */
    public abstract static class Facet implements com.legend.testplan.UpstreamPlans {
    }

    // (Step, a host implementing the core's step after inlining (2026-12-03, census C07b): gone with the step, build 3 of the one-edition program's commit Z, 2026-12-04; a shrink)

    // (TestText, a host implementing the test planner's engine-text facet: gone 2026-12-04 with the facet, the one-seam
    // program's build 1; a shrink)

    // (RelationText: gone 2026-11-25 with the lowering's relation-text facet, stage B's B2b S5c; a shrink)

    // (PureOnlyText: gone 2026-12-02 with the lowering's Pure-only-text facet, L4 of the one-edition program, census
    // C08; a shrink)

    // (ResultEnvelope: gone 2026-11-30 with the lowering's result-envelope facet, part B's B8a; a shrink)

    /** A door's judged-assert record that is no plan extension: what {@code
     *  SystemArchitectureTest.aDoorsJudgedAssertIsAPlanExtension} refuses (the one-seam program's build 1, 2026-12-04). */
    public static final class NoExtensionJudgment implements com.legend.compiler.spec.typed.TypedJudgedAtEdge.Judgment {
    }

    /** A class outside compatibility that writes the door's node: what {@code
     *  SystemArchitectureTest.onlyACompatibilityDoorWritesTheJudgedAtEdgeNode} refuses (the one-seam program's build 1
     *  and its audit, 2026-12-04). */
    public static final class WritesTheNode {
        static Object node(com.legend.compiler.spec.typed.TypedJudgedAtEdge.Judgment j,
                com.legend.compiler.element.type.ExprType info) {
            return new com.legend.compiler.spec.typed.TypedJudgedAtEdge("planted", java.util.List.of(),
                    java.util.List.of(), java.util.List.of(), null, null, j, info);
        }
    }

    // (Writers, a host implementing the plan style's writers -- a host implementing a plan style, Style, until build 4:
    // gone with the setup-SQL build, 2026-12-05, the style a record of data with nothing to implement)
}
