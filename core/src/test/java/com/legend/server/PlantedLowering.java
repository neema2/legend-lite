// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import com.legend.lowering.Lowerer;
import com.legend.lowering.PlatformRegistrations;
import com.legend.lowering.SeedableLets;
import com.legend.planner.BodyPlanner;
import com.legend.planner.SidePlanner;

/**
 * Classes PLANTED in the server's package to reach a lowering past the planners, for one test alone (the follow-up
 * audit's G1, 2026-11-14; the final audit of 9af16fbe58's J1, 2026-11-14): {@code ArchitectureTest.PLANNER_ENTRIES_ONLY}
 * fails on each -- a Lowerer constructed by a call and by a reference, each public lowering static called or
 * referenced, and the final audit's five probes (public routes that lower or plan, reached from the server's package). Test classes: the rule's real
 * checks read the product's classes and the hosts' doors, never these.
 */
public final class PlantedLowering {

    private PlantedLowering() {
    }

    /** A Lowerer constructed outside the planners. */
    public static final class Constructs {
        private Constructs() {
        }

        public static Lowerer lowerer() {
            return new Lowerer(PlatformRegistrations.catalogTable());
        }
    }

    /** The same, by the constructor's reference. */
    public static final class ConstructsByReference {
        private ConstructsByReference() {
        }

        public static java.util.function.Function<com.legend.platform.ImplementationTable, Lowerer> lowerer() {
            return Lowerer::new;
        }
    }

    /** The test-data generator's view fetch, called outside the planners. */
    public static final class FetchesAView {
        private FetchesAView() {
        }

        public static Object fetched() {
            return BodyPlanner.viewFetch("db", "view", java.util.Set.of(), java.util.Map.of(), null, null);
        }
    }

    /** A side's staging, by its reference. */
    public static final class StagesASide {
        private StagesASide() {
        }

        /** {@code staged}'s form as a function. */
        public interface Staging {
            SidePlanner.Staged staged(java.util.List<com.legend.compiler.spec.typed.TypedSpec> body,
                    com.legend.planner.PlanEnv env, boolean identityLane);
        }

        public static Staging staging() {
            return SidePlanner::staged;
        }
    }

    /** The seedable lets' prefix, called outside the planners. */
    public static final class SeedsLets {
        private SeedsLets() {
        }

        public static Object prefixed() {
            return SeedableLets.withSeedableLetPrefix(java.util.List.of(), java.util.Map.of(), null);
        }
    }

    /** An activity's SQL (PlanAllocations.activitySql, which lowers through the engine text's lowering). */
    public static final class ActivitySql {
        private ActivitySql() {
        }

        public static Object sql() {
            return com.legend.planner.PlanAllocations.activitySql(null, null, java.util.List.of(), null, null);
        }
    }

    /** A frame's chain (FramePlanner.chain). */
    public static final class FrameChain {
        private FrameChain() {
        }

        public static Object chain() {
            return com.legend.planner.FramePlanner.chain(null, java.util.List.of(), null, null);
        }
    }

    /** A frame's chain planned bare (FramePlanner.bareLowering: a frame's CTE, FramePlanner.cte, until it left for the
     *  test planner with step 9's S9, 2026-11-30 -- its planner entry, the frame's bare lowering, planted in its place). */
    public static final class FrameCte {
        private FrameCte() {
        }

        public static Object cte() {
            return com.legend.planner.FramePlanner.bareLowering(null, java.util.List.of(), null);
        }
    }

    /** A planner static no core class reaches (FramePlanner.relationRooted, the test planner's; StepAfterInlining.checked,
     *  the planner's refusal, until the audit of the placement-pass build, 2026-12-07, when the refusal moved to
     *  compiler.spec.NoValueOfTheCores and the class was deleted; StepAfterInlining.handed
     *  until build 3 of the one-edition program's commit Z, 2026-12-04, the step deleted; the executor's routine table, PlanTextRoutines.of,
     *  until 2026-12-03, census C07b of the one-edition program). */
    public static final class Routines {
        private Routines() {
        }

        public static Object routines() {
            return com.legend.planner.FramePlanner.relationRooted(null, java.util.List.of(), null);
        }
    }

    /** A seed's planning (LoadPlanner.statementSeeds; LoadPlanner.seeds until step 9's S7). */
    public static final class Seeds {
        private Seeds() {
        }

        public static Object seeds() {
            return com.legend.planner.LoadPlanner.statementSeeds(null, null, null, null);
        }
    }
}
