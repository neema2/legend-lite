// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.testexecutionplan.Edge;

import com.legend.TypedQuery;
import com.legend.base.Nullable;
import com.legend.executionplan.ExecutionPlan;
import com.legend.planner.PlanMaker;
import com.legend.planner.PlannedStep;
import com.legend.platform.Feature;
import com.legend.testexecutionplan.TestPlan;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * THE TEST DOOR (the test-is-the-product plan's M3, brief B12 items 1 and 3; B4 brought forward by R17 C7): a test
 * body planned whole as one program on the product's program road, whatever it holds -- the statements a product
 * query holds planned by the planner, the kinds only a test's program holds ({@code QueryDoor.TestOnly}) by this
 * library. The test-planning library is its own target ({@code //test-runner:testplan}, {@code //core:testplan} until
 * step 9's S5): nothing on the plan side
 * ({@code //core:plan_side}, which the WebAssembly and native planners carry) and no server class reaches it, so the
 * product's query door can plan none of a test's kinds (ArchitectureTest). Its one caller is the driver; until a body
 * class moves to it (M5, R16), its callers are its tests.
 */
public final class TestDoor {

    private TestDoor() {
    }

    /** {@code body}'s plan on {@code runtime}, under {@code features}. */
    public static TestPlan plan(TypedQuery body, String runtime, Set<Feature> features) {
        return planned(body, runtime, features);
    }

    // (Recorded and Effect, the raw-SQL ledger's texts of an effect step beside the plan: deleted with the ledger, the
    // referee spike of 2026-12-07 -- the referee reads the plan's own steps at its hearing)

    /**
     * A body's asserts, each planned by its judge before the program is (the test-is-the-product plan's M6, brief B3):
     * the verdict step for the statement at a body's place, or null where its judge planned none there. The judge's
     * comparison rides beside the plan with the judge (the driver's), never in it; the library places the step.
     */
    @FunctionalInterface
    public interface Asserts {
        /** No assert planned: an assert is refused by name. */
        Asserts NONE = statement -> null;

        /** The verdict steps for the statement-root assert at {@code statement} (0-based): one step (the host judge's
         *  verdict over its sides), several (the database judge's groups of the segment this assert closes: its keyed
         *  members' then its fused statement, per session), none (the assert is ABSORBED into a later statement's
         *  groups: the database judge defers every assert of a segment to the segment's last), one branch (an
         *  {@code if} whose sides hold asserts, each side's steps its judge's: the asserts-as-plan-nodes program, step
         *  4), or null (not planned: the body is refused by name). */
        @Nullable List<? extends TestPlan.TestStep> at(int statement);

        /** The judge the asserts were planned for: the body's plan names it (the host's where none is planned). */
        default TestPlan.Judge judge() {
            return TestPlan.Judge.HOST;
        }

        /** Whether a frame let's eager run is a step of the program (the host judge: Pure runs it at the let); the
         *  database judge runs no frame at its let -- its readers reference the frame's CTE inside the fused statement
         *  (the walk's one statement per body) -- so its planner answers false and the test door places no check. */
        default boolean runsFrames() {
            return true;
        }

        /** The execution-trace stamp parameter the asserts' planner minted for the frame let at {@code statement}
         *  (its sides read the frame's activity comment through it: M9c), or null where it minted none; the frame's
         *  eager run then binds that name ({@code ProgramFrames.adoptStamp}) instead of one of the program's own. */
        default @Nullable String frameStamp(int statement) {
            return null;
        }
    }

    /**
     * A body as the test planner WROTE it for the product planner (piece 2's spike, 2026-12-04): the given body with
     * each host assert whose sides are written replaced by those sides, each a statement whose answer its verdict step
     * reads. {@code originalOf}: each written statement's place in the given body (-1 for a side); {@code assertOf}: a
     * side's assert's place there (-1 for any other statement).
     */
    record Written(TypedQuery body, List<Integer> originalOf, List<Integer> assertOf, boolean answersLastVerdict,
            @Nullable HostAsserts host) {
        Written {
            originalOf = List.copyOf(originalOf);
            assertOf = List.copyOf(assertOf);
        }

        /** {@code body} as given: nothing written. */
        static Written asGiven(TypedQuery body, Asserts asserts) {
            List<Integer> places = new java.util.ArrayList<>();
            List<Integer> none = new java.util.ArrayList<>();
            for (int i = 0; i < body.body().size(); i++) {
                places.add(i);
                none.add(-1);
            }
            return new Written(body, places, none, asserts.at(body.body().size() - 1) != null, null);
        }

        /** The assert the written side at {@code statement} is a side of, or -1 where it is no written side. */
        int sideOf(int statement) {
            return assertOf.get(statement);
        }

        /** How many written sides the assert at {@code statement} (the given body's place) has. */
        int sidesOf(int statement) {
            int n = 0;
            for (int a : assertOf) {
                if (a == statement) {
                    n++;
                }
            }
            return n;
        }

        /** {@code asserts} asked by the written body's places. */
        Asserts asWritten(Asserts asserts) {
            return new Asserts() {
                @Override
                public @Nullable List<? extends TestPlan.TestStep> at(int statement) {
                    int o = originalOf.get(statement);
                    return o < 0 ? null : asserts.at(o);
                }

                @Override
                public TestPlan.Judge judge() {
                    return asserts.judge();
                }

                @Override
                public boolean runsFrames() {
                    return asserts.runsFrames();
                }

                @Override
                public @Nullable String frameStamp(int statement) {
                    int o = originalOf.get(statement);
                    return o < 0 ? null : asserts.frameStamp(o);
                }
            };
        }
    }

    /** {@link #plan}, no assert planned and nothing for the edge. */
    public static TestPlan planned(TypedQuery body, String runtime, Set<Feature> features) {
        return planned(body, runtime, features, Asserts.NONE);
    }

    /** {@link #planned(TypedQuery, String, Set)} with the body's asserts placed as {@code asserts} planned them. */
    public static TestPlan planned(TypedQuery body, String runtime, Set<Feature> features, Asserts asserts) {
        return planned(body, runtime, features, asserts, false);
    }

    /** {@link #planned(TypedQuery, String, Set, Asserts)}; {@code systemRouted}: the body reads the system
     *  metamodel store and nothing else ({@code BodyClass.systemRouted}), so its program's target is the graph's
     *  SYSTEM database on the runtime's engine ({@link ExecutionPlan.Database.System}; the test-is-the-product plan's
     *  M10a), which the caller's sessions source opens. */
    public static TestPlan planned(TypedQuery body, String runtime, Set<Feature> features, Asserts asserts,
            boolean systemRouted) {
        return planned(body, runtime, features, asserts, systemRouted, com.legend.executionplan.DataStores.none(),
                TestPlanner.facts(body));
    }

    /** {@link #planned(TypedQuery, String, Set, Asserts, boolean)} with the stores a CSV load's file is read from at
     *  planning, for its reference's digest (docs/DATA_IN_THE_PLAN_2026_11_09.md L1, 2026-11-09), the program's
     *  statements written in {@code dialects}' dialects (the run's options': the product's own, or the edge's, D1.0). */
    public static TestPlan planned(TypedQuery body, String runtime, Set<Feature> features, Asserts asserts,
            boolean systemRouted,
            com.legend.executionplan.DataStores stores,
            com.legend.testexecutionplan.BodyFacts facts) {
        return planned(body, runtime, features, asserts, systemRouted, stores, facts, false);
    }

    /** {@link #planned(TypedQuery, String, Set, Asserts, boolean, com.legend.executionplan.DataStores,
     *  com.legend.testexecutionplan.BodyFacts)};
     *  {@code catalogPreloaded}: CONNECTION DATA -- the session's database already holds the system catalog with the
     *  body's model's rows, committed by its runner's preload (2026-12-01, the corpus's), so the program names that
     *  catalog and places no registration of the model's rows ({@code ProgramKinds.catalogPreloaded}). */
    public static TestPlan planned(TypedQuery body, String runtime, Set<Feature> features, Asserts asserts,
            boolean systemRouted,
            com.legend.executionplan.DataStores stores,
            com.legend.testexecutionplan.BodyFacts facts,
            boolean catalogPreloaded) {
        // the body as the test planner WRITES it: a host judge's asserts as statements whose answers their verdicts
        // read (piece 2A's spike); any other judge's as given
        Written written = asserts instanceof HostAsserts host ? host.write(body) : Written.asGiven(body, asserts);
        return planned(written, runtime, features, asserts, systemRouted, stores, facts, catalogPreloaded);
    }

    /** {@link #planned}, over the body as the test planner wrote it ({@link Written}). */
    static TestPlan planned(Written written, String runtime, Set<Feature> features, Asserts given,
            boolean systemRouted,
            com.legend.executionplan.DataStores stores,
            com.legend.testexecutionplan.BodyFacts facts,
            boolean catalogPreloaded) {
        TypedQuery body = written.body();
        Asserts asserts = written.asWritten(given);
        TestKinds kinds = new TestKinds(body, runtime, asserts, stores, catalogPreloaded, written);
        PlanMaker.Program program = PlanMaker.program(body, runtime, features, kinds, systemRouted);
        // EVERY WRITTEN ASSERT JUDGED (piece 2A's spike, P1, the audit's 1a): an assert whose sides were written as
        // statements gets its verdict step once all of them are read; one that did not is refused by name, never left
        // unjudged
        kinds.everyWrittenAssertJudged();
        List<PlannedStep> planned = program.steps();
        // each step the planner holds as the test plan holds it: a product node, a frame let's eager run (M9: sent under
        // its own origin, LET -- a fact of the plan, marked where it was planned), or the verdict step the library
        // placed under its handle
        List<TestPlan.TestStep> steps = new java.util.ArrayList<>(planned.size());
        for (int i = 0; i < planned.size(); i++) {
            steps.add(switch (planned.get(i)) {
                case PlannedStep.FrameRun f -> new TestPlan.FrameRun(f.check());
                case PlannedStep.Product p -> new TestPlan.Run(p.node());
                case PlannedStep.Extension e -> kinds.extension(e.handle());
            });
        }
        // (the ledger texts the compatibility edge planned by the step's index, a seed's referee's copy and an effect's
        // texts in the referee's spelling: deleted with the ledger, the referee spike of 2026-12-07 -- no step of the
        // test plan carries a second rendering; the referee reads the plan's own steps at its hearing)
        // whether the body's last statement is an assert, whose verdict is then the body's answer: a fact of the plan
        // (the slice 2 invariant audit's hole 3, 2026-11-08)
        boolean answersLastVerdict = written.answersLastVerdict();
        // the session the body runs on: its runtime's database, the test door's own target (slice 5, 2026-11-09: the
        // door planned it beside the plan until then)
        // the body's facts, stated over the body as its caller gave it, before any rewrite (C5-J item 2, 2026-11-15;
        // the C5-J audit's SHOULD 1: the record the test door's facts state, TestPlanner.plan)
        TestPlan plan = new TestPlan(program.parameters(), steps, asserts.judge(), answersLastVerdict,
                PlanMaker.repeatableTarget(body.context(), runtime), facts);
        return plan;
    }

    // (answerSizeWords, the body's answer's refusal of no rows worded at planning: deleted with stage B's B1, 2026-11-20, errors as records
    // -- the run raises the refusal as its record, SideShapes.holding)

    // (unseededLoads and byStep, every load step of the body's program a seed the ledger recorded and the ledger texts
    // re-keyed by step: deleted with the ledger, the referee spike of 2026-12-07)
}
