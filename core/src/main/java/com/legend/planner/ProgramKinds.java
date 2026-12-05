// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.compiler.spec.typed.TypedSpec;

/**
 * THE PROGRAM ROAD'S EXTENSION POINT FOR A TEST'S KINDS (the test-is-the-product plan's M3, brief B12 items 1 and 3;
 * R17 C7): the planner keeps the program loop and what a product query can use; the statements only a test's program
 * holds ({@link QueryDoor.TestOnly}: effects, seeds, the eager run, asserts) are planned by the test-planning library,
 * which the product's query door, the server's planning and the WebAssembly and native planners never carry. The
 * planner asks it first at each statement of a program that came through the test door; the query door's program
 * asks none (its test-only kinds refused before, QueryDoor).
 *
 * <p>ONE INSTANCE PER PROGRAM: an implementation may hold what it plans across the program's statements (the test
 * library's open script and the seeds it placed), owned by that one program and never shared; the program's planning
 * makes it for the program it plans ({@code TestDoor.plan}). A stateless one (the query door's: none) may be a lambda.
 */
public interface ProgramKinds {

    /** Plans {@code statement}, the program's statement at {@code index} ({@code last} whether it is the last), into
     *  {@code program} and answers true when it holds a kind the library plans; false leaves it to the planner. */
    boolean plan(ProgramState program, int index, TypedSpec statement, boolean last);

    /** The target {@code statement} (the program's at {@code index}, one the planner plans) runs on where it is not
     *  the program's: the graph's system database for a statement that reads the system metamodel store alone, beside
     *  a program whose target is the user's (per-statement routing, the walker-deletion program, 2026-11-03); null for
     *  the program's own. */
    default com.legend.executionplan.ExecutionPlan.@com.legend.base.Nullable Target targetOf(ProgramState program,
            int index,
            TypedSpec statement) {
        return null;
    }

    /** Whether the program's target is its OWN, a test body's (R17 C6): no setup and no product data on it -- the
     *  program's own steps seed it, and any statement may read the process's catalog -- and its session answers the
     *  same on every run (the dialect's repeatable session statements, G10: {@link Targets#repeatable}). False, the
     *  query door's: the runtime's target with its declared setup, or the catalog's, the model's registration its
     *  acquisition load. Asked where the planner read the program's door until step 9's S9 (2026-11-30). */
    default boolean ownsItsTarget() {
        return false;
    }

    /** CONNECTION DATA, not a question about who is asking (piece 2A, the orchestrator's choice of 2026-12-05, form
     *  (ii)): whether the session's database already holds the system catalog -- the model's rows committed by a
     *  preload made once, up front, by the runner that holds the model (the corpus's, the user's rule of 2026-12-01: "do
     *  it ONCE upfront with nothing in the plans"). The test door's input; no product door sets it.
     *
     *  <p>Whether the program reads the corpus's PRELOADED catalog (2026-12-01,
     *  docs/records/corpus-catalog-preload-2026-12-01.md): every catalog target it names is the one named for its
     *  model ({@code SystemCatalog.preloaded}: no load), and it places no registration of the model's rows -- its steps
     *  read them where the preload committed them. Where no preload made that catalog, or the process's catalog is
     *  another, exec refuses the run by the catalog's name; nothing here is trusted. True for a test body whose runner
     *  preloaded its model; false, the query door's and every other test body's: the model's rows are registered in the
     *  run's turn and rolled back with it. */
    default boolean catalogPreloaded() {
        return false;
    }

    /** Whether the program's last statement ANSWERS AS A TEST BODY'S does (the test-is-the-product plan's M5): a value
     *  it wrote with no value answers no row ({@link ProductStatements#asATestAnswers}); an orchestration handle
     *  answers no value, where the query door refuses one as an answer; an {@code execute(...)} of a relation-rooted
     *  query answers its frame's rows; and a statement the road prepares as an effect that no kind planned is refused
     *  in the test door's words. False, the query door's. Asked where the planner read the program's door until step
     *  9's S9 (2026-11-30). Its name keeps the word "test" on purpose (the audit of 2026-11-30's nit h): the rule it
     *  asks is the test body's answer, M5's, which {@link ProductStatements#asATestAnswers} implements by that name;
     *  the two are renamed or moved together with the test door's entries left in {@code PlanMaker} (S9's rest). */
    default boolean answersAsATest() {
        return false;
    }

    /** The statements of the steps planned before the program, which the library places among its statements (a
     *  test's asserts, each planned by its judge first): the planner reads them ahead of the loop for what the program
     *  must hold before its first step -- the graph's system store's seed where one of them reads it (2026-11-05,
     *  planning sends nothing). None where the library plans nothing ahead (the query door's). */
    default java.util.List<com.legend.executionplan.ExecutionPlan.Node> plannedAhead() {
        return java.util.List.of();
    }

    // (afterInlining, the step a program's statements were handed to after inlining, census C07b of the one-edition
    // program, 2026-12-03: deleted with the step, build 3 of the one-edition program's commit Z, 2026-12-04; a door writes legend-engine's
    // deprecated toDDL texts at its input, and the planner refuses every other plan or SQL text by name)
}
