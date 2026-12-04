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

    // (targetOf, a statement's target beside the program's: deleted by piece 2's spike -- the planner routes a
    // statement reading the system store alone by what it read, PlanMaker.besideOn)

    // (ownsItsTarget: deleted by piece 2's spike -- one target rule, PlanMaker.programmed)

    // (catalogPreloaded: the query's planning option since piece 2's spike, PlanOption.CATALOG_PRELOADED)

    // (answersAsATest: deleted by piece 2's spike -- each of its four answers one rule for every program)

    // (plannedAhead, the steps planned before the program: deleted by piece 2's spike -- the first step that reads
    // the catalog decides the registration, ProgramState.place)

    // (afterInlining, the step a program's statements were handed to after inlining, census C07b of the one-edition
    // program, 2026-12-03: deleted with the step, build 3 of the one-edition program's commit Z, 2026-12-04; a door writes legend-engine's
    // deprecated toDDL texts at its input, and the planner refuses every other plan or SQL text by name)
}
