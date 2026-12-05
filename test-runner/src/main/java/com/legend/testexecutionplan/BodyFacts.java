// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexecutionplan;

import java.util.Objects;

/**
 * A test body's FACTS, data (C5-J item 2, 2026-11-15: until then the PCT runner read the planner's
 * {@code testplan.ProgramFacts}, the planner's until step 9's S9): whether its statements carry effects (store writes, executions, test-data generation),
 * whether its execution contexts seed inline CSV test data (a session-isolation fact), whether its FIRST statement
 * reaches a database effect ({@code firstStepEffect}: an executeInDb, a temp table made or dropped, a CSV load, a
 * table dropped and made, directly or through a function it calls -- a statement that touches the database before
 * anything else; raw SQL is not read, so a write cannot be told from a read: the second session-isolation fact, the
 * private-seeds build, 2026-12-05, the user's "Rule3 yes" and the orchestrator's reading of it, "a test whose first
 * step touches the database gets its own database"), whether it reaches a verdict
 * function, and its shape, one letter per statement ({@code F} a let bound to an execute, {@code L} another let,
 * {@code A} a verdict, {@code X} an assertError, {@code E} an effect, {@code O} anything else). The test planner states
 * them over the body as its caller gave it, BEFORE any rewrite -- a test-data generator's planning, an unread let made
 * the statement it binds, an assert lifted (the C5-J audit's SHOULD 1, 2026-11-15: until then the plan's were stated
 * over the rewritten body, so an unread let read {@code O} in the plan where the door read {@code L}) -- the test plan
 * carries them ({@link TestPlan#facts}), and a runner that chooses the body's session before the body is planned reads
 * the same record from the test door ({@code TestExecution.facts}). And the equality function the body's code compares
 * by, its id ({@code equality}; P7 of the one-edition program, reworked in its L3, 2026-12-02): the function the
 * type-checker chose for the code's edition, which the host judge implements ({@code testexec.HostEquality}).
 */
public record BodyFacts(boolean effects, boolean seedsInlineCsv, boolean firstStepEffect, boolean verdicts, String shape,
        String equality) {

    public BodyFacts {
        Objects.requireNonNull(shape, "shape");
        Objects.requireNonNull(equality, "equality");
    }
}
