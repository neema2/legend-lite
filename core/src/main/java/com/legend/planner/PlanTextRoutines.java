// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.compiler.spec.NativeDispatch;

import java.util.Map;

/**
 * THE PLAN-TEXT NATIVES' ROUTINE TABLE (moved off the hook 2026-11-17, the terminal-hook criteria: a hook declares
 * signatures only): the planner's, each routine refusing its call by name ({@link NoPlanTexts#refusal}). The planner
 * answers none of legend-engine's plan-text natives: a test planner that runs legend-engine's tests replaces each call
 * with its text before the planner sees the body, staging it with routines of its own from the tests' harness's answers
 * (C07b of the one-edition census, its map of 2026-12-03; until L7 the plan style's facet answered here).
 */
public final class PlanTextRoutines {

    private PlanTextRoutines() {
    }

    /** The routine table of the plan-text natives (the catalog's JAVA_ROUTINE rows), each refusing its call by name. */
    public static final Map<String, NativeDispatch.Routine> REFUSED = refused();

    private static Map<String, NativeDispatch.Routine> refused() {
        Map<String, NativeDispatch.Routine> table = new java.util.LinkedHashMap<>();
        for (com.legend.builtin.NativeFn.JavaRoutine routine : com.legend.builtin.NativeFn.JavaRoutine.values()) {
            table.put(routine.fqn(), (call, letPrefix) -> {
                throw NoPlanTexts.refusal();
            });
        }
        return java.util.Collections.unmodifiableMap(table);
    }
}
