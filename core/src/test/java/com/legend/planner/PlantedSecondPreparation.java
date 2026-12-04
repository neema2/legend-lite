// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.UserCallInliner;
import com.legend.compiler.spec.typed.TypedSpec;

import java.util.List;

/**
 * PLANTED, never run: a road growing a private preparation again -- its own test-body inliner set-up and its own refusal
 * after inlining, beside the planner's one ({@code BodyPlanner.inlined}). {@code ArchitectureTest#theOnePreparationRuleBites}
 * proves the one-preparation rule fails on it.
 */
public final class PlantedSecondPreparation {

    private PlantedSecondPreparation() {
    }

    public static List<TypedSpec> privateCopy(List<TypedSpec> statements, SpecCompiler specs) {
        return StepAfterInlining.checked(UserCallInliner.ofTestBody(specs, null, true).inlineBody(statements));
    }
}
