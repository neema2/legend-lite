// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.UserCallInliner;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.resolver.StoreResolver;

import java.util.List;

/**
 * PLANTED, never run: a road built with the inliner's PUBLIC CONSTRUCTOR -- inlined with an inliner of its own and
 * resolved, with no refusal after inlining, beside the planner's one preparation ({@code BodyPlanner.inlined}), as the
 * root {@code Compiler}'s lowering of a resolved query and an execute's activity each were until 2A of the one-seam
 * program's build 2 (2026-12-04). {@code ArchitectureTest#theOnePreparationRuleBites} proves the one-preparation rule
 * fails on it.
 */
public final class PlantedConstructorRoad {

    private PlantedConstructorRoad() {
    }

    public static List<TypedSpec> privateRoad(List<TypedSpec> statements, SpecCompiler specs, ModelContext ctx,
            String runtime) {
        return new StoreResolver(ctx, specs).resolve(new UserCallInliner(specs).inlineBody(statements), runtime);
    }
}
