// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.edition;

import com.legend.builtin.NativeFn;
import com.legend.compiler.element.type.PlatformTypes;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.error.LegendCompileException;
import com.legend.error.ModelException;

/**
 * LEGEND-ENGINE'S PLAN HANDLE, ADMITTED BY THE CODE'S EDITION (build 3 of the one-edition program, 2026-12-04, the
 * orchestrator's commit Y on the user's ruling of register S427, "I'm good with refusing those engine functions in the
 * user/product path"; this row RULED by the user 2026-12-04, "F fine" (piece 1's batch 1, A6: commit Y stays)): {@code executionPlan(query, mapping, runtime, extensions)},
 * legend-engine's function that builds a plan its own tests read or execute. Lite's edition refuses it by name where it
 * is typed -- a function's body too, whether or not a query calls it -- with S427's sentence; legend-pure's and
 * legend-engine's admit it, and the planner plans the plan an execute runs as its query (FramePlanner.chain), refusing
 * any other use by name (planner.StepAfterInlining). A row of the edition beside {@link PureOnlyTexts}, an exhaustive
 * switch over the three: nothing after the type-checker asks who is running the code.
 */
public final class PlanHandles {

    private PlanHandles() {
    }

    /** {@code call} admitted in {@code edition}: lite's refuses legend-engine's plan handle by name. */
    public static void admit(Edition edition, TypedNativeCall call) {
        switch (edition) {
            case LITE -> {
                if (PlatformTypes.EXECUTION_PLAN.equals(call.callee().qualifiedName())) {
                    throw new ModelException(LegendCompileException.Phase.TYPE, NativeFn.NOT_A_USERS_TO_CALL);
                }
            }
            case PURE, ENGINE -> {
                // legend-engine's plan, built by its own tests' bodies: the planner plans the plan an execute runs
            }
        }
    }
}
