// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.compiler.spec.NativeDispatch;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;

import java.util.List;

/**
 * NO PLAN-TEXT ANSWERS: each plan-text native refused by name (C07b of the one-edition census, L7, 2026-12-03). Every
 * query door's planning environment holds this, as legend-engine refuses a query or a model that calls one when it
 * compiles it ("Function does not exist"; register S427), and so does a test planner where the tests' harness installed
 * none. The product's refusal of the hook {@link PlanTexts}, as {@code testexecutionplan.NoEdge} is the edge hook's.
 */
public final class NoPlanTexts implements PlanTexts {

    /** The one instance. */
    public static final NoPlanTexts NONE = new NoPlanTexts();

    private NoPlanTexts() {
    }

    /** The refusal by name of a call of a plan-text native where no tests' harness answers them. */
    public static com.legend.error.NotImplementedException refusal() {
        return new com.legend.error.NotImplementedException("legend-engine's plan-text functions (toSQLString,"
                + " toSQLStringPretty, toNonExecutableSQLString, planToString, planToStringWithoutFormatting,"
                + " executionPlan and the DDL text generators) are not a user's to call: legend-engine refuses a"
                + " query or a model that calls one when it compiles it (\"Function does not exist\"), and so does"
                + " this door");
    }

    @Override
    public String routineText(com.legend.builtin.NativeFn.JavaRoutine routine, NativeDispatch.RoutineCall call,
            List<TypedSpec> letPrefix, SpecCompiler specs, PlanEnv env) {
        throw refusal();
    }

    @Override
    public String ddlText(TypedNativeCall ds, PlanEnv env) {
        throw refusal();
    }

    @Override
    public java.util.Map<String, List<List<String>>> planRows(String scope, TypedNativeCall executionPlan,
            @com.legend.base.Nullable String timeZone, @com.legend.base.Nullable String mappingFqn,
            List<String> enumParameterFqns, SpecCompiler specs, PlanEnv env) {
        throw refusal();
    }
}
