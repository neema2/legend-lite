// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.Compiler;
import com.legend.TypedQuery;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedPlanHandleRows;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.testbackend.StorelessRuntime;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * A PLAN HANDLE'S ROWS AT THE PLANNER'S ONE POINT AFTER INLINING (the one-seam program's build B, 2026-12-04): the step
 * a program installed answers a handle with its rows as data in its place ({@link TypedPlanHandleRows}); the planner
 * registers them at {@link StepAfterInlining#afterInlining} and puts the call back; a handle met again is answered the
 * same or refused by name; and a handle the point never met -- the resolver's registrar meeting it, no step having
 * answered it -- is refused by name (register S427's sentence), never "no rows" (invariant 4).
 */
class PlanHandleRowsTest {

    private static final String MODEL = """
            ###Pure
            Class p::A { x: Integer[1]; }
            ###Mapping
            Mapping p::M
            (
              p::A: Pure
              {
                ~src p::A
                x: $src.x
              }
            )
            """;

    private static final String QUERY = "{| meta::pure::executionPlan::executionPlan(|p::A.all()->project([a|$a.x],"
            + " ['x']), p::M, " + StorelessRuntime.RUNTIME + ".runtimeValue, []).rootExecutionNode.executionNodes"
            + "->size();}";

    private static final Map<String, List<List<String>>> ROWS = Map.of("plans", List.of(List.of("p", "n")));

    private static TypedQuery query() {
        ModelContext ctx = Compiler.compileModel(StorelessRuntime.with(MODEL,
                com.legend.database.Databases.PLATFORM));
        return Compiler.query(ctx, QUERY);
    }

    private static PlanEnv env(TypedQuery q, AfterInlining step) {
        return PlanEnv.of(q.context(), StorelessRuntime.RUNTIME, null, com.legend.database.PlanStyle.PRODUCT,
                java.util.Set.of()).withAfterInlining(step);
    }

    private static TypedNativeCall handleIn(TypedSpec n) {
        if (n instanceof TypedNativeCall nc && com.legend.compiler.element.type.PlatformTypes.EXECUTION_PLAN
                .equals(nc.callee().qualifiedName())) {
            return nc;
        }
        for (TypedSpec c : n.children()) {
            TypedNativeCall found = handleIn(c);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    /** A step answering every plan handle with {@code rows} (null: leaving it standing). */
    private static AfterInlining answering(Map<String, List<List<String>>> rows) {
        return (statement, lets, specs, env) -> com.legend.compiler.spec.NativeDispatch.stage(statement,
                n -> rows != null && n instanceof TypedNativeCall nc && com.legend.compiler.element.type.PlatformTypes
                        .EXECUTION_PLAN.equals(nc.callee().qualifiedName()) ? new TypedPlanHandleRows(nc, rows) : n);
    }

    private static List<TypedSpec> body(TypedQuery q) {
        return new ArrayList<>(q.body());
    }

    @Test
    void theRowsTheStepReturnsAreRegisteredAndTheCallPutBack() {
        TypedQuery q = query();
        PlanEnv env = env(q, answering(ROWS));
        List<TypedSpec> body = StepAfterInlining.afterInlining(body(q), q.specs(), env);
        TypedNativeCall handle = handleIn(body.get(0));
        assertTrue(handle != null, "the handle's call is put back in the statement");
        assertEquals(ROWS, PlanAllocations.registerHandleRows("", handle, List.of(), q.specs(), env),
                "the resolver's registrar reads the rows the step returned");
    }

    @Test
    void aHandleMetAndLeftStandingHasNoRowsNotARefusal() {
        TypedQuery q = query();
        PlanEnv env = env(q, answering(null));
        List<TypedSpec> body = StepAfterInlining.afterInlining(body(q), q.specs(), env);
        assertNull(PlanAllocations.registerHandleRows("", handleIn(body.get(0)), List.of(), q.specs(), env),
                "a handle the step met and left standing: no rows, its reads keep their walls");
    }

    @Test
    void aHandleAnsweredTwoWaysIsRefusedByName() {
        TypedQuery q = query();
        PlanEnv first = env(q, answering(ROWS));
        StepAfterInlining.afterInlining(body(q), q.specs(), first);
        assertSame(first.planRows(), first.withAfterInlining(answering(ROWS)).planRows());
        StepAfterInlining.afterInlining(body(q), q.specs(), first.withAfterInlining(answering(ROWS)));
        IllegalStateException other = assertThrows(IllegalStateException.class, () -> StepAfterInlining.afterInlining(
                body(q), q.specs(), first.withAfterInlining(answering(Map.of("plans", List.of())))));
        assertTrue(other.getMessage().contains("two ways"), other.getMessage());
        IllegalStateException none = assertThrows(IllegalStateException.class, () -> StepAfterInlining.afterInlining(
                body(q), q.specs(), first.withAfterInlining(answering(null))));
        assertTrue(none.getMessage().contains("two ways"), none.getMessage());
    }

    @Test
    void aHandleTheResolverMeetsThatNoStepAnsweredIsRefusedByName() {
        TypedQuery q = query();
        PlanEnv env = env(q, StepAfterInlining.REFUSING);
        // resolved with no pass through the planner's one point: the resolver meets the handle through its registrar
        com.legend.error.NotImplementedException e = assertThrows(com.legend.error.NotImplementedException.class,
                () -> BodyPlanner.resolver(q.specs(), env, com.legend.resolver.StampedCode.NONE)
                        .resolve(body(q), StorelessRuntime.RUNTIME));
        assertEquals(StepAfterInlining.refusal().getMessage(), e.getMessage());
    }

    @Test
    void theProductsStepRefusesAHandleWhereItStands() {
        TypedQuery q = query();
        com.legend.error.NotImplementedException e = assertThrows(com.legend.error.NotImplementedException.class,
                () -> StepAfterInlining.afterInlining(body(q), q.specs(), env(q, StepAfterInlining.REFUSING)));
        assertEquals(StepAfterInlining.refusal().getMessage(), e.getMessage());
    }
}
