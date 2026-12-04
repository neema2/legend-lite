// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.builtin.NativeFn;
import com.legend.compiler.element.type.PlatformTypes;
import com.legend.compiler.spec.NativeDispatch;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedPlanHandleRows;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedUserCall;

import java.util.List;

/**
 * The planner's side of the step after inlining ({@link AfterInlining}; census C07a and C07b of the one-edition
 * program, 2026-12-03): THE PLANNER'S ONE POINT AFTER INLINING ({@link #afterInlining}), where each statement is handed
 * out to the step a program installed and taken back checked -- its type intact, no user call written into it -- the
 * rows of each plan handle the step answered registered by the planner itself, and a call of a function whose value
 * the core does not compute refused by name where the step left one. Its own class, so the step's interface is a bare
 * signature (the hook rules, HookRulingTest). ONE road reaches the point (spike F, 2026-12-04): the planner's one
 * preparation, {@code BodyPlanner.inlined}, through which a statement ({@code ProductStatements}; a let that binds a
 * plan handle among them, at the let's turn, {@code PlanMaker}), a judged side and a helper's assert root
 * ({@code BodyPlanner.side}) are all inlined and handed here; until then three roads behind two inliner set-ups (the
 * one-seam program's build B, 2026-12-04), and before that five, two of which asked the step again what it had
 * answered on a statement (a plan handle's call handed alone, a DDL text's generator).
 */
public final class StepAfterInlining {

    private StepAfterInlining() {
    }

    /** The product's step, every program's but the tests' harness's: it answers nothing, and a call in the statement of
     *  a function whose value the core does not compute, a plan handle's included, is refused by name ({@link
     *  #refusal}). A step is always installed (the one-edition program's audit of 2026-12-03: an absent step, checked
     *  where it was read, was a decision by who is asking in every reader; it is an object of its own now, as {@code
     *  NoEdgeRun.NONE} is the product's run hook). */
    public static final AfterInlining REFUSING = StepAfterInlining::refusing;

    private static TypedSpec refusing(TypedSpec statement, List<TypedSpec> letPrefix, SpecCompiler specs, PlanEnv env) {
        refuseAny(statement, true);
        return statement;
    }

    /** What the planner registers for a plan handle the step met and left standing, its plan answering no rows (the
     *  harness's own tolerance: its reads keep their walls). Distinct by identity from every answer's rows; never
     *  handed to the resolver ({@link #registeredRows}). */
    private static final java.util.Map<String, List<List<String>>> NO_ROWS =
            java.util.Collections.unmodifiableMap(new java.util.LinkedHashMap<>());

    /** THE PLANNER'S ONE POINT AFTER INLINING (the one-seam program's build B, 2026-12-04): each statement of
     *  {@code body}, a body as the planner's inliner left it (its lets dissolved into their readers), handed to
     *  {@code env}'s step and taken back checked -- its type intact, no user call written into it, no call left of a
     *  function whose value the core does not compute (refused by name). The rows of each plan handle the step answered
     *  as data ({@link TypedPlanHandleRows}) are registered by the planner under the handle's scope, the handle's call
     *  put back; a handle the step left standing is registered as met with no rows. A handle met again is answered the
     *  same, or refused by name: the planner keeps one answer a scope. The step's one call: its contract is its
     *  signature, a statement in and a statement out. */
    public static List<TypedSpec> afterInlining(List<TypedSpec> body, SpecCompiler specs, PlanEnv env) {
        for (int i = 0; i < body.size(); i++) {
            TypedSpec statement = body.get(i);
            TypedSpec back = env.afterInlining().statement(statement, body, specs, env);
            if (back != statement) {
                if (!back.info().equals(statement.info())) {
                    throw new IllegalStateException("the step after inlining changed a statement's type, "
                            + statement.info() + " to " + back.info() + ": it answers a call in place, its type kept");
                }
                if (holdsAUserCall(back) && !holdsAUserCall(statement)) {
                    throw new IllegalStateException("the step after inlining wrote a user call into a statement the"
                            + " inliner had none left in");
                }
            }
            java.util.Set<String> answered = new java.util.HashSet<>();
            back = NativeDispatch.stage(back, n -> {
                if (n instanceof TypedPlanHandleRows rows) {
                    String scope = com.legend.plan.PlanRows.scopeId(rows.handle());
                    register(scope, rows.rows(), env);
                    answered.add(scope);
                    return rows.handle();
                }
                return n;
            });
            // a plan handle still standing the step met and left: its reads keep their walls
            NativeDispatch.stage(back, n -> {
                if (isAPlanHandle(n) && !answered.contains(com.legend.plan.PlanRows.scopeId((TypedNativeCall) n))) {
                    register(com.legend.plan.PlanRows.scopeId((TypedNativeCall) n), NO_ROWS, env);
                }
                return n;
            });
            refuseAny(back, false);
            body.set(i, back);
        }
        return body;
    }

    /** {@code rows} registered for the plan handle {@code scope}, where none is; where the scope holds an answer, the
     *  same answer, or a refusal by name (a handle answered two ways would read one or the other by the order the
     *  planner met it). */
    private static void register(String scope, java.util.Map<String, List<List<String>>> rows, PlanEnv env) {
        java.util.Map<String, List<List<String>>> held = env.planRows().get(scope);
        if (held == null) {
            env.planRows().put(scope, rows);
        } else if (held == NO_ROWS ? rows != NO_ROWS : rows == NO_ROWS || !held.equals(rows)) {
            throw new IllegalStateException("the step after inlining answered the plan handle " + scope
                    + " two ways (" + (held == NO_ROWS ? "no rows" : "rows") + ", then "
                    + (rows == NO_ROWS ? "no rows" : "other rows") + "): a handle is answered the same wherever the"
                    + " planner meets it");
        }
    }

    /** The plan handles' rows the resolver reads: {@code planRows} without the handles met with no rows. */
    static java.util.Map<String, java.util.Map<String, List<List<String>>>> registeredRows(
            java.util.Map<String, java.util.Map<String, List<List<String>>>> planRows) {
        java.util.Map<String, java.util.Map<String, List<List<String>>>> out = new java.util.LinkedHashMap<>();
        planRows.forEach((scope, rows) -> {
            if (rows != NO_ROWS) {
                out.put(scope, rows);
            }
        });
        return out;
    }

    /** The rows registered for the plan handle {@code handle}, met where the resolver reads it ({@code
     *  PlanAllocations.registerHandleRows}, the resolver's registrar): the step's answer, or none where the step met it
     *  and left it standing; a handle the planner's one point never met -- no step answered it -- refused by name
     *  ({@link #refusal}: register S427). */
    static java.util.@com.legend.base.Nullable Map<String, List<List<String>>> rowsOf(TypedNativeCall handle,
            PlanEnv env) {
        java.util.Map<String, List<List<String>>> held = env.planRows().get(com.legend.plan.PlanRows.scopeId(handle));
        if (held == null) {
            throw refusal();
        }
        return held == NO_ROWS ? null : held;
    }

    /** Whether a plan handle stands in {@code n} (outside the arguments of a call that owns their evaluation, where the
     *  step is not handed them). */
    static boolean holdsAPlanHandle(TypedSpec n) {
        return holds(n, StepAfterInlining::isAPlanHandle);
    }

    /** Whether {@code n} holds a call the step after inlining answers -- a function whose value the core does not
     *  compute, a plan handle's included -- outside the arguments of a call that owns their evaluation: what must reach
     *  the step with its arguments bound (a quantified assert over one is unrolled, never a vector whose element is a
     *  row; the one-seam program's build B, 2026-12-04). */
    public static boolean holdsAnAnswer(TypedSpec n) {
        return holds(n, c -> noValueOfTheCores(c, true));
    }

    private static boolean holds(TypedSpec n, java.util.function.Predicate<TypedSpec> what) {
        boolean[] holds = {false};
        NativeDispatch.stage(n, c -> {
            holds[0] |= what.test(c);
            return c;
        });
        return holds[0];
    }

    private static boolean isAPlanHandle(TypedSpec n) {
        return n instanceof TypedNativeCall nc && PlatformTypes.EXECUTION_PLAN.equals(nc.callee().qualifiedName());
    }

    /** The refusal by name of a call of a function whose value the core does not compute (register S427). */
    public static com.legend.error.NotImplementedException refusal() {
        return new com.legend.error.NotImplementedException("legend-engine's plan-text functions (toSQLString,"
                + " toSQLStringPretty, toNonExecutableSQLString, planToString, planToStringWithoutFormatting,"
                + " executionPlan and the DDL text generators) are not a user's to call: legend-engine refuses a"
                + " query or a model that calls one when it compiles it (\"Function does not exist\"), and so does"
                + " this door");
    }

    /** Whether {@code call} is one of the functions whose value the core does not compute: a plan text, a DDL text, or
     *  ({@code handles}) a plan handle. */
    public static boolean noValueOfTheCores(TypedSpec call, boolean handles) {
        return NativeDispatch.RoutineCall.routineOf(call).isPresent()
                || call instanceof TypedNativeCall nc && (NativeFn.DdlStatement.of(nc.callee().id()).isPresent()
                        || handles && PlatformTypes.EXECUTION_PLAN.equals(nc.callee().qualifiedName()));
    }

    /** A call in {@code n} of a function whose value the core does not compute ({@code handles}: a plan handle's too)
     *  refused by name, through the one staging walk (a call that owns its arguments' evaluation is left whole: they
     *  are handed out where it plans them). */
    private static void refuseAny(TypedSpec n, boolean handles) {
        NativeDispatch.stage(n, c -> {
            if (noValueOfTheCores(c, handles)) {
                throw refusal();
            }
            return c;
        });
    }

    private static boolean holdsAUserCall(TypedSpec n) {
        if (n instanceof TypedUserCall) {
            return true;
        }
        for (TypedSpec c : n.children()) {
            if (holdsAUserCall(c)) {
                return true;
            }
        }
        return false;
    }
}
