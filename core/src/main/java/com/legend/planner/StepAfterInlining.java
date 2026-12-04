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
 * signature (the hook rules, HookRulingTest). Three planner roads reach the point (the one-seam program's build B,
 * 2026-12-04): a statement ({@code ProductStatements}; a let that binds a plan handle among them, at the let's turn,
 * {@code PlanMaker}), a judged side ({@code BodyPlanner.stagedSide}) and a helper's
 * assert root ({@code BodyPlanner.stagedRoot}); until then five, two of which asked the step again what it had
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

    /** A plan handle's answer as the planner holds it under the handle's scope: the handle the step answered, and its
     *  rows ({@code none}: the step met it and left it standing -- the harness's own tolerance, its reads keep their
     *  walls -- never handed to the resolver, {@link #registeredRows}). A map of the rows, so the resolver reads it as
     *  any rows; the handle, so a handle met again is answered once (the one-seam program's build B's audit, P1). */
    private static final class Answer extends java.util.AbstractMap<String, List<List<String>>> {
        private final TypedNativeCall handle;
        private final java.util.Map<String, List<List<String>>> rows;
        private final boolean none;
        /** The answer as the step returned it, handed again where the handle is met again (null: none). */
        private final @com.legend.base.Nullable TypedPlanHandleRows returned;

        private Answer(TypedNativeCall handle, java.util.Map<String, List<List<String>>> rows, boolean none,
                @com.legend.base.Nullable TypedPlanHandleRows returned) {
            this.handle = handle;
            this.rows = rows;
            this.none = none;
            this.returned = returned;
        }

        @Override
        public java.util.Set<Entry<String, List<List<String>>>> entrySet() {
            return rows.entrySet();
        }
    }

    /** THE PLANNER'S ONE POINT AFTER INLINING (the one-seam program's build B, 2026-12-04): each statement of
     *  {@code body}, a body as the planner's inliner left it (its lets dissolved into their readers), handed to
     *  {@code env}'s step and taken back checked -- its type intact, no user call written into it, no call left of a
     *  function whose value the core does not compute (refused by name). The rows of each plan handle the step answered
     *  as data ({@link TypedPlanHandleRows}) are registered by the planner under the handle's scope, the handle's call
     *  put back; a handle the step left standing is registered as met with no rows. A handle met again as the same call
     *  is handed answered, never computed again; one place met with other arguments, the plans differing, is refused by
     *  name. The step's one call, reached three ways (ProductStatements#prepared, BodyPlanner#stagedSide,
     *  BodyPlanner#stagedRoot) and at a let's turn ({@link #atALetsTurn}): its contract is its signature, a statement
     *  in and a statement out. */
    public static List<TypedSpec> afterInlining(List<TypedSpec> body, SpecCompiler specs, PlanEnv env) {
        for (int i = 0; i < body.size(); i++) {
            TypedSpec statement = body.get(i);
            // a plan handle the planner already holds an answer for, met as the same call, is handed the answer the
            // step returned for it: the step leaves an answer standing, so a handle's plan is computed once (the build's
            // audit, P1; a handle whose plan the step could not build is asked again)
            TypedSpec handed = NativeDispatch.stage(statement, n -> isAPlanHandle(n)
                    && env.planRows().get(com.legend.plan.PlanRows.scopeId((TypedNativeCall) n)) instanceof Answer a
                    && a.returned != null && a.handle.equals(n) ? a.returned : n);
            TypedSpec back = env.afterInlining().statement(handed, body, specs, env);
            if (back != handed) {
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
                    register(scope, new Answer(rows.handle(), rows.rows(), false, rows), env);
                    answered.add(scope);
                    return rows.handle();
                }
                return n;
            });
            // a plan handle still standing the step met and left: its reads keep their walls
            NativeDispatch.stage(back, n -> {
                if (isAPlanHandle(n) && !answered.contains(com.legend.plan.PlanRows.scopeId((TypedNativeCall) n))) {
                    register(com.legend.plan.PlanRows.scopeId((TypedNativeCall) n),
                            new Answer((TypedNativeCall) n, java.util.Map.of(), true, null), env);
                }
                return n;
            });
            refuseAny(back, false);
            body.set(i, back);
        }
        return body;
    }

    /** THE PLAN HANDLES A LET BINDS, at the let's turn (Pure evaluates a let, read or not): each standing in {@code
     *  value}, its arguments bound through {@code lets}, handed alone to the planner's one point ({@link
     *  #afterInlining}), so the product refuses it by name where it is written and the harness's answer is registered
     *  once. The planner calls it for a let no later statement reads (one that is read reaches the one point where it
     *  is read: never twice); the test runner's judges hand theirs at the let's turn, their errors held as theirs. */
    public static void atALetsTurn(TypedSpec value, List<TypedSpec> lets, SpecCompiler specs, PlanEnv env) {
        List<TypedSpec> handles = new java.util.ArrayList<>();
        NativeDispatch.stage(value, n -> {
            if (isAPlanHandle(n)) {
                handles.add(n.mapChildren(a -> com.legend.compiler.spec.typed.Lets.bound(a, lets)));
            }
            return n;
        });
        afterInlining(handles, specs, env);
    }

    /** {@link #atALetsTurn} for each let of {@code statements} (all but the last) that binds a plan handle no later
     *  statement reads: the lets a statement's inliner drops. */
    static void atUnreadLets(List<TypedSpec> statements, SpecCompiler specs, PlanEnv env) {
        for (int k = 0; k < statements.size() - 1; k++) {
            if (statements.get(k) instanceof com.legend.compiler.spec.typed.TypedLet l && holdsAPlanHandle(l.value())
                    && !readLater(l.name(), statements, k)) {
                atALetsTurn(l.value(), statements.subList(0, k), specs, env);
            }
        }
    }

    /** Whether a statement after {@code i} of {@code body} reads the let {@code name}, itself read: a let no later
     *  statement reads reads nothing (a lambda's parameter of that name counts as a read: the step then meets the handle
     *  where it is read, or nowhere -- never twice). */
    static boolean readLater(String name, List<TypedSpec> body, int i) {
        java.util.Set<String> live = new java.util.HashSet<>();
        for (int j = body.size() - 1; j > i; j--) {
            TypedSpec s = body.get(j);
            if (s instanceof com.legend.compiler.spec.typed.TypedLet l && j < body.size() - 1
                    && !live.contains(l.name())) {
                continue;
            }
            collectReads(s, live);
        }
        return live.contains(name);
    }

    private static void collectReads(TypedSpec n, java.util.Set<String> into) {
        if (n instanceof com.legend.compiler.spec.typed.TypedVariable v) {
            into.add(v.name());
        }
        for (TypedSpec c : n.children()) {
            collectReads(c, into);
        }
    }

    /** {@code answer} registered for the plan handle {@code scope}, where none is; where the scope holds an answer, the
     *  same one, or a refusal by name: one place in the source written with different arguments (a function's
     *  {@code executionPlan} inlined at two calls, an assert over a list unrolled per element) answers one plan a
     *  place -- the planner holds a handle's rows by where it is written. */
    private static void register(String scope, Answer answer, PlanEnv env) {
        java.util.Map<String, List<List<String>>> held = env.planRows().get(scope);
        if (held == null) {
            env.planRows().put(scope, answer);
            return;
        }
        if (held instanceof Answer h && h.none == answer.none && h.rows.equals(answer.rows)) {
            return;
        }
        if (held instanceof Answer h && !h.handle.equals(answer.handle)) {
            throw new com.legend.error.NotImplementedException("executionPlan written at " + scope + " is met with"
                    + " different arguments (a function that calls it inlined at two calls, or an assert over a list"
                    + " unrolled per element), and the two plans differ: a plan handle's nodes are read by where it is"
                    + " written, so one place cannot answer two plans");
        }
        throw new IllegalStateException("the step after inlining answered the plan handle " + scope + " two ways"
                + " for one call: a step answers a call the same wherever the planner meets it");
    }

    /** The plan handles' rows the resolver reads: {@code planRows} without the handles met with no rows. */
    static java.util.Map<String, java.util.Map<String, List<List<String>>>> registeredRows(
            java.util.Map<String, java.util.Map<String, List<List<String>>>> planRows) {
        java.util.Map<String, java.util.Map<String, List<List<String>>>> out = new java.util.LinkedHashMap<>();
        planRows.forEach((scope, rows) -> {
            if (!(rows instanceof Answer a && a.none)) {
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
        return held instanceof Answer a && a.none ? null : held;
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
