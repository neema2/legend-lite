// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.TypedQuery;
import com.legend.base.Nullable;
import com.legend.builtin.NativeFn;
import com.legend.compiler.element.type.PlatformTypes;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.NativeDispatch;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.typed.ExecutionContext;
import com.legend.compiler.spec.typed.Lets;
import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedLambda;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedPackageableRef;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.planner.PlanEnv;
import com.legend.planner.QueryParameters;
import com.legend.sql.dialect.SqlDialect;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * THE PLAN-TEXT ANSWERS, STAGED BY THE TEST PLANNER (C07b of the one-edition census; its map of 2026-12-03, piece B: the
 * rule that nothing for legend-engine's tests is inside the core). legend-engine's tests read plans as text -- a
 * {@code toSQLString} or {@code planToString} call, a deprecated {@code toDDL} statement, an {@code executionPlan}
 * handle's nodes -- which no user calls (every query door refuses them, register S427). Where the tests' harness
 * installed its answers ({@link PlanningOptions#upstreamPlans}), the test planner replaces each call with its text, and
 * computes each handle's rows, BEFORE the core plans the body: the core's planner answers none of these functions and
 * refuses any call it still meets by name ({@code planner.NoPlanTexts}). Where none is installed, the body is left as
 * it is and the core refuses.
 *
 * <p>Answered where the core answered them until this stage left the core (the spikes' round, 2026-12-03): in the form
 * the planner plans, its helpers inlined. A statement whose helpers reach a call is read through them
 * ({@link ThroughHelpers}, the print door's reading); an assert's sides are left to where its judge plans them, after
 * inlining ({@link #stagedSide}), so a judge that reads a call itself (the SQL-text assert's producer) still meets it.
 */
final class PlanTextStage {

    private PlanTextStage() {
    }

    /** {@code body} with every plan-text call replaced by its text, and the rows of every plan handle it binds, by the
     *  handle's scope ({@code plan.PlanRows.scopeId}): what the body's planning environments start from. */
    record Staged(TypedQuery body, Map<String, Map<String, List<List<String>>>> handleRows,
            @Nullable RuntimeException failure) {

        /** What the core's refusal {@code e} of a plan-text call stands for: where staging a statement failed (the
         *  statement left as written, below), that failure, raised where the core reached the call -- the point the
         *  core's own staging raised it until this stage moved out of the core -- else {@code e} itself. */
        RuntimeException reached(RuntimeException e) {
            if (failure != null && e instanceof com.legend.error.NotImplementedException
                    && java.util.Objects.equals(e.getMessage(), com.legend.planner.NoPlanTexts.refusal().getMessage())) {
                failure.addSuppressed(e);
                return failure;
            }
            return e;
        }
    }

    /** {@code typed} staged with the harness's answers in {@code options}, on {@code runtimeFqn}'s database written in
     *  {@code dialect}; unchanged where no harness answers. */
    static Staged staged(TypedQuery typed, @Nullable String runtimeFqn, SqlDialect dialect, PlanningOptions options) {
        UpstreamPlans plans = options.upstreamPlans();
        if (plans == null || runtimeFqn == null) {
            return new Staged(typed, Map.of(), null);
        }
        PlanEnv env = PlanEnv.of(typed.context(), runtimeFqn, dialect, options.style(), options.features())
                .withOptions(options.options());
        SpecCompiler specs = typed.specs();
        Map<String, NativeDispatch.Routine> routines = routines(plans, specs, env);
        Map<String, Map<String, List<List<String>>>> rows = new LinkedHashMap<>();
        List<TypedSpec> body = typed.body();
        List<TypedSpec> out = new ArrayList<>(body.size());
        boolean changed = false;
        RuntimeException failure = null;
        Map<com.legend.model.FunctionId, Boolean> memo = new java.util.HashMap<>();
        java.util.Set<String> judgesOnly = readByJudgesOnly(body);
        for (int i = 0; i < body.size(); i++) {
            TypedSpec statement = body.get(i);
            List<TypedSpec> letPrefix = List.copyOf(out);
            if (statement instanceof com.legend.compiler.spec.typed.TypedLet let && judgesOnly.contains(let.name())) {
                // a let only asserts read is no statement of the planner's (it is read where each assert's side is
                // planned, after inlining): left as written for its judges, which stage it there (stagedSide), so a
                // judge that reads its producer itself (the SQL-text assert's `assertSameSQL(golden, $sql)`) still
                // meets it (the spikes' round, 2026-12-03: three corpus bodies refused until then)
                handles(statement, letPrefix, specs, env, plans, rows);
                out.add(statement);
                continue;
            }
            TypedSpec staged;
            // a handle's rows the harness's plan model cannot build register nothing (its named refusals); any other
            // failure refuses the body at planning, as it did where the core registered them (DatabaseHalfDe5Test's
            // mapping error, register S393)
            // (read through the test's own helpers first: a handle a helper builds registers its rows too, under its
            // call site, PlanRows.scopeId, whichever form the planner inlines)
            TypedSpec read = throughHelpers(statement, letPrefix, i, specs, memo);
            handles(read, letPrefix, specs, env, plans, rows);
            try {
                staged = stage(read, letPrefix, routines, plans, env, specs);
            } catch (RuntimeException e) {
                // a statement whose answer cannot be written is left as written, its failure kept: the core raises it
                // only where it reaches the call (Staged.reached), as its own staging did, so a body the core refuses
                // earlier for another reason is refused for that one, as before (the spike's round, 2026-12-03)
                staged = statement;
                if (failure == null) {
                    failure = e;
                }
            }
            changed |= staged != statement;
            out.add(staged);
        }
        return new Staged(changed ? typed.withBody(out) : typed, rows, failure);
    }

    /** The routine table of the plan-text natives (the catalog's JAVA_ROUTINE rows), each answered by the harness. */
    static Map<String, NativeDispatch.Routine> routines(UpstreamPlans plans, SpecCompiler specs, PlanEnv env) {
        Map<String, NativeDispatch.Routine> table = new LinkedHashMap<>();
        for (NativeFn.JavaRoutine routine : NativeFn.JavaRoutine.values()) {
            table.put(routine.fqn(), (call, letPrefix) -> plans.routineText(routine, call, letPrefix, specs, env));
        }
        return table;
    }

    /** {@code s} with each plan-text call and each deprecated {@code toDDL} statement outside an assert's sides
     *  replaced by its text (bottom-up, as the core's staging walked: a call whose arguments' evaluation it owns, an
     *  {@code assertError}'s, is not entered). */
    private static TypedSpec stage(TypedSpec s, List<TypedSpec> letPrefix, Map<String, NativeDispatch.Routine> routines,
            UpstreamPlans plans, PlanEnv env, SpecCompiler specs) {
        if (judged(s) || s instanceof TypedNativeCall co
                && NativeFn.ContextOwner.of(co.callee().id()).isPresent()) {
            return s;
        }
        TypedSpec n = s.mapChildren(c -> stage(c, letPrefix, routines, plans, env, specs));
        if (NativeDispatch.RoutineCall.routineOf(n).isPresent()) {
            return NativeDispatch.stage(n, letPrefix, routines);
        }
        if (n instanceof TypedNativeCall ds && NativeFn.DdlStatement.of(ds.callee().id()).isPresent()) {
            return new TypedCString(plans.ddlText(ds, env), ds.info());
        }
        return n;
    }

    /** The lets of {@code body} read, directly or through another let, by asserts ({@link #judged}) alone: never by a
     *  statement the planner plans itself, nor by a let no statement reads (the planner plans that one as a
     *  statement, {@code TestPlanner.withUnreadLets}). */
    private static java.util.Set<String> readByJudgesOnly(List<TypedSpec> body) {
        java.util.Set<String> byJudges = new java.util.HashSet<>();
        java.util.Set<String> byPlanner = new java.util.HashSet<>();
        for (int i = 0; i < body.size(); i++) {
            TypedSpec statement = body.get(i);
            List<TypedSpec> before = body.subList(0, i);
            java.util.Set<String> read = new java.util.HashSet<>();
            for (TypedSpec let : ThroughHelpers.letsRead(statement, before)) {
                read.add(((com.legend.compiler.spec.typed.TypedLet) let).name());
            }
            if (statement instanceof com.legend.compiler.spec.typed.TypedLet let) {
                if (!readLater(let.name(), body.subList(i + 1, body.size()))) {
                    byPlanner.add(let.name());
                    byPlanner.addAll(read);
                }
            } else if (judged(statement)) {
                byJudges.addAll(read);
            } else {
                byPlanner.addAll(read);
            }
        }
        byJudges.removeAll(byPlanner);
        return byJudges;
    }

    /** Whether a statement of {@code after} reads {@code name}. */
    private static boolean readLater(String name, List<TypedSpec> after) {
        for (TypedSpec s : after) {
            if (com.legend.compiler.spec.typed.FreeVars.of(
                    s instanceof com.legend.compiler.spec.typed.TypedLet let ? let.value() : s).contains(name)) {
                return true;
            }
        }
        return false;
    }

    /** An assert, or a call of the test's own that answers a Boolean (an assert helper's answer): its sides are
     *  planned by its judge, which inlines them and stages them there ({@link #stagedSide}); the core's own staging
     *  never reached them either (they were never the planner's statements). */
    static boolean judged(TypedSpec s) {
        return s instanceof TypedNativeCall nc && NativeFn.Verdict.of(nc.callee().id()).isPresent()
                || s instanceof com.legend.compiler.spec.typed.TypedUserCall
                        && s.info().type() == Type.Primitive.BOOLEAN;
    }

    /** {@code statement} as the planner plans it where it reaches a plan-text call only through a helper of the test's
     *  own outside an assert's sides ({@link ThroughHelpers}: asked in the form the planner reads, handed in the form
     *  read alone); else as written. */
    private static TypedSpec throughHelpers(TypedSpec statement, List<TypedSpec> before, int at, SpecCompiler specs,
            Map<com.legend.model.FunctionId, Boolean> memo) {
        TypedSpec value = statement instanceof com.legend.compiler.spec.typed.TypedLet let ? let.value() : statement;
        if (judged(value) || !com.legend.compiler.spec.StatementEffects.reaches(value, PlanTextStage::isPlanText, specs,
                memo) || holdsOutsideHelpers(value)) {
            return statement;
        }
        TypedSpec asPlanned = ThroughHelpers.asPlanned(statement, before, at, specs);
        if (asPlanned == null || !holdsOutsideHelpers(asPlanned)) {
            return statement;
        }
        TypedSpec alone = ThroughHelpers.alone(statement, at, specs);
        return alone == null ? statement : alone;
    }

    /** Whether {@code s} holds a plan-text call outside an assert's sides, a helper's body unread. */
    private static boolean holdsOutsideHelpers(TypedSpec s) {
        if (judged(s)) {
            return false;
        }
        if (isPlanText(s)) {
            return true;
        }
        for (TypedSpec c : s.children()) {
            if (holdsOutsideHelpers(c)) {
                return true;
            }
        }
        return false;
    }

    /** A plan-text call, a DDL statement, or a plan handle (whose rows this stage computes). */
    private static boolean isPlanText(TypedSpec s) {
        return NativeDispatch.RoutineCall.routineOf(s).isPresent()
                || s instanceof TypedNativeCall ds && (NativeFn.DdlStatement.of(ds.callee().id()).isPresent()
                        || PlatformTypes.EXECUTION_PLAN.equals(ds.callee().qualifiedName()));
    }

    /** An assert's side, inlined by its judge ({@code planner.BodyPlanner.inlinedSide}), with every plan-text call and
     *  DDL statement in it answered by the tests' harness, where one is installed: where the core's own staging answered
     *  a side until this stage left the core (the spikes' round, 2026-12-03). A call no harness answers is left for the
     *  core to refuse by name. */
    static List<TypedSpec> stagedSide(List<TypedSpec> inlined, @Nullable UpstreamPlans plans, SpecCompiler specs,
            PlanEnv env) {
        if (plans == null) {
            return inlined;
        }
        // the rows of every plan handle the inlined side builds (a helper's too), into the side's planning environment,
        // as the core registered them from an inlined body until they left it
        for (int i = 0; i < inlined.size(); i++) {
            handles(inlined.get(i), inlined.subList(0, i), specs, env, plans, env.planRows());
        }
        Map<String, NativeDispatch.Routine> routines = routines(plans, specs, env);
        final List<TypedSpec> stageEnv = inlined;
        inlined.replaceAll(b -> sideDdl(NativeDispatch.stage(b, stageEnv, routines), plans, env));
        return inlined;
    }

    private static TypedSpec sideDdl(TypedSpec s, UpstreamPlans plans, PlanEnv env) {
        if (s instanceof TypedNativeCall ds && NativeFn.DdlStatement.of(ds.callee().id()).isPresent()) {
            return new TypedCString(plans.ddlText(ds, env), ds.info());
        }
        return s.mapChildren(c -> sideDdl(c, plans, env));
    }

    /** The rows of every {@code executionPlan} handle in {@code s}, under its scope as written and as its arguments
     *  bind through the let prefix; a plan the harness's plan model cannot build registers nothing (the handle stays
     *  symbolic and its reads keep their walls), as the planner had registered them. */
    private static void handles(TypedSpec s, List<TypedSpec> letPrefix, SpecCompiler specs, PlanEnv env,
            UpstreamPlans plans, Map<String, Map<String, List<List<String>>>> rows) {
        if (s instanceof TypedNativeCall pn && PlatformTypes.EXECUTION_PLAN.equals(pn.callee().qualifiedName())) {
            String scope = com.legend.plan.PlanRows.scopeId(pn);
            if (!rows.containsKey(scope)) {
                List<TypedSpec> bound = new ArrayList<>();
                for (TypedSpec a : pn.args()) {
                    bound.add(Lets.bound(a, letPrefix));
                }
                TypedNativeCall pnBound = (TypedNativeCall) pn.withChildren(bound);
                try {
                    var r = plans.planRows(scope, pnBound, timeZone(pnBound, letPrefix), mapping(pnBound),
                            enumParameters(pnBound), specs, env);
                    rows.put(scope, r);
                    rows.put(com.legend.plan.PlanRows.scopeId(pnBound), r);
                } catch (com.legend.error.NotImplementedException | com.legend.sql.DialectCapability
                        | com.legend.lowering.Lowerer.IsolationWall e) {
                    // the plan model's named refusals alone (C5-J item 4, 2026-11-15, G7); the raw-SQL refusal fails
                    // the body by name
                    if (com.legend.planner.QueryDoor.isRawSqlRefusal(e)) {
                        throw e;
                    }
                }
            }
        }
        for (TypedSpec c : s.children()) {
            handles(c, letPrefix, specs, env, plans, rows);
        }
    }

    /** The execution context's time zone of an {@code executionPlan} call (its third argument), or null. */
    private static @Nullable String timeZone(TypedNativeCall pep, List<TypedSpec> letPrefix) {
        return pep.args().size() > 2
                ? ExecutionContext.reader().bind(v -> Lets.bound(v, letPrefix))
                        .read(Optional.empty(), pep.args().get(2)).timeZone()
                : null;
    }

    /** The query's mapping of an {@code executionPlan} call (its second argument, a bare reference), or null. */
    private static @Nullable String mapping(TypedNativeCall pep) {
        return pep.args().get(0) instanceof TypedLambda && pep.args().size() > 1
                && pep.args().get(1) instanceof TypedPackageableRef pmr ? pmr.fullPath() : null;
    }

    /** The enumerations of the query's enum-typed parameters, in declaration order (none without a mapping). */
    private static List<String> enumParameters(TypedNativeCall pep) {
        List<String> out = new ArrayList<>();
        if (mapping(pep) != null && pep.args().get(0) instanceof TypedLambda plam) {
            for (QueryParameters.Declared prm : QueryParameters.of(plam)) {
                if (prm.type() instanceof Type.EnumType et) {
                    out.add(et.fqn());
                }
            }
        }
        return out;
    }
}
