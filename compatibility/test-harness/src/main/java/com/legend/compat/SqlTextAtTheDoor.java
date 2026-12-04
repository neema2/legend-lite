// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.TypedQuery;
import com.legend.base.Nullable;
import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedJudgedAtEdge;
import com.legend.compiler.spec.typed.TypedLambda;
import com.legend.compiler.spec.typed.TypedLet;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedPackageableRef;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedUserCall;
import com.legend.testexecutionplan.Extension;
import com.legend.testexecutionplan.HostJudgment;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * SPIKE E (throwaway): AN SQL-TEXT ASSERT RECOGNISED ONCE, AT THE DOOR. The door's one rewrite of a test body, before
 * the body is planned, after the print rule's ({@link UpstreamPrints#marked}): an assert that compares legend-engine's
 * SQL text with ours is replaced, where it stands, by one generic node ({@link TypedJudgedAtEdge}) that says, as data,
 * the sides to plan -- the golden and our text (compared), our rows and the page population (read by the edge on demand)
 * -- and the edge's own record ({@link Judged}), which the planners carry and never read. The test planner plans the
 * node as it plans any assert's sides ({@code AssertVerdicts.planJudgedAtEdge}); at the verdict the run hands the edge
 * the two texts, the demand's planned facts and a reader of the demand ({@link #judged}).
 *
 * <p>STAGE 2 claims ONE shape, the commonest: {@code assertEquals(golden, sqlRemoveFormatting($result))} (or
 * {@code sql($result)}) at a body's root, no caller's message, the golden a literal or a let of one, the result an
 * {@code execute(...)} frame let, the first statement read, the frame's query with no statement lets, no population or
 * in-list temp golden. Everything else is left as written, for the old arm.
 */
public final class SqlTextAtTheDoor {

    private SqlTextAtTheDoor() {
    }

    /** SPIKE E4 EXPERIMENT (the orchestrator's, 2026-12-04, for the two system-routed tests; throwaway): true, a node
     *  carries no text of ours (the golden and our rows alone, as spike E's pricing run had it) and the door drops the
     *  lets nothing reads any more (those with no effect). */
    static final boolean NO_TEXT_OF_OURS = false;

    /**
     * THE EDGE'S RECORD OF ONE SQL-TEXT ASSERT, MADE AT THE DOOR: what {@link Appeal} and {@link EngineTextJudgment}
     * carry, but for what only planning knows -- each demand side's shape or failure and the target they read, which the
     * planner hands over in the judgment ({@link HostJudgment.EdgeJudged#reads}, {@code on}).
     *
     * @param name         the assert's name in the failure's words (the arm's)
     * @param golden       the golden text, its chained-plan warning stripped
     * @param population   whether the demand's second side is the page population
     * @param mappingFqn   the mapping our rows go through
     * @param classFqn     the root class
     * @param gates        the replay facts
     * @param seed         the in-list seed, or none
     * @param enums        the enumerations our rows may hold, decoded under the mapping: the frame query's enumeration
     *                     types and the root class's (a superset; the verdict keeps those the rows' shape holds)
     */
    record Judged(String name, @Nullable String golden, boolean strip, boolean population, @Nullable String mappingFqn,
            @Nullable String classFqn, boolean extentSubset, boolean ordered, @Nullable List<String> sortKeys,
            Appeal.@Nullable InListSeed seed, Appeal.Enums enums, @Nullable Map<String, String> spellings,
            @Nullable Map<String, List<String>> planBindings, @Nullable String contract,
            List<Appeal.TempTable> temps)
            implements TypedJudgedAtEdge.Judgment, Extension {
        // SPIKE E4: {@code temps}, the named in-list temps the golden reads (the arm's population temp route)
        Judged {
            temps = List.copyOf(temps);
        }

        Judged(String name, @Nullable String golden, boolean strip, boolean population, @Nullable String mappingFqn,
                @Nullable String classFqn, boolean extentSubset, boolean ordered, @Nullable List<String> sortKeys,
                Appeal.@Nullable InListSeed seed, Appeal.Enums enums, @Nullable Map<String, String> spellings,
                @Nullable Map<String, List<String>> planBindings, @Nullable String contract) {
            this(name, golden, strip, population, mappingFqn, classFqn, extentSubset, ordered, sortKeys, seed, enums,
                    spellings, planBindings, contract, List.of());
        }
        // SPIKE E4 (a): {@code contract}, a written dialect the reference cannot replay (the arm's foreign-dialect
        // residue: the text is the contract, no rows read), or none
        Judged(String name, @Nullable String golden, boolean strip, boolean population, @Nullable String mappingFqn,
                @Nullable String classFqn, boolean extentSubset, boolean ordered, @Nullable List<String> sortKeys,
                Appeal.@Nullable InListSeed seed, Appeal.Enums enums, @Nullable Map<String, String> spellings,
                @Nullable Map<String, List<String>> planBindings) {
            this(name, golden, strip, population, mappingFqn, classFqn, extentSubset, ordered, sortKeys, seed, enums,
                    spellings, planBindings, null);
        }
    }

    /** {@code typed} with each SQL-text assert this door claims replaced by its node; the query itself where none. */
    public static TypedQuery marked(TypedQuery typed) {
        List<TypedSpec> body = typed.body();
        List<TypedSpec> out = new ArrayList<>(body.size());
        List<TypedSpec> lets = new ArrayList<>();
        boolean changed = false;
        for (TypedSpec statement : body) {
            if (!(statement instanceof TypedLet)) {
                // SPIKE E4 (a): a map over a WRITTEN list whose lambda ends in an SQL-text assert, unrolled here
                List<TypedSpec> unrolled = unrolledOrNull(statement, lets, typed);
                if (unrolled != null) {
                    out.addAll(unrolled);
                    changed = true;
                    continue;
                }
            }
            TypedSpec r = statement instanceof TypedLet ? statement : judgedOrNull(statement, lets, typed);
            if (r == null && statement instanceof TypedUserCall dual && dual.args().size() == 3
                    && com.legend.compiler.element.type.PlatformTypes.ASSERT_EQUALS_DUAL_GOLDEN.equals(
                            dual.callee().qualifiedName())) {
                // SPIKE E4 (final): a dual golden the door does not claim is the function's own meaning on our H2,
                // assertEquals(upgraded, actual) -- the rewrite the test planner made where the arm declined it
                // (AssertVerdicts.planHost's "the arm is TOTAL"), reached there only through the arm's isRoot gate
                r = com.legend.compiler.spec.AssertConditions.assertEqualsOf(dual.args().get(1), dual.args().get(2),
                        typed.specs());
            }
            if (r == null) {
                r = statement;
            }
            changed |= r != statement;
            out.add(r);
            if (statement instanceof TypedLet) {
                lets.add(statement);
            }
        }
        return changed ? typed.withBody(NO_TEXT_OF_OURS ? withoutUnreadLets(out, typed.specs()) : out) : typed;
    }

    /** SPIKE E4 EXPERIMENT: {@code body} without each let nothing after it reads (a node read through its compared
     *  sides, its rows, their lets and its message) whose value has no database effect, to a fixed point. */
    private static List<TypedSpec> withoutUnreadLets(List<TypedSpec> body, com.legend.compiler.spec.SpecCompiler specs) {
        java.util.Map<com.legend.model.FunctionId, Boolean> memo = new java.util.HashMap<>();
        List<TypedSpec> kept = new ArrayList<>(body);
        boolean again = true;
        while (again) {
            again = false;
            Set<String> live = new java.util.HashSet<>();
            for (int i = kept.size() - 1; i >= 0; i--) {
                TypedSpec st = kept.get(i);
                if (i < kept.size() - 1 && st instanceof TypedLet let && !live.contains(let.name())
                        && !com.legend.compiler.spec.StatementEffects.containsEffect(let.value(), specs, memo)) {
                    System.err.println("[e4-exp] dropped unread let " + let.name());
                    kept.remove(i);
                    again = true;
                    continue;
                }
                if (st instanceof TypedLet let) {
                    live.remove(let.name());
                }
                live.addAll(com.legend.compiler.spec.typed.FreeVars.of(st));
                if (st instanceof TypedJudgedAtEdge j) {
                    live.addAll(com.legend.compiler.spec.typed.FreeVars.of(j.demand()));
                    live.addAll(com.legend.compiler.spec.typed.FreeVars.of(j.demandLets()));
                    live.addAll(com.legend.compiler.spec.typed.FreeVars.of(j.lets()));
                }
            }
        }
        return kept;
    }

    /** The lets a statement's planning reads as its prefix: the frame lets ({@code execute(...)}'s results) are the
     *  planner's frames, never its let prefix. */
    private static List<TypedSpec> prefixOf(List<TypedSpec> lets) {
        List<TypedSpec> out = new ArrayList<>(lets.size());
        for (TypedSpec s : lets) {
            TypedSpec rhs = com.legend.planner.LetPlanner.rhs((TypedLet) s);
            if (rhs instanceof TypedNativeCall nc && com.legend.builtin.NativeFn.Handle.runsAFrame(nc.callee().id())) {
                continue;
            }
            out.add(s);
        }
        return out;
    }

    /**
     * SPIKE E4 (a): {@code statement} a {@code map} over a list the program WRITES (through the lets; {@code
     * ->distinct() == [true]} around it or not), its lambda lets and then an SQL-text assert: one node per element, in
     * the list's order, each carrying the element's own lets (the parameter bound to the element, the lambda's lets,
     * as the planner's unroll reduces them: {@code AssertConditions.unrolledElement}); null where any element's assert
     * is not a claimed shape (the statement is then left whole).
     */
    private static @Nullable List<TypedSpec> unrolledOrNull(TypedSpec statement, List<TypedSpec> lets,
            TypedQuery typed) {
        TypedSpec inner = com.legend.compiler.spec.AssertConditions.distinctTrueWrapper(statement);
        if (!(inner instanceof com.legend.compiler.spec.typed.TypedMap qm) || qm.mapper().parameters().size() != 1
                || qm.mapper().body().isEmpty()) {
            return null;
        }
        List<TypedSpec> lamBody = qm.mapper().body();
        for (int i = 0; i < lamBody.size() - 1; i++) {
            if (!(lamBody.get(i) instanceof TypedLet)) {
                return null;
            }
        }
        List<TypedSpec> elements = com.legend.compiler.spec.AssertConditions.unrollElements(
                com.legend.compiler.spec.typed.Lets.bound(qm.source(), lets), lets, typed.context());
        if (elements == null || elements.isEmpty()) {
            return null;
        }
        List<TypedSpec> out = new ArrayList<>(elements.size());
        for (TypedSpec element : elements) {
            List<TypedSpec> reduced = com.legend.compiler.spec.AssertConditions.unrolledElement(typed.specs(), lets,
                    qm.mapper(), element, null);
            // the reduction substitutes what it can (an element of a written list usually reduces to its one
            // closed assert); the element's own lets are those it leaves that the body's lets do not bind
            Set<String> bodyNames = new LinkedHashSet<>();
            for (TypedSpec l : lets) {
                bodyNames.add(((TypedLet) l).name());
            }
            List<TypedSpec> own = new ArrayList<>();
            for (TypedSpec r : reduced.subList(0, reduced.size() - 1)) {
                if (!(r instanceof TypedLet rl)) {
                    return null;
                }
                if (!bodyNames.contains(rl.name())) {
                    own.add(r);
                }
            }
            List<TypedSpec> elementLets = new ArrayList<>(lets);
            elementLets.addAll(own);
            TypedSpec judged = judgedOrNull(reduced.get(reduced.size() - 1), elementLets, typed);
            if (!(judged instanceof TypedJudgedAtEdge j) || !j.lets().isEmpty()) {
                return null;
            }
            out.add(own.isEmpty() ? j : j.withLetsAndMessage(own, j.message()));
        }
        return out;
    }

    /** {@code statement}'s node, where it is one of the claimed shapes; null otherwise. */
    private static @Nullable TypedSpec judgedOrNull(TypedSpec statement, List<TypedSpec> lets, TypedQuery typed) {
        com.legend.compiler.spec.SpecCompiler specs = typed.specs();
        List<TypedSpec> prefix = prefixOf(lets);
        if (statement instanceof TypedNativeCall mcall && mcall.args().size() > 2
                && com.legend.builtin.NativeFn.Verdict.of(com.legend.compiler.spec.typed.Calls.calleeIdOf(mcall))
                        .orElse(null) == com.legend.builtin.NativeFn.Verdict.ASSERT_EQUALS) {
            // SPIKE E4 (a): a caller's message: the base overload's node, the message one more side
            com.legend.compiler.spec.AssertMessages.Split split = com.legend.compiler.spec.AssertMessages.split(mcall,
                    specs);
            if (split == null) {
                return null;
            }
            TypedSpec base = judgedOrNull(split.base(), lets, typed);
            return base instanceof TypedJudgedAtEdge j && j.message() == null
                    ? j.withLetsAndMessage(j.lets(), split.message()) : null;
        }
        if (statement instanceof TypedNativeCall call && call.args().size() == 2
                && com.legend.builtin.NativeFn.Verdict.of(com.legend.compiler.spec.typed.Calls.calleeIdOf(call))
                        .orElse(null) == com.legend.builtin.NativeFn.Verdict.ASSERT_EQUALS) {
            TypedSpec n = execRead(call.args(), true, "assertEquals", "assertEquals", listenerOf(call), lets, prefix,
                    typed, call.info());
            return n != null ? n : producer(call, lets, prefix, typed);
        }
        if (statement instanceof TypedUserCall root) {
            String fqn = root.callee().qualifiedName();
            if (com.legend.compiler.element.type.PlatformTypes.ASSERT_SAME_SQL.equals(fqn)) {
                return sameSql(root, lets, prefix, typed);
            }
            if (com.legend.compiler.element.type.PlatformTypes.ASSERT_EQUALS_DUAL_GOLDEN.equals(fqn)) {
                return dualGolden(root, lets, prefix, typed);
            }
        }
        return null;
    }

    /** {@code assertEquals(golden, sqlRemoveFormatting($result))} (or {@code sql($result)}), the first statement, the
     *  frame's values route (the arm's {@code tryArmExecRead}). */
    private static @Nullable TypedSpec execRead(List<TypedSpec> raw, boolean narrow, String name,
            @Nullable String family, String listenerName, List<TypedSpec> lets, List<TypedSpec> prefix,
            TypedQuery typed, com.legend.compiler.element.type.ExprType info) {
        com.legend.compiler.spec.SpecCompiler specs = typed.specs();
        List<TypedSpec> args = narrow ? com.legend.compiler.spec.ExecuteChainAssembly.narrowSideStamps(raw, prefix,
                specs) : raw;
        if (SqlTextVerdicts.findProducer(args.get(0), prefix) != null
                || SqlTextVerdicts.findProducer(args.get(1), prefix) != null) {
            // SPIKE E4: a text producer's equality (assertSameSQL's String overload over a producer among them)
            return producerOver(raw, narrow, listenerName, family, name, prefix, typed, info);
        }
        TypedUserCall r0 = SqlTextVerdicts.findSqlRead(args.get(0), prefix);
        TypedUserCall r1 = SqlTextVerdicts.findSqlRead(args.get(1), prefix);
        if (r0 == null && r1 == null) {
            return planText(args, name, family, listenerName, prefix, typed, info);
        }
        if (r0 != null && r1 != null) {
            return null;
        }
        TypedSpec oursSide = r0 != null ? args.get(0) : args.get(1);
        TypedSpec goldenSide = r0 != null ? args.get(1) : args.get(0);
        TypedUserCall read = java.util.Objects.requireNonNull(r0 != null ? r0 : r1);
        if (!aText(oursSide, true) || !aText(goldenSide, false)) {
            return null;
        }
        return routed(listenerName, family, name, goldenSide, oursSide, read, false, lets, prefix, typed, info);
    }

    /**
     * SPIKE E4: an exec read's statement routes, as the arm routes them ({@code SqlTextVerdicts.statementRoute}, the
     * exec-read and dual-golden tails): golden(k) for k below the frame query's statement lets is let k's own rows (but
     * a population golden at 0), golden(#lets) the main statement, a golden naming an in-list temp the main statement
     * with its population temp, a population golden over a to-many let that let's rows; our text, where k is not 0,
     * our one statement (read at 0). The golden decides the route, so a golden the program does not write as a literal
     * is claimed only where no route depends on it. {@code stripFirst}: the dual golden routes by its stripped golden.
     */
    private static @Nullable TypedSpec routed(String listenerName, @Nullable String family, String name,
            TypedSpec goldenSide, TypedSpec oursSide, TypedUserCall read, boolean stripFirst, List<TypedSpec> lets,
            List<TypedSpec> prefix, TypedQuery typed, com.legend.compiler.element.type.ExprType info) {
        com.legend.compiler.spec.SpecCompiler specs = typed.specs();
        TypedSpec resultArg = read.args().get(0);
        TypedNativeCall ec = frameOf(resultArg, lets, specs);
        if (ec == null) {
            return null;
        }
        Frame fm = frame(ec, prefix, specs);
        TypedPackageableRef mappingRef = ec.args().get(1) instanceof TypedPackageableRef mr ? mr : null;
        String golden = literal(goldenSide, prefix);
        int k = SqlTextVerdicts.readIndex(read);
        List<TypedLet> stmtLets = SqlTextVerdicts.statementLets(fm.query());
        boolean routeOnGolden = k > 0 || !stmtLets.isEmpty()
                || fm.query() instanceof TypedLambda ql && ql.body().size() >= 2;
        if (golden == null && routeOnGolden) {
            return null;   // the golden chooses the route and the door does not read it
        }
        String g = golden == null ? null : stripFirst ? SqlTextReferee.stripChainedPlanWarning(golden) : golden;
        TypedLet let = null;
        if (g != null && SqlTextVerdicts.NAMED_IN_TEMP.matcher(g).find()) {
            let = null;
        } else if (k < stmtLets.size()) {
            if (!(k == 0 && g != null && SqlTextReferee.isPopulationGolden(g))) {
                let = stmtLets.get(k);
            }
        } else if (k != stmtLets.size()) {
            return null;
        }
        TypedSpec ours = k > 0 ? SqlTextReferee.firstStatementRead(read) : oursSide;
        if (let != null) {
            if (mappingRef == null) {
                return null;
            }
            TypedSpec rows = SqlTextReferee.fromWrapped(let.value(), mappingRef, fm.context());
            Frame lf = new Frame(fm.mapping(), let.value().info().type()
                    instanceof com.legend.compiler.element.type.Type.ClassType ct ? ct.fqn() : null,
                    ReplayGates.of(let.value(), prefix), com.legend.testplan.EngineTextPlanning.unpagedRead(rows),
                    fm.query(), fm.context());
            return node(listenerName, family, name, golden, goldenSide, true, ours, rows, lf, prefix, typed, info);
        }
        SqlTextVerdicts.PopulationShape pop = g == null ? null
                : SqlTextVerdicts.populationShape(SqlTextReferee.stripChainedPlanWarning(g), fm.query());
        if (pop != null && pop.rowsRead() != null) {
            if (mappingRef == null) {
                return null;
            }
            TypedSpec rows = SqlTextReferee.fromWrapped(pop.rowsRead(), mappingRef, fm.context());
            Frame pf = new Frame(fm.mapping(), null, ReplayGates.of(pop.rowsRead(), prefix),
                    com.legend.testplan.EngineTextPlanning.unpagedRead(rows), fm.query(), fm.context());
            return node(listenerName, family, name, golden, goldenSide, true, ours, rows, pf, prefix, typed, info);
        }
        TypedJudgedAtEdge n = (TypedJudgedAtEdge) node(listenerName, family, name, golden, goldenSide, true, ours,
                com.legend.compiler.spec.AssertConditions.valuesRead(resultArg), fm, prefix, typed, info);
        return pop == null || pop.temps().isEmpty() ? n : withTemps(n, pop.temps());
    }

    /** SPIKE E4: {@code n} whose golden reads the named in-list temps {@code temps}, materialised by the referee. */
    private static TypedJudgedAtEdge withTemps(TypedJudgedAtEdge n, List<Appeal.TempTable> temps) {
        Judged d = (Judged) n.judgment();
        Judged t = new Judged(d.name(), d.golden(), d.strip(), d.population(), d.mappingFqn(), d.classFqn(),
                d.extentSubset(), d.ordered(), d.sortKeys(), d.seed(), d.enums(), d.spellings(), d.planBindings(),
                d.contract(), temps);
        return new TypedJudgedAtEdge(n.name(), n.family(), n.compared(), n.demand(), n.demandLets(), t, n.info(),
                n.lets(), n.message(), n.context());
    }

    /** A plan's SQL text against its golden ({@code $plan.rootExecutionNode...sqlQuery}, the producer
     *  {@code executionPlan(...)} where the side stands or behind a helper the side calls; the arm's
     *  {@code tryArmPlanText}): our rows the plan lambda's last statement under the referee's parameter bindings and its
     *  leading lets, which the node hands the planner as the demand's lets; what the golden replays is derived from its
     *  text at the verdict. */
    private static @Nullable TypedSpec planText(List<TypedSpec> args, String name, @Nullable String family,
            String listenerName, List<TypedSpec> prefix, TypedQuery typed,
            com.legend.compiler.element.type.ExprType info) {
        com.legend.compiler.spec.typed.TypedNativeCall q0 = SqlTextVerdicts.findPlanProducer(args.get(0), prefix);
        com.legend.compiler.spec.typed.TypedNativeCall q1 = SqlTextVerdicts.findPlanProducer(args.get(1), prefix);
        List<TypedSpec> scope = prefix;
        if (q0 == null && q1 == null && "assertEquals".equals(name)) {
            q0 = SqlTextVerdicts.lookThroughPlanProducer(args.get(0), prefix, typed.specs());
            q1 = SqlTextVerdicts.lookThroughPlanProducer(args.get(1), prefix, typed.specs());
        }
        if ((q0 == null) == (q1 == null)) {
            return null;
        }
        TypedSpec actualSide = q0 != null ? args.get(0) : args.get(1);
        TypedSpec goldenSide = q0 != null ? args.get(1) : args.get(0);
        TypedNativeCall producer = SqlTextVerdicts.findPlanProducer(actualSide, prefix);
        if (producer == null) {
            SqlTextVerdicts.LookThrough lt = SqlTextVerdicts.lookThrough(actualSide, prefix, typed.specs());
            if (lt == null) {
                return null;
            }
            producer = lt.producer();
            scope = lt.scope();
        }
        if (producer.args().isEmpty() || !aText(goldenSide, false) || !aText(actualSide, true)) {
            return null;
        }
        TypedSpec lamArg = producer.args().get(0);
        if (lamArg instanceof com.legend.compiler.spec.typed.TypedVariable lv) {
            TypedLet tl = com.legend.compiler.spec.typed.Lets.binding(scope, lv.name());
            if (tl != null) {
                lamArg = tl.value();
            }
        }
        if (!(lamArg instanceof TypedLambda lam) || lam.body().isEmpty()) {
            return null;
        }
        SqlTextReferee.PlanBindings bindings = SqlTextReferee.refereeBindings(lam);
        if (bindings == null) {
            return null;   // the unbindable plan: a contract, the arm's
        }
        TypedPackageableRef mapping = producer.args().size() >= 2
                && producer.args().get(1) instanceof TypedPackageableRef m ? m : null;
        com.legend.compiler.spec.typed.ExecutionContext planCtx = producer.args().size() >= 3
                ? com.legend.edge.RuntimeContexts.boundContext(producer.args().get(2), scope, typed.specs())
                : com.legend.compiler.spec.typed.ExecutionContext.NONE;
        // the demand's lets: the scope's own where a helper was read through (its lets substituted forward), the
        // referee's bindings, the plan lambda's leading statements
        List<TypedSpec> demandLets = new ArrayList<>();
        if (scope != prefix) {
            demandLets.addAll(scope);
        }
        demandLets.addAll(bindings.lets());
        demandLets.addAll(lam.body().subList(0, lam.body().size() - 1));
        List<TypedSpec> bound = new ArrayList<>(scope);
        bound.addAll(bindings.lets());
        bound.addAll(lam.body().subList(0, lam.body().size() - 1));
        TypedSpec last = lam.body().get(lam.body().size() - 1);
        TypedSpec read = mapping == null ? last : SqlTextReferee.fromWrapped(last, mapping, planCtx);
        Frame fm = new Frame(mapping == null ? null : mapping.fullPath(), SqlTextVerdicts.rootClassFqn(lam),
                ReplayGates.of(last, bound), com.legend.testplan.EngineTextPlanning.unpagedRead(read), lam,
                frameContext(read));
        return node(listenerName, family, name, literal(goldenSide, prefix), goldenSide, false, actualSide, read, fm,
                scope, demandLets.subList(scope != prefix ? scope.size() : 0, demandLets.size()), demandLets,
                bindings, typed, info);
    }

    /** The context of a read's outermost {@code from} (the arm's {@code frameZone}'s carrier), or none. */
    private static com.legend.compiler.spec.typed.ExecutionContext frameContext(TypedSpec read) {
        var froms = com.legend.compiler.spec.typed.ExecutionContext.froms(read);
        return froms.isEmpty() ? com.legend.compiler.spec.typed.ExecutionContext.NONE : froms.get(0).context();
    }

    private static String listenerOf(TypedSpec call) {
        return com.legend.builtin.Comparisons.name(
                java.util.Objects.requireNonNull(com.legend.compiler.spec.typed.Calls.calleeOf(call)));
    }

    /** {@code assertEquals(golden, toSQLString({|q}, mapping, DatabaseType.H2, ext))} (its producer let-bound or in
     *  place; the arm's {@code tryArm}). */
    private static @Nullable TypedSpec producer(TypedNativeCall call, List<TypedSpec> lets, List<TypedSpec> prefix,
            TypedQuery typed) {
        return producerOver(call.args(), true, listenerOf(call), "assertEquals", "assertEquals", prefix, typed,
                call.info());
    }

    /**
     * A text producer's equality ({@code toSQLString} and its kin; the arm's {@code tryArm}) over {@code raw}: the
     * dialect written as an enumeration's value, or (SPIKE E4 (b)) read off a runtime as the arm reads it -- the node's
     * sides then planned under that runtime's frame ({@link TypedJudgedAtEdge#context}); the query of one statement or
     * (SPIKE E4) of several, its leading statements the rows' lets and, where one of them is a store-backed let, the
     * first such let's rows (the arm's let0 route); a dialect the reference cannot replay the arm's contract residue.
     */
    private static @Nullable TypedSpec producerOver(List<TypedSpec> raw, boolean narrow, String listenerName,
            @Nullable String family, String name, List<TypedSpec> prefix, TypedQuery typed,
            com.legend.compiler.element.type.ExprType info) {
        com.legend.compiler.spec.SpecCompiler specs = typed.specs();
        List<TypedSpec> args = narrow ? com.legend.compiler.spec.ExecuteChainAssembly.narrowSideStamps(raw, prefix,
                specs) : raw;
        if (args.size() != 2) {
            return null;
        }
        com.legend.compiler.spec.NativeDispatch.RoutineCall p0 = SqlTextVerdicts.findProducer(args.get(0), prefix);
        com.legend.compiler.spec.NativeDispatch.RoutineCall p1 = SqlTextVerdicts.findProducer(args.get(1), prefix);
        if ((p0 == null) == (p1 == null)) {
            return null;
        }
        TypedSpec oursSide = p0 != null ? args.get(0) : args.get(1);
        TypedSpec goldenSide = p0 != null ? args.get(1) : args.get(0);
        com.legend.compiler.spec.NativeDispatch.RoutineCall producer = p0 != null ? p0 : p1;
        com.legend.edge.SqlTextInputs in = com.legend.edge.SqlTextInputs.of(producer, prefix);
        TypedSpec lamArg = in == null ? null : com.legend.compiler.spec.typed.Lets.bound(in.query(), prefix);
        if (in == null || !(lamArg instanceof TypedLambda lam) || lam.body().isEmpty()
                || !(in.mapping() instanceof TypedPackageableRef mapping)
                || !aText(goldenSide, false) || !aText(oursSide, true)) {
            return null;
        }
        String dialect;
        com.legend.compiler.spec.typed.ExecutionContext frame = null;
        if (in.dialect() instanceof com.legend.compiler.spec.typed.TypedEnumValue db) {
            dialect = db.value();
        } else {
            // SPIKE E4 (b): the runtime overload -- the dialect and the frame read off the runtime, as the arm reads them
            if (in.runtime() == null) {
                return null;
            }
            TypedSpec rt = com.legend.compiler.spec.typed.Lets.bound(in.runtime(), prefix);
            rt = new com.legend.compiler.spec.UserCallInliner(specs).inlineBody(List.of(rt)).get(0);
            frame = com.legend.compiler.spec.typed.ExecutionContext.reader()
                    .bind(v -> com.legend.compiler.spec.typed.Lets.bound(v, prefix))
                    .read(java.util.Optional.empty(), rt);
            dialect = frame.databaseType() == null ? "unresolved" : frame.databaseType();
        }
        // SPIKE E4 (a): a dialect the reference cannot replay: the arm's foreign-dialect residue, the text the contract
        String contract = com.legend.testplan.RefereeCopy.DATABASE.name().equals(dialect) ? null : dialect;
        com.legend.compiler.spec.typed.ExecutionContext base = frame == null
                ? com.legend.compiler.spec.typed.ExecutionContext.NONE : frame;
        com.legend.compiler.spec.typed.ExecutionContext legCtx =
                EdgeEngineTestText.TO_NON_EXECUTABLE_SQL_STRING.equals(producer.fqn()) ? nonExecutable(base) : base;
        // SPIKE E4: a query of several statements -- its leading statements the rows' lets; a store-backed one the
        // rows' own (the arm's let0 route), unless the golden is a population statement (not claimed)
        List<TypedSpec> lamLets = lam.body().subList(0, lam.body().size() - 1);
        List<com.legend.compiler.spec.typed.TypedLet> stmtLets = SqlTextVerdicts.statementLets(lam);
        String golden = literal(goldenSide, prefix);
        TypedSpec rowsQuery;
        String cls;
        if (!stmtLets.isEmpty()) {
            if (golden == null || SqlTextReferee.isPopulationGolden(SqlTextReferee.stripChainedPlanWarning(golden))) {
                return null;
            }
            TypedLet let0 = stmtLets.get(0);
            rowsQuery = let0.value();
            cls = let0.value().info().type() instanceof com.legend.compiler.element.type.Type.ClassType ct
                    ? ct.fqn() : null;
        } else {
            rowsQuery = lam.body().get(lam.body().size() - 1);
            cls = SqlTextVerdicts.rootClassFqn(lam);
        }
        List<TypedSpec> lamPrefix = new ArrayList<>(prefix);
        lamPrefix.addAll(lamLets);
        TypedSpec rowsRead = SqlTextReferee.fromWrapped(rowsQuery, mapping, legCtx);
        Frame fm = new Frame(mapping.fullPath(), cls, ReplayGates.of(rowsQuery, lamPrefix),
                com.legend.testplan.EngineTextPlanning.unpagedRead(rowsRead), lam, legCtx);
        TypedJudgedAtEdge n = (TypedJudgedAtEdge) node(listenerName, family, name, golden, goldenSide, true, oursSide,
                rowsRead, fm, prefix, lamLets, lamLets, null, typed, info);
        if (frame != null) {
            n = n.withContext(frame);
        }
        return contract == null ? n : contracted(n, contract);
    }

    /** SPIKE E4 (a): {@code n} as a contract under {@code dialect}: its rows not read, its record saying why. */
    private static TypedJudgedAtEdge contracted(TypedJudgedAtEdge n, String dialect) {
        Judged d = (Judged) n.judgment();
        Judged c = new Judged(d.name(), d.golden(), d.strip(), false, d.mappingFqn(), d.classFqn(), d.extentSubset(),
                d.ordered(), d.sortKeys(), d.seed(), d.enums(), d.spellings(), d.planBindings(), dialect);
        return new TypedJudgedAtEdge(n.name(), n.family(), n.compared(), List.of(), List.of(), c, n.info(), n.lets(),
                n.message(), n.context());
    }

    /** {@code base} with legend-engine's nonExecutable post-processor installed (the arm's {@code legContext}). */
    private static com.legend.compiler.spec.typed.ExecutionContext nonExecutable(
            com.legend.compiler.spec.typed.ExecutionContext base) {
        return base.postProcessors().nonExecutable() ? base : new com.legend.compiler.spec.typed.ExecutionContext(
                base.mapping(), base.runtime(), base.chainMappings(), base.jsonSources(), base.sqlSetups(),
                base.csvSetups(), base.connectionName(), base.quoteIdentifiers(), base.timeZone(), base.databaseType(),
                base.connectionInstance(), base.storeFqn(), base.driverTablePk(), base.importDataFlowColumns(),
                new com.legend.compiler.spec.typed.ExecutionContext.PostProcessors(base.postProcessors().tableReplace(),
                        base.postProcessors().extractCtes(), true), base.features());
    }

    /** {@code assertSameSQL(golden, $result)}, its Result actual read as {@code sqlRemoveFormatting($result)} (the arm's
     *  {@code tryArmSameSql}; its golden not stripped). */
    private static @Nullable TypedSpec sameSql(TypedUserCall root, List<TypedSpec> lets, List<TypedSpec> prefix,
            TypedQuery typed) {
        if (root.args().size() != 2) {
            return null;
        }
        TypedSpec goldenSide = root.args().get(0);
        TypedSpec resultArg = root.args().get(1);
        if (resultArg.info().type() == com.legend.compiler.element.type.Type.Primitive.STRING) {
            // the String overload: the exec-read arm over the root's own arguments, under the root's name
            return execRead(root.args(), false, "assertSameSQL", null,
                    com.legend.builtin.Comparisons.name(root.callee().qualifiedName()), lets, prefix, typed, root.info());
        }
        if (!aText(goldenSide, false)) {
            return null;
        }
        TypedSpec strip = SqlTextReferee.sqlStripRead(resultArg, typed.context());
        TypedNativeCall ec = frameOf(resultArg, lets, typed.specs());
        if (strip == null || !aText(strip, true) || ec == null) {
            return null;
        }
        Frame fm = frame(ec, prefix, typed.specs());
        return node(com.legend.builtin.Comparisons.name(root.callee().qualifiedName()), null, "assertSameSQL",
                literal(goldenSide, prefix), goldenSide, false, strip,
                com.legend.compiler.spec.AssertConditions.valuesRead(resultArg), fm, prefix, typed, root.info());
    }

    /** {@code assertEqualsH2Compatible(legacy, upgraded, <sql read of $result>)}, the first statement, the main route
     *  (the arm's {@code tryArmDualGolden}: the upgraded golden, stripped). */
    private static @Nullable TypedSpec dualGolden(TypedUserCall root, List<TypedSpec> lets, List<TypedSpec> prefix,
            TypedQuery typed) {
        if (root.args().size() != 3) {
            return null;
        }
        TypedSpec goldenSide = root.args().get(1);
        TypedSpec actualSide = root.args().get(2);
        if (actualSide.info().type() != com.legend.compiler.element.type.Type.Primitive.STRING
                || !aText(goldenSide, false) || !aText(actualSide, true)) {
            return null;
        }
        TypedUserCall read = SqlTextVerdicts.findSqlRead(actualSide, prefix);
        if (read == null && SqlTextVerdicts.findProducer(actualSide, prefix) != null) {
            // SPIKE E4: over a text producer the arm declines the dual golden and the planner plans the function's own
            // meaning, assertEquals(upgraded, actual), whose arm is the producer's; reported under the call written
            return producerOver(List.of(goldenSide, actualSide), true,
                    com.legend.builtin.Comparisons.name(root.callee().qualifiedName()), "assertEquals", "assertEquals",
                    prefix, typed, root.info());
        }
        if (read == null) {
            return null;
        }
        // SPIKE E4: every route the arm's dual golden takes (dualGoldenVerdict: routed by the stripped golden)
        return routed(com.legend.builtin.Comparisons.name(root.callee().qualifiedName()), null,
                "assertEqualsH2Compatible", goldenSide, actualSide, read, true, lets, prefix, typed, root.info());
    }

    /** Whether {@code side} is a text the arm reads: a String to one, or for our text an Any to one. */
    private static boolean aText(TypedSpec side, boolean ours) {
        com.legend.compiler.element.type.Type t = side.info().type();
        return (t == com.legend.compiler.element.type.Type.Primitive.STRING
                || ours && com.legend.compiler.element.type.PlatformTypes.isAny(t))
                && side.info().multiplicity() instanceof com.legend.compiler.element.type.Multiplicity.Bounded b
                && b.isToOne();
    }

    /** The golden where the program writes it as a literal, or a let of one; null otherwise. */
    private static @Nullable String literal(TypedSpec goldenSide, List<TypedSpec> prefix) {
        TypedSpec g = goldenSide instanceof com.legend.compiler.spec.typed.TypedVariable
                ? com.legend.compiler.spec.typed.Lets.bound(goldenSide, prefix) : goldenSide;
        return g instanceof TypedCString gs ? gs.value() : null;
    }

    /** The {@code execute(...)} a frame variable names: the frame let as the program writes it; null otherwise. */
    private static @Nullable TypedNativeCall frameOf(TypedSpec resultArg, List<TypedSpec> lets,
            com.legend.compiler.spec.SpecCompiler specs) {
        if (!(resultArg instanceof com.legend.compiler.spec.typed.TypedVariable rv)) {
            return null;
        }
        TypedLet frameLet = com.legend.compiler.spec.typed.Lets.binding(lets, rv.name());
        TypedSpec rhs = frameLet == null ? null : com.legend.planner.LetPlanner.rhs(frameLet);
        if (rhs instanceof com.legend.compiler.spec.typed.TypedVariable) {
            // SPIKE E4: a frame let naming another let (a helper the body holds inlined: its own frame let)
            TypedSpec b = com.legend.compiler.spec.typed.Lets.bound(rhs, lets);
            if (b instanceof TypedNativeCall) {
                rhs = b;
            }
        }
        if (rhs instanceof TypedUserCall helper) {
            // SPIKE E4: a frame that is a helper's call: the helper read through by the product's inliner, as the
            // print door reads a helper (B8); its frame the execute(...) its answer names
            rhs = helperFrame(helper, lets, specs);
        }
        return rhs instanceof TypedNativeCall ec
                && com.legend.builtin.NativeFn.Handle.isExecute(ec.callee().id()) && ec.args().size() >= 2 ? ec : null;
    }

    /** SPIKE E4: the {@code execute(...)} a helper's answer names, read through the inliner; null where none. */
    private static @Nullable TypedSpec helperFrame(TypedUserCall helper, List<TypedSpec> lets,
            com.legend.compiler.spec.SpecCompiler specs) {
        List<TypedSpec> inlined;
        try {
            List<TypedSpec> program = new ArrayList<>(lets);
            program.add(helper);
            inlined = new com.legend.compiler.spec.UserCallInliner(specs).inlineBody(program);
        } catch (com.legend.error.LegendCompileException | com.legend.error.NotImplementedException refused) {
            return null;
        }
        TypedSpec last = inlined.get(inlined.size() - 1);
        TypedSpec v = com.legend.compiler.spec.typed.Lets.bound(last, inlined.subList(0, inlined.size() - 1));
        while (v instanceof com.legend.compiler.spec.typed.TypedFrom f) {
            v = f.source();
        }
        return v;
    }

    /** The node: the golden (its literal where the door read one, stripped where the arm strips it) and our text
     *  compared; our rows ({@code $result.values}) and the page population on demand; the door's record. */
    private static TypedSpec node(String listenerName, @Nullable String family, String name, @Nullable String golden,
            TypedSpec goldenSide, boolean strip, TypedSpec oursSide, TypedSpec rowsRead, Frame fm,
            List<TypedSpec> prefix, TypedQuery typed, com.legend.compiler.element.type.ExprType info) {
        return node(listenerName, family, name, golden, goldenSide, strip, oursSide, rowsRead, fm, prefix, List.of(),
                List.of(), null, typed, info);
    }

    private static TypedSpec node(String listenerName, @Nullable String family, String name, @Nullable String golden,
            TypedSpec goldenSide, boolean strip, TypedSpec oursSide, TypedSpec rowsRead, Frame fm,
            List<TypedSpec> prefix, List<TypedSpec> seedLetsAfter, List<TypedSpec> demandLets,
            SqlTextReferee.@Nullable PlanBindings plan, TypedQuery typed,
            com.legend.compiler.element.type.ExprType info) {
        String g = golden == null ? null : strip ? SqlTextReferee.stripChainedPlanWarning(golden) : golden;
        List<TypedSpec> demand = new ArrayList<>(2);
        demand.add(rowsRead);
        if (fm.populationRead() != null) {
            demand.add(fm.populationRead());
        }
        List<TypedSpec> seedLets = new ArrayList<>(prefix);
        seedLets.addAll(seedLetsAfter);
        SqlTextVerdicts.InListSeed seed = fm.query() == null ? null
                : SqlTextVerdicts.inListSeed(fm.query(), seedLets, fm.context().timeZone());
        Judged judged = new Judged(name, g, strip, fm.populationRead() != null, fm.mapping(), fm.cls(),
                fm.gates().extentSubset(), fm.gates().ordered(), fm.gates().sortKeys(),
                seed == null ? null : new Appeal.InListSeed(seed.kind(), seed.values()),
                Appeal.Enums.of(enumsOf(typed.context(), fm.mapping(), fm.cls(), fm.query())),
                plan == null ? null : plan.spellings(), plan == null ? null : plan.lists());
        TypedSpec goldenOf = g == null ? goldenSide : SqlTextReferee.text(g);
        return new TypedJudgedAtEdge(listenerName, family, NO_TEXT_OF_OURS ? List.of(goldenOf)
                : List.of(goldenOf, oursSide), demand, demandLets, judged, info);
    }

    /** The frame facts the arm reads off the frame's {@code execute(...)} ({@code SqlTextVerdicts.frameMappingAndClass}),
     *  read off the frame let as the program writes it. */
    private record Frame(@Nullable String mapping, @Nullable String cls, ReplayGates gates,
            @Nullable TypedSpec populationRead, @Nullable TypedSpec query,
            com.legend.compiler.spec.typed.ExecutionContext context) {
    }

    private static Frame frame(TypedNativeCall ec, List<TypedSpec> prefix, com.legend.compiler.spec.SpecCompiler specs) {
        String mapping = ec.args().get(1) instanceof TypedPackageableRef m ? m.fullPath() : null;
        TypedSpec lamArg = com.legend.compiler.spec.typed.Lets.bound(ec.args().get(0), prefix);
        String cls = lamArg instanceof TypedLambda lam && !lam.body().isEmpty()
                ? SqlTextVerdicts.rootClassFqn(lam) : null;
        TypedPackageableRef mappingRef = ec.args().get(1) instanceof TypedPackageableRef mr ? mr : null;
        com.legend.compiler.spec.typed.ExecutionContext context = ec.args().size() >= 3
                ? com.legend.edge.RuntimeContexts.boundContext(ec.args().get(2), prefix, specs)
                : com.legend.compiler.spec.typed.ExecutionContext.NONE;
        TypedSpec chain = lamArg instanceof TypedLambda lam2 && !lam2.body().isEmpty()
                ? lam2.body().get(lam2.body().size() - 1) : null;
        ReplayGates gates = chain != null ? ReplayGates.of(chain, prefix) : ReplayGates.NONE;
        TypedSpec populationRead = chain != null && mappingRef != null
                ? com.legend.testplan.EngineTextPlanning.unpagedRead(SqlTextReferee.fromWrapped(chain, mappingRef,
                        context))
                : null;
        return new Frame(mapping, cls, gates, populationRead, lamArg, context);
    }

    /** The enumerations our rows may hold, decoded under {@code mapping}: every enumeration type the frame's query
     *  names, and the root class's enumeration properties ({@code JudgmentFacts.enumsOf} over those types). */
    private static com.legend.testexecutionplan.EnumFacts enumsOf(com.legend.compiler.element.ModelContext ctx,
            @Nullable String mapping, @Nullable String cls, @Nullable TypedSpec query) {
        Set<String> types = new LinkedHashSet<>();
        if (query != null) {
            java.util.ArrayDeque<TypedSpec> work = new java.util.ArrayDeque<>();
            work.add(query);
            while (!work.isEmpty()) {
                TypedSpec n = work.poll();
                collectEnums(n.info().type(), types);
                work.addAll(n.children());
            }
        }
        List<com.legend.testexecutionplan.SideShape.Column> columns = new ArrayList<>();
        for (String t : types) {
            columns.add(new com.legend.testexecutionplan.SideShape.Column(t, t, null));
        }
        com.legend.testexecutionplan.SideShape shape = new com.legend.testexecutionplan.SideShape(
                com.legend.testexecutionplan.SideShape.Kind.TABULAR, "", columns, List.of(), false, false, 0, "",
                false, false, false);
        return com.legend.testplan.EngineTextPlanning.enumsOf(ctx, mapping, cls, shape);
    }

    private static void collectEnums(com.legend.compiler.element.type.@Nullable Type t, Set<String> out) {
        if (t instanceof com.legend.compiler.element.type.Type.EnumType e) {
            out.add(e.fqn());
        } else if (t instanceof com.legend.compiler.element.type.Type.RelationType r) {
            for (var c : r.columns()) {
                collectEnums(c.type(), out);
            }
        }
    }

    /**
     * THE VERDICT OF A DOOR'S SQL-TEXT ASSERT, at its step, over its typed sides -- the golden, our text, our rows and
     * the page population where the chain is paged: the rows always decide (the user's ruling of 2026-12-04: "Even if
     * the texts are equal, I don't mind always running the sql for row match no matter if equal or not"); the texts
     * are the contract only where the referee declines, and the failure's words.
     */
    static com.legend.testexecutionplan.TypedSide judged(Judged d, HostJudgment.EdgeJudged j,
            List<com.legend.testexecutionplan.TypedSide> sides, Appeals run,
            java.util.function.IntFunction<com.legend.testexec.Rows> demanded) {
        int carried = d.contract() != null ? 0 : d.population() ? 2 : 1;
        if (j.reads().size() != carried) {
            throw new IllegalStateException(d.name() + ": the plan carries " + j.reads().size() + " of the assert's "
                    + carried + " rows sides");
        }
        String read = SqlTextReferee.scalarString(sides.get(0));
        String ours = NO_TEXT_OF_OURS ? "" : SqlTextReferee.scalarString(sides.get(1));
        if (read == null || d.golden() != null && !d.golden().equals(read)) {
            throw new IllegalStateException(d.name() + ": the verdict step's golden is not the golden the door read");
        }
        String golden = d.strip() ? SqlTextReferee.stripChainedPlanWarning(read) : read;
        if (ours == null) {
            return SqlTextReferee.fail(d.name() + " (sql-text): our text side, a String to one, read no string at the"
                    + " verdict step");
        }
        boolean textEqual = golden.equals(ours);
        if (d.contract() != null) {
            // SPIKE E4 (a): the arm's foreign-dialect residue (SqlTextVerdicts' "foreign-dialect:" decline, its
            // CONTRACT appeal): the decline reported first, the text the contract
            return run.contractAtTheDoor(d.name(), d.contract(), textEqual, golden, ours);
        }
        HostJudgment.DemandRead rows = j.reads().get(0);
        if (rows.demand() == null) {
            // our rows could not be planned: handed over as a value, the decline the arm made of it (the text decides)
            return run.underivableAtTheDoor(d.name(), rows, textEqual, golden, ours);
        }
        com.legend.testexecutionplan.TypedSide population = null;
        if (d.population()) {
            HostJudgment.DemandRead p = j.reads().get(1);
            if (p.demand() == null) {
                // the population's planning failed: a fault, as the arm read it
                if (p.failure() != null) {
                    throw com.legend.testexecutionplan.Failures.raised(p.failure());
                }
                throw new IllegalStateException("an appeal's side whose planning failed (" + p.unlistedClass() + "): "
                        + p.unlistedMessage());
            }
            population = sides.get(p.demand());
        }
        com.legend.testexecutionplan.TypedSide ourRows = sides.get(rows.demand());
        enumsHeld(d, ourRows);
        return run.decidedAtTheDoor(appeal(d, j, golden), golden, ours, textEqual, ourRows, population);
    }

    /** The audit's item: the referee reads a column as an enumeration only where its type is in the door's set, so a
     *  column of our rows typed by a qualified name the set does not hold (an enumeration the door's superset missed,
     *  or a class) fails by name here, never read as no enumeration. A graph's rows carry no columns to decode. */
    private static void enumsHeld(Judged d, com.legend.testexecutionplan.TypedSide ourRows) {
        if (ourRows instanceof com.legend.testexecutionplan.TypedSide.Graph) {
            return;
        }
        for (var c : ourRows.columns()) {
            String type = c.pureType();
            if (type != null && type.contains("::") && !d.enums().enums().contains(type)) {
                throw new IllegalStateException(d.name() + " (sql-text): our rows' column '" + c.name() + "' is typed by '"
                        + type + "', which the door's enumerations do not hold (an enumeration the door missed, or a"
                        + " class): the referee would read it as no enumeration");
            }
        }
    }

    /** The appeal's facts, made from the door's record, the target the rows read and, for a plan's text, what the
     *  golden replays (its holes filled with the referee's bindings: one SQL node replays itself, a plan of several or
     *  a template operation is the referee's plan replay). The rows themselves are the assert's sides. */
    private static Appeal appeal(Judged d, HostJudgment.EdgeJudged j, String golden) {
        String replaySql = null;
        String goldenPlan = null;
        if (d.spellings() != null) {
            String filled = golden;
            for (var e : d.spellings().entrySet()) {
                filled = filled.replace("${" + e.getKey() + "}", e.getValue());
            }
            replaySql = filled.contains("${") ? null : SqlTextVerdicts.planReplaySql(filled);
            goldenPlan = replaySql == null ? golden : null;
        }
        return new Appeal(0, d.name(), Appeal.Kind.ROWS, null, new Appeal.Rows(Appeal.Read.NONE, Appeal.Read.NONE,
                replaySql, d.mappingFqn(), d.classFqn(), d.extentSubset(), d.ordered(), d.sortKeys(), goldenPlan,
                d.planBindings() == null ? Map.of() : d.planBindings(), d.temps(), d.seed(),
                java.util.Objects.requireNonNull(j.on(), "the target the rows read"), d.enums()));
    }

}
