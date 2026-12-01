// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0
package com.legend.resolver;

import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedJoinSlot;
import com.legend.compiler.spec.typed.TypedLambda;
import com.legend.compiler.spec.typed.TypedNavigate;
import com.legend.compiler.spec.typed.TypedSpec;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * FIRST-READ ORDER of a class pipeline's step joins (corpus-zero program,
 * cluster B, 2026-09-12). The resolver mints a class source's steps in
 * PHASE order — a nav-date chain registers first and sinks deepest
 * ({@link Pipelines#sinkNavSteps}), a demand-pass slot lands above — while
 * the engine attaches root-anchored joins in the order the query first
 * reads them (filter paths, then the terminal's columns: group keys
 * before aggregates, projection columns left to right). The two orders
 * agree on rows and differ on text, and the plan-text goldens are text.
 *
 * <p>{@link #byFirstRead} re-sequences the maximal run of consecutive
 * steps at the top of a pipeline — {@link TypedNavigate} steps with an
 * alias and {@link TypedJoinSlot}s — so that steps appear in
 * {@code order}, keeping every step AFTER the steps it depends on: the
 * sibling aliases its own predicate reads (a nested navigation's parent)
 * and {@code mustFollow} (a milestoned head's window reads a nav-date
 * step's composed column, stamped later in the walk — the sink's
 * invariant, preserved). Steps absent from {@code order} keep their
 * relative order at the end (the walk cancels undemanded ones). Any
 * other node kind bounds the run; nothing crosses it. A LEFT-join chain
 * whose conditions read only the root and earlier steps is
 * order-independent on rows, so this is a spelling decision made once,
 * here, and never in the lowering.
 */
final class SlotOrder {

    private SlotOrder() {
    }

    static TypedSpec byFirstRead(TypedSpec pipeline, List<String> order,
            Map<String, Set<String>> mustFollow) {
        if (order.isEmpty()) {
            return pipeline;
        }
        List<TypedSpec> topDown = new ArrayList<>();
        TypedSpec base = pipeline;
        while (true) {
            if (base instanceof TypedNavigate nv && nv.alias().isPresent()) {
                topDown.add(base);
                base = nv.source();
            } else if (base instanceof TypedJoinSlot js) {
                topDown.add(base);
                base = js.source();
            } else {
                break;
            }
        }
        if (topDown.size() < 2) {
            return pipeline;
        }
        List<TypedSpec> original = new ArrayList<>(topDown);
        java.util.Collections.reverse(original);   // bottom-up: chain order
        // each step read ONCE: its alias, the sibling steps it must follow (one walk of its own condition, and
        // mustFollow) and its place in the first-read order
        int n = original.size();
        List<String> names = new ArrayList<>(n);
        for (TypedSpec s : original) {
            names.add(alias(s));
        }
        Set<String> aliases = new LinkedHashSet<>(names);
        int[] unmet = new int[n];
        int[] rank = new int[n];
        Map<String, List<Integer>> waitingOn = new java.util.HashMap<>();
        for (int i = 0; i < n; i++) {
            Set<String> deps = dependencies(original.get(i), aliases);
            deps.addAll(mustFollow.getOrDefault(names.get(i), Set.of()));
            deps.retainAll(aliases);
            unmet[i] = deps.size();
            for (String dep : deps) {
                waitingOn.computeIfAbsent(dep, k -> new ArrayList<>()).add(i);
            }
            int r = order.indexOf(names.get(i));
            rank[i] = r < 0 ? Integer.MAX_VALUE - 1 : r;
        }
        // a topological order: of the steps whose dependencies are all placed, the one the query reads first comes
        // next (a step the order does not name after every one it names, in chain order); placing a step releases
        // the steps that waited on its alias
        java.util.PriorityQueue<Integer> ready = new java.util.PriorityQueue<>(
                java.util.Comparator.<Integer>comparingInt(i -> rank[i]).thenComparingInt(i -> i));
        for (int i = 0; i < n; i++) {
            if (unmet[i] == 0) {
                ready.add(i);
            }
        }
        List<TypedSpec> placed = new ArrayList<>(n);
        Set<String> placedAliases = new LinkedHashSet<>();
        boolean moved = false;
        while (!ready.isEmpty()) {
            int pick = ready.poll();
            moved |= pick != placed.size();
            placed.add(original.get(pick));
            if (placedAliases.add(names.get(pick))) {
                for (int waiter : waitingOn.getOrDefault(names.get(pick), List.of())) {
                    if (--unmet[waiter] == 0) {
                        ready.add(waiter);
                    }
                }
            }
        }
        if (placed.size() < n) {
            throw new IllegalStateException("resolver bug: step dependencies form a cycle among "
                    + aliases);
        }
        if (!moved) {
            return pipeline;
        }
        // rebuild the chain over the base; each step's row = the left row
        // plus the columns the step itself added (its info minus its
        // original source's), so intermediate row types stay exact
        TypedSpec out = base;
        for (TypedSpec s : placed) {
            Type.RelationType left = Type.requireRelationSchema(out.info().type());
            Type.RelationType was = Type.requireRelationSchema(s.info().type());
            Type.RelationType before = Type.requireRelationSchema(source(s).info().type());
            Set<String> beforeNames = new LinkedHashSet<>();
            for (Type.Column c : before.columns()) {
                beforeNames.add(c.name());
            }
            List<Type.Column> row = new ArrayList<>(left.columns());
            for (Type.Column c : was.columns()) {
                if (!beforeNames.contains(c.name())) {
                    row.add(c);
                }
            }
            ExprType info = new ExprType(Type.relation(new Type.RelationType(row)),
                    s.info().multiplicity());
            out = s instanceof TypedNavigate nv
                    ? nv.withSource(out, info)
                    : new TypedJoinSlot(out, ((TypedJoinSlot) s).alias(),
                            ((TypedJoinSlot) s).target(), ((TypedJoinSlot) s).condition(),
                            ((TypedJoinSlot) s).frameName(), info);
        }
        return out;
    }

    private static String alias(TypedSpec step) {
        return step instanceof TypedNavigate nv ? nv.alias().orElseThrow()
                : ((TypedJoinSlot) step).alias();
    }

    private static TypedSpec source(TypedSpec step) {
        return step instanceof TypedNavigate nv ? nv.source() : ((TypedJoinSlot) step).source();
    }

    /** The sibling steps {@code step}'s own condition reads on its left row: one walk of the condition. */
    private static Set<String> dependencies(TypedSpec step, Set<String> aliases) {
        TypedLambda cond = step instanceof TypedNavigate nv ? nv.predicate()
                : ((TypedJoinSlot) step).condition();
        Set<String> deps = new LinkedHashSet<>();
        if (cond.parameters().isEmpty()) {
            return deps;
        }
        String leftParam = cond.parameters().get(0);
        for (TypedSpec b : cond.body()) {
            Pipelines.aliasesReadOn(b, leftParam, aliases, deps);
        }
        deps.remove(alias(step));
        return deps;
    }
}
