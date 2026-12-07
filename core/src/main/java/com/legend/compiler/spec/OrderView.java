// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec;

import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;

import java.util.List;

/**
 * THE ORDER VIEW of a side (D3, batch-2 slice 2; moved out of the verdict seam
 * 2026-09-21 — typed-tree navigation, the compiler layer's): SORTED (ends in a
 * sort through order-preserving tails — the engine contract pins the order),
 * INCIDENTAL (bottoms at a store source or an execution-frame read with no sort —
 * SQL arrival order, engine goldens encode H2's), DEFINED (pure values — the
 * language's own order). Nothing is evaluated.
 *
 * <p>WHERE THE RULE DOES NOT KNOW, IT DOES NOT SAY "ORDERED" (the edition program's step 6, its closing batch; the
 * user, 2026-11-27: "maybe okay if sometimes says \"use hasSameElements\" when it doesn't know"). A function or a
 * node the rule does not name is as ordered as the least ordered of what it was applied to ({@link #leastOrdered}):
 * store rows passed through {@code removeDuplicates}, {@code reverse}, {@code tail}, an {@code if} of two reads are
 * in arrival order still. Until then every unnamed function answered DEFINED without reading its input -- loud
 * enough for a test (a strict assert over rows whose order varies fails, and the lists below grew that way), but a
 * query's {@code ==} over such a side was answered quietly, in the order the rows arrived. A function found to be
 * refused wrongly is NAMED below, with its test.
 */
public enum OrderView {
    /** A side's order semantics: SORTED (ends in a sort through
     * order-preserving tails — the engine contract pins the order),
     * INCIDENTAL (bottoms at a store source or an execution-frame
     * read with no sort — SQL arrival order, engine goldens encode
     * H2's), DEFINED (pure values — the language's own order). */
    SORTED, INCIDENTAL, DEFINED;

    public static final java.util.Set<String> SORT_FQNS = java.util.Set.of(
            "meta::pure::functions::collection::sort",
            // P5 (2026-12-02): legend-pure's and legend-engine's plain sort of a list that can hold a tie of value
            com.legend.builtin.Pure.Lite.SORT_KEEPING_TIES,
            "meta::pure::functions::collection::sortBy",
            "meta::pure::functions::collection::sortByReversed",
            "meta::pure::functions::relation::sort",
            // the legacy table's sort (named 2026-11-27: until the fallback read its input it answered DEFINED,
            // which a sorted table is)
            com.legend.builtin.Pure.SORT__TDS_1__STRING_1__SORT_DIRECTION_1.qualifiedName());

    /** Natives after which SQL leaves no order (GROUP BY, joins, UNION,
     * pivots): the chain's order is incidental past them. EXACT identities
     * read from the signature catalog ({@link com.legend.builtin.Pure}: one
     * overload names each FQN; audit §4y deleted the simple-name suffix
     * match of the harness's audited list, audit 23 D1). */
    public static final java.util.Set<String> ORDER_DESTROYING = java.util.Set.of(
            com.legend.builtin.Pure.GROUP_BY__X_MANY__FUNCTION_1.qualifiedName(),
            com.legend.builtin.Pure.GROUP_BY__RELATION_1__COL_SPEC_1__AGG_COL_SPEC_1.qualifiedName(),
            com.legend.builtin.Pure.GROUP_BY__K_MANY__FUNCTION_MANY__AGGREGATE_VALUE_MANY__STRING_MANY
                    .qualifiedName(),
            com.legend.builtin.Pure.JOIN__RELATION_1__RELATION_1__JOIN_KIND_1__FUNCTION_1.qualifiedName(),
            // a RELATION's concatenate (SQL's UNION ALL leaves no order); a collection's concatenate and union keep the
            // language's order -- the first's elements, then the second's (union its first occurrences) -- so a side
            // that reads them is compared in order, as upstream compares it (2026-11-04, the asserts-as-plan-nodes
            // program: assertEquals([3, 1, 2], [1, 2]->concatenate([3])) passed as a multiset where upstream fails it)
            com.legend.builtin.Pure.CONCATENATE__RELATION_1__RELATION_1.qualifiedName(),
            com.legend.builtin.Pure.PIVOT__RELATION_1__COL_SPEC_1__AGG_COL_SPEC_1.qualifiedName());
    // (a relation's aggregate with no grouping: left ORDER_DESTROYING 2026-11-24, B3 step 4 -- its result is one row,
    // whose order is defined; PCT's aggregate tests were refused as order-dependent on its strength)

    /** A collection's concatenate and union (2026-11-04, the asserts-as-plan-nodes program): the language's order --
     *  the first's elements, then the second's; union's first occurrences -- over its inputs', each read. */
    public static final java.util.Set<String> ORDER_COMBINING = java.util.Set.of(
            com.legend.builtin.Pure.CONCATENATE__T_MANY__T_MANY.qualifiedName(),
            com.legend.builtin.Pure.UNION__T_MANY__T_MANY.qualifiedName());

    /** Order-preserving native tails, EXACT identities from the catalog. */
    public static final java.util.Set<String> ORDER_PRESERVING = java.util.Set.of(
            com.legend.builtin.Pure.MAP__T_MANY__FUNCTION_1.qualifiedName(),
            com.legend.builtin.Pure.MAP__RELATION_1__FUNCTION_1.qualifiedName(),
            com.legend.builtin.Pure.LIMIT__T_MANY__INTEGER_1.qualifiedName(),
            com.legend.builtin.Pure.LIMIT__RELATION_1__INTEGER_1.qualifiedName(),
            com.legend.builtin.Pure.LIMIT__TDS_1__INTEGER_0_1.qualifiedName(),
            com.legend.builtin.Pure.TAKE__T_MANY__INTEGER_1.qualifiedName(),
            com.legend.builtin.Pure.DROP__T_MANY__INTEGER_1.qualifiedName(),
            com.legend.builtin.Pure.DROP__RELATION_1__INTEGER_1.qualifiedName(),
            com.legend.builtin.Pure.SLICE__T_MANY__INTEGER_1__INTEGER_1.qualifiedName(),
            com.legend.builtin.Pure.SLICE__RELATION_1__INTEGER_1__INTEGER_1.qualifiedName(),
            com.legend.builtin.Pure.ROWS__INTEGER_1__INTEGER_1.qualifiedName(),
            com.legend.builtin.Pure.TO_ONE__T_MANY.qualifiedName(),
            com.legend.builtin.Pure.AT__T_MANY__INTEGER_1.qualifiedName(),
            com.legend.builtin.Pure.MAKE_STRING__ANY_MANY.qualifiedName(),
            // an edition's functions keep the order of the call they stand for (L4 of the one-edition program,
            // 2026-12-02): a join that writes a word for an empty cell, a Float's and a DateTime's text as the
            // database's, a toOne of an operand always empty or with no check
            com.legend.builtin.Pure.MAKE_STRING_WRITING_EMPTY__ANY_MANY__STRING_1.qualifiedName(),
            com.legend.builtin.Pure.FLOAT_TEXT_AS_THE_DATABASE__FLOAT_1.qualifiedName(),
            com.legend.builtin.Pure.DATE_TIME_TEXT_AS_THE_DATABASE__DATE_TIME_1.qualifiedName(),
            // a DateTime's text as legend-pure prints it (census C11, 2026-12-03)
            com.legend.builtin.Pure.DATE_TIME_TEXT_AS_PURE__DATE_TIME_1.qualifiedName(),
            com.legend.builtin.Pure.TO_ONE_OF_EMPTY_AS_THE_DATABASE__T_MANY.qualifiedName(),
            com.legend.builtin.Pure.TO_ONE_AS_THE_DATABASE__T_MANY.qualifiedName(),
            com.legend.builtin.Pure.TO_CSV__TDS.qualifiedName(),
            com.legend.builtin.Pure.TO_STRING__RELATION.qualifiedName(),
            com.legend.builtin.Pure.TO_STRING__ANY_1.qualifiedName(),
            com.legend.builtin.Pure.FROM__T_m__MAPPING_1__RUNTIME_1.qualifiedName(),
            com.legend.builtin.Pure.FILTER__T_MANY__FUNCTION_1.qualifiedName(),
            com.legend.builtin.Pure.FILTER__RELATION_1__FUNCTION_1.qualifiedName(),
            com.legend.builtin.Pure.TDS_FILTER__TDS_1__FUNCTION_1.qualifiedName(),
            com.legend.builtin.Pure.SELECT__RELATION_1.qualifiedName(),
            com.legend.builtin.Pure.RENAME__RELATION_1__COL_SPEC_1__COL_SPEC_1.qualifiedName(),
            com.legend.builtin.Pure.PROJECT__RELATION_1__FUNC_COL_SPEC_ARRAY_1.qualifiedName(),
            com.legend.builtin.Pure.PROJECT__K_MANY__FUNCTION_MANY__STRING_MANY.qualifiedName(),
            com.legend.builtin.Pure.DISTINCT__T_MANY.qualifiedName(),
            com.legend.builtin.Pure.DISTINCT__RELATION_1.qualifiedName(),
            // a graph fetch / serialize keeps its root's order
            com.legend.builtin.Pure.GRAPH_FETCH__T_MANY__ROOT_GRAPH_FETCH_TREE_1.qualifiedName(),
            com.legend.builtin.Pure.GRAPH_FETCH_CHECKED__T_MANY__ROOT_GRAPH_FETCH_TREE_1.qualifiedName(),
            com.legend.builtin.Pure.SERIALIZE__T_MANY__ROOT_GRAPH_FETCH_TREE_1.qualifiedName());

    /** An execute() FRAME returns its query's rows in the query's order. */
    public static final java.util.Set<String> EXECUTE_FRAMES = java.util.Set.of(
            com.legend.compiler.element.type.PlatformTypes.EXECUTE,
            com.legend.compiler.element.type.PlatformTypes.EXECUTION_PLAN_EXECUTE);

    public static OrderView of(TypedSpec s0, List<TypedSpec> letPrefix) {
        return of(s0, letPrefix, new java.util.HashSet<>(), null);
    }

    /** The order view WITH the envelope splice: a read of an execute
     * frame ({@code $result.values…}) resolves to the frame's own chain,
     * whose sort the view sees. Without the hook such a read is
     * INCIDENTAL — a bag compare that would hide an ORDER BY (USER
     * 2026-09-18: the bag only without a top-level sort). */
    public static OrderView of(TypedSpec s0, List<TypedSpec> letPrefix,
            java.util.function.@com.legend.base.Nullable BiFunction<TypedSpec, java.util.Set<String>, TypedSpec> hook) {
        return of(s0, letPrefix, new java.util.HashSet<>(), hook);
    }

    private static OrderView of(TypedSpec s, List<TypedSpec> lets, java.util.Set<String> seen,
            java.util.function.@com.legend.base.Nullable BiFunction<TypedSpec, java.util.Set<String>, TypedSpec> hook) {
        if (s instanceof com.legend.compiler.spec.typed.TypedSort
                || s instanceof com.legend.compiler.spec.typed.TypedSortBy) {
            return OrderView.SORTED;
        }
        // a compatibility door's print (TypedPrinted, the edition program's step 8): it answers in the order its door
        // gave it -- the door read the side as the test wrote it, print and all, made each assert over an undefined
        // order order-free before it took the print off (compat.UpstreamTestBodies.rowsOrderFree), leaves as written one
        // it cannot make order-free where this planner refuses it (an assertNotEquals: compat.UpstreamPrints, the audit
        // of 2026-11-30, finding 4), and a plain sort() after the print is the print's own (2026-11-30: read again
        // here, the table under the print looked unsorted and a sorted print's assert was refused, the corpus's
        // milestoning::distinct::testDistinctUsageAtRootOfMilestonedQuery among five)
        if (s instanceof com.legend.compiler.spec.typed.TypedPrinted) {
            return OrderView.DEFINED;
        }
        if (s instanceof TypedNativeCall c) {
            String fqn = c.callee().qualifiedName();
            if (SORT_FQNS.contains(fqn)) {
                return OrderView.SORTED;
            }
            if (ORDER_PRESERVING.contains(fqn) && !c.args().isEmpty()) {
                return of(c.args().get(0), lets, seen, hook);
            }
            // an execute() FRAME returns its query's rows in the query's
            // order: descend into the lambda's tail expression -- the query a
            // let binds as well (let query = {|...}; execute($query, ...),
            // 2026-11-05: the corpus's testCheckedWithCircularConstraints); a
            // query not in sight is the database's rows, its order INCIDENTAL,
            // never the language's
            if (EXECUTE_FRAMES.contains(fqn) && !c.args().isEmpty()) {
                TypedSpec query = c.args().get(0);
                if (query instanceof com.legend.compiler.spec.typed.TypedVariable qv) {
                    for (int i = lets.size() - 1; i >= 0; i--) {
                        if (lets.get(i) instanceof com.legend.compiler.spec.typed.TypedLet l
                                && l.name().equals(qv.name())) {
                            query = l.value();
                            break;
                        }
                    }
                }
                // preval(lambda, ...): the lambda itself, pre-folded at plan time (the review of B3 step 2b's M4,
                // 2026-11-24: tds::sort::testSimpleSortAscWithPreval's sort was out of sight)
                if (query instanceof TypedNativeCall pv
                        && com.legend.builtin.NativeFn.Handle.of(pv.callee().id()).orElse(null)
                                == com.legend.builtin.NativeFn.Handle.PREVAL
                        && !pv.args().isEmpty()) {
                    query = pv.args().get(0);
                }
                if (query instanceof com.legend.compiler.spec.typed.TypedLambda lam && !lam.body().isEmpty()) {
                    return of(lam.body().get(lam.body().size() - 1), lets, seen, hook);
                }
                return OrderView.INCIDENTAL;
            }
            if (ORDER_DESTROYING.contains(fqn)) {
                return OrderView.INCIDENTAL;
            }
            if (ORDER_COMBINING.contains(fqn)) {
                // a collection's concatenate or union: the language's order over its inputs' -- as ordered as the
                // least ordered of them (an input in arrival order leaves the whole in arrival order)
                for (TypedSpec arg : c.args()) {
                    if (of(arg, lets, seen, hook) == OrderView.INCIDENTAL) {
                        return OrderView.INCIDENTAL;
                    }
                }
                return OrderView.DEFINED;
            }
            // a function the rule does not name: as ordered as what it was applied to
            return leastOrdered(c, c.args(), lets, seen, hook);
        }
        if (s instanceof com.legend.compiler.spec.typed.TypedGetAll
                || s instanceof com.legend.compiler.spec.typed
                        .TypedTableReference
                || s instanceof com.legend.compiler.spec.typed
                        .TypedRawSqlRelation
                || s instanceof com.legend.compiler.spec.typed
                        .TypedCatalogGrid
                // a store's view, a recursion (a UNION ALL of its steps) and a join's slot are rows in arrival order
                // as a table's are (named 2026-11-27: each had fallen to DEFINED)
                || s instanceof com.legend.compiler.spec.typed.TypedViewRelation
                || s instanceof com.legend.compiler.spec.typed.TypedRecurse
                || s instanceof com.legend.compiler.spec.typed.TypedJoinSlot) {
            return OrderView.INCIDENTAL;
        }
        if (s instanceof com.legend.compiler.spec.typed.TypedVariable v) {
            if (!seen.add(v.name())) {
                return OrderView.DEFINED;
            }
            for (int i = lets.size() - 1; i >= 0; i--) {
                if (lets.get(i) instanceof
                        com.legend.compiler.spec.typed.TypedLet l
                        && l.name().equals(v.name())) {
                    return of(l.value(), lets, seen, hook);
                }
            }
            // unresolvable binding = an execution frame ($result): with the
            // splice in hand its values read IS the frame's chain (a
            // compiler-minted read, AssertConditions.valuesRead); without it,
            // a store query by construction
            if (hook != null) {
                TypedSpec read = com.legend.compiler.spec.AssertConditions.valuesRead(v);
                TypedSpec chain = hook.apply(read, java.util.Set.of());
                if (chain != read) {
                    return of(chain, lets, seen, hook);
                }
            }
            return OrderView.INCIDENTAL;
        }
        // a graph fetch / serialize keeps its ROOT query's order (the
        // engine's graph result is the root SQL's arrival order; a nested
        // property's order is the mapping's, not the chain's)
        // a relation's aggregate with no grouping (TypedAggregate) is one row, whose order is defined (B3 step 4,
        // 2026-11-24: it left the order-destroying nodes below with its native above)
        if (s instanceof com.legend.compiler.spec.typed.TypedAggregate) {
            return OrderView.DEFINED;
        }
        if (s instanceof com.legend.compiler.spec.typed.TypedGraphFetch gf) {
            return of(gf.source(), lets, seen, hook);
        }
        if (s instanceof com.legend.compiler.spec.typed.TypedSerializeGraph sg) {
            return of(sg.source(), lets, seen, hook);
        }
        if (s instanceof com.legend.compiler.spec.typed.TypedSerialize sz) {
            return of(sz.source(), lets, seen, hook);
        }
        // a grouping / join / concatenation / pivot leaves NO order behind
        // in SQL (a GROUP BY, a join, a UNION have none): the chain's
        // order is incidental past them unless a later sort names it
        if (s instanceof com.legend.compiler.spec.typed.TypedGroupBy
                || s instanceof com.legend.compiler.spec.typed.TypedJoin
                || s instanceof com.legend.compiler.spec.typed.TypedAsOfJoin
                || s instanceof com.legend.compiler.spec.typed.TypedConcatenate
                || s instanceof com.legend.compiler.spec.typed.TypedPivot) {
            return OrderView.INCIDENTAL;
        }
        // an extend keeps its source's rows in order
        if (s instanceof com.legend.compiler.spec.typed.TypedExtend
                || s instanceof com.legend.compiler.spec.typed.TypedExtendAgg
                || s instanceof com.legend.compiler.spec.typed.TypedExtendWindow) {
            List<TypedSpec> ch = s.children();
            return ch.isEmpty() ? OrderView.DEFINED
                    : of(ch.get(0), lets, seen, hook);
        }
        // order-preserving wrappers descend to their SOURCE (first
        // child); anything else keeps the language's defined order
        if (s instanceof com.legend.compiler.spec.typed.TypedFilter
                || s instanceof com.legend.compiler.spec.typed.TypedProject
                || s instanceof com.legend.compiler.spec.typed.TypedSelect
                || s instanceof com.legend.compiler.spec.typed.TypedRename
                || s instanceof com.legend.compiler.spec.typed.TypedDistinct
                || s instanceof com.legend.compiler.spec.typed.TypedLimit
                || s instanceof com.legend.compiler.spec.typed.TypedDrop
                || s instanceof com.legend.compiler.spec.typed.TypedSlice
                || s instanceof com.legend.compiler.spec.typed.TypedMap
                || s instanceof com.legend.compiler.spec.typed
                        .TypedPropertyAccess
                || s instanceof com.legend.compiler.spec.typed.TypedCast
                || s instanceof com.legend.compiler.spec.typed.TypedFrom
                || s instanceof com.legend.compiler.spec.typed.TypedNavigate
                || s instanceof com.legend.compiler.spec.typed
                        .TypedMilestonedAccess) {
            // (a to-many property read of ONE object picked from a sorted read -- $sorted->toOne().addresses -- is
            // answered by the parents' sort, which does not order the children: recorded, register S431. It cannot
            // be told here from the rows of a sorted result read through its envelope, $result.values.rows, which
            // ARE in the sort's order: an attempt to tell them by "many read from one" refused every sorted frame
            // read, 2026-11-27)
            List<TypedSpec> ch = s.children();
            return ch.isEmpty() ? OrderView.DEFINED
                    : of(ch.get(0), lets, seen, hook);
        }
        // a node the rule does not name: as ordered as what it was made of
        return leastOrdered(s, s.children(), lets, seen, hook);
    }

    /**
     * The order of a function or node the rule does not name, {@code s}, applied to {@code inputs}: DEFINED where it
     * is one value (one value has no order to compare); else INCIDENTAL where any many-valued input is -- a lambda
     * read as its answer (an {@code if}'s branch, a thunk), its parameters values the walk cannot see -- and DEFINED
     * otherwise. Never SORTED: {@code reverse} of a sorted list is ordered, not in its sort's order.
     */
    private static OrderView leastOrdered(TypedSpec s, List<TypedSpec> inputs, List<TypedSpec> lets,
            java.util.Set<String> seen,
            java.util.function.@com.legend.base.Nullable BiFunction<TypedSpec, java.util.Set<String>, TypedSpec> hook) {
        if (oneValue(s)) {
            return OrderView.DEFINED;
        }
        // the names the node itself binds are values the walk cannot see (a match's parameter, its extra one): read as
        // a literal, never as a frame's rows -- a variable no let binds is taken for an execution frame's
        List<TypedSpec> own = lets;
        if (s instanceof com.legend.compiler.spec.typed.TypedMatch m) {
            own = new java.util.ArrayList<>(lets);
            own.add(unseen(m.param(), s));
            for (String extra : m.extraParam().stream().toList()) {
                own.add(unseen(extra, s));
            }
        } else if (s instanceof com.legend.compiler.spec.typed.TypedMatchRuntime mr) {
            own = new java.util.ArrayList<>(lets);
            for (var arm : mr.arms()) {
                own.add(unseen(arm.param(), s));
            }
            for (String extra : mr.extraParam().stream().toList()) {
                own.add(unseen(extra, s));
            }
        }
        for (TypedSpec input : inputs) {
            TypedSpec read = input;
            List<TypedSpec> scope = own;
            if (input instanceof com.legend.compiler.spec.typed.TypedLambda lambda) {
                if (lambda.body().isEmpty()) {
                    continue;
                }
                read = lambda.body().get(lambda.body().size() - 1);
                scope = new java.util.ArrayList<>(own);
                for (String p : lambda.parameters()) {
                    // (the rule OrderedAsserts.rewrite has for a lambda it walks into)
                    scope.add(unseen(p, lambda));
                }
                scope.addAll(lambda.body().subList(0, lambda.body().size() - 1));
            }
            if (!oneValue(read) && of(read, scope, new java.util.HashSet<>(seen), hook) == OrderView.INCIDENTAL) {
                return OrderView.INCIDENTAL;
            }
        }
        return OrderView.DEFINED;
    }

    /**
     * THE DATABASE'S CHOICE (the order rule's three shapes; the user, 2026-12-07, decisions 19 and 20: "it should let
     * users write those but assert should not be allowed on those"): whether WHICH values {@code side} holds, or what a
     * value of it holds, is the database's choice -- so no comparison, in order or in any order, can judge it, and the
     * only fix is a sort. Two shapes, read by the same walk as {@link #of}:
     * <ul>
     *   <li>a limit, take, drop, slice, tail or init with no sort over rows whose order is not defined
     *       ({@link #INCIDENTAL}): which rows come back is the database's (a table written into the program keeps its
     *       written order, so a limit of it is no choice);</li>
     *   <li>a group's values gathered into one value with no order of its own -- {@code joinStrings}, a list, a
     *       {@code hashCode} or a {@code first} over a group or a relation's rows (register S446) -- unless the
     *       aggregate orders them ({@code sortBy} before {@code joinStrings}); a sort of the grouped rows does not
     *       order a group's values.</li>
     * </ul>
     * Everything made from such a side is the database's choice too. A product query is never refused for it; an
     * equality over it is.
     */
    public static boolean chosenByTheDatabase(TypedSpec side, List<TypedSpec> lets) {
        return chosen(side, lets, new java.util.HashSet<>(), 0) != NOT_CHOSEN;
    }

    /** What of a side is the database's choice: nothing, a gathered cell's content (the rows themselves are fixed), or
     *  which rows it holds. Ordered: the larger wins where two meet. */
    private static final int NOT_CHOSEN = 0;
    private static final int CELLS_CHOSEN = 1;
    private static final int ROWS_CHOSEN = 2;

    /** The calls that pick rows by their place in the input: which ones, where the input's order is not defined. */
    private static final java.util.Set<String> PICKING = java.util.Set.of(
            com.legend.builtin.Pure.LIMIT__T_MANY__INTEGER_1.qualifiedName(),
            com.legend.builtin.Pure.LIMIT__RELATION_1__INTEGER_1.qualifiedName(),
            com.legend.builtin.Pure.LIMIT__TDS_1__INTEGER_0_1.qualifiedName(),
            com.legend.builtin.Pure.TAKE__T_MANY__INTEGER_1.qualifiedName(),
            com.legend.builtin.Pure.DROP__T_MANY__INTEGER_1.qualifiedName(),
            com.legend.builtin.Pure.DROP__RELATION_1__INTEGER_1.qualifiedName(),
            com.legend.builtin.Pure.SLICE__T_MANY__INTEGER_1__INTEGER_1.qualifiedName(),
            com.legend.builtin.Pure.SLICE__RELATION_1__INTEGER_1__INTEGER_1.qualifiedName(),
            com.legend.builtin.Pure.TAIL__T_MANY.qualifiedName(),
            com.legend.builtin.Pure.INIT__T_MANY.qualifiedName());

    /** A relation's joinStrings with no order of its own: its text joins the rows in the order they arrive. */
    private static final java.util.Set<com.legend.model.FunctionId> JOINING_ROWS = java.util.Set.of(
            com.legend.model.FunctionId.of(com.legend.builtin.Pure.JOIN_STRINGS__RELATION_1__FUNCTION_1__STRING_1),
            com.legend.model.FunctionId.of(com.legend.builtin.Pure.JOIN_STRINGS__RELATION_1__COL_SPEC_1__STRING_1));

    /** THE CLOSED LIST of functions whose answer depends neither on which rows were chosen nor on their order, nor on
     *  what a chosen cell holds: how many there are, and whether there are any (the orchestrator's brief of 2026-12-07,
     *  decision 19 (b): "size, count, isEmpty, isNotEmpty. Nothing else. A sum or a max over a pick still depends on
     *  which rows were picked"). */
    private static boolean clears(TypedNativeCall c) {
        com.legend.model.FunctionId id = c.callee().id();
        return com.legend.builtin.Pure.AT_COLLECTION_SIZE.contains(id)
                || com.legend.builtin.Pure.AT_RELATION_SIZE.contains(id)
                || com.legend.builtin.Pure.AT_COLLECTION_COUNT.contains(id)
                || com.legend.builtin.Pure.AT_COLLECTION_IS_EMPTY.contains(id)
                || com.legend.builtin.Pure.AT_COLLECTION_IS_NOT_EMPTY.contains(id);
    }

    private static int chosen(TypedSpec s, List<TypedSpec> lets, java.util.Set<String> seen, int depth) {
        if (depth > 64 || s instanceof com.legend.compiler.spec.typed.TypedLambda
                || s instanceof com.legend.compiler.spec.typed.TypedPrinted) {
            return NOT_CHOSEN;
        }
        if (s instanceof TypedNativeCall c && clears(c)) {
            // a count or an emptiness over what was picked: the number of rows a pick keeps is no choice (only which)
            return NOT_CHOSEN;
        }
        TypedSpec picked = s instanceof com.legend.compiler.spec.typed.TypedLimit l ? l.source()
                : s instanceof com.legend.compiler.spec.typed.TypedDrop d ? d.source()
                : s instanceof com.legend.compiler.spec.typed.TypedSlice sl ? sl.source()
                : s instanceof TypedNativeCall c && PICKING.contains(c.callee().qualifiedName()) && !c.args().isEmpty()
                        ? c.args().get(0) : null;
        if (picked != null && of(picked, lets) == INCIDENTAL) {
            return ROWS_CHOSEN;
        }
        if (s instanceof TypedNativeCall c && JOINING_ROWS.contains(c.callee().id()) && !c.args().isEmpty()
                && of(c.args().get(0), lets) == INCIDENTAL) {
            return ROWS_CHOSEN;
        }
        int level = NOT_CHOSEN;
        List<com.legend.compiler.spec.typed.TypedAggCol> aggs =
                s instanceof com.legend.compiler.spec.typed.TypedGroupBy g ? g.aggs()
                : s instanceof com.legend.compiler.spec.typed.TypedAggregate a ? a.aggs()
                : s instanceof com.legend.compiler.spec.typed.TypedExtendAgg e ? e.aggs() : List.of();
        for (com.legend.compiler.spec.typed.TypedAggCol agg : aggs) {
            if (agg.order().isEmpty() && gathersInOrder(agg.reduce())) {
                level = CELLS_CHOSEN;
            }
        }
        if (s instanceof com.legend.compiler.spec.typed.TypedVariable v) {
            if (!seen.add(v.name())) {
                return NOT_CHOSEN;
            }
            for (int i = lets.size() - 1; i >= 0; i--) {
                if (lets.get(i) instanceof com.legend.compiler.spec.typed.TypedLet let && let.name().equals(v.name())) {
                    return chosen(let.value(), lets.subList(0, i), seen, depth + 1);
                }
            }
            return NOT_CHOSEN;
        }
        if (s instanceof TypedNativeCall c && EXECUTE_FRAMES.contains(c.callee().qualifiedName())
                && !c.args().isEmpty()) {
            TypedSpec query = c.args().get(0);
            if (query instanceof com.legend.compiler.spec.typed.TypedVariable qv) {
                return chosen(qv, lets, seen, depth + 1);
            }
            return query instanceof com.legend.compiler.spec.typed.TypedLambda lam && !lam.body().isEmpty()
                    ? chosen(lam.body().get(lam.body().size() - 1), lets, seen, depth + 1) : NOT_CHOSEN;
        }
        // a map whose every value is a count or an emptiness of what it reads ($r.hashValue->isNotEmpty()): a gathered
        // cell's content no longer shows (which rows were chosen still does)
        TypedSpec mapped = s instanceof com.legend.compiler.spec.typed.TypedMap m ? m.source()
                : s instanceof TypedNativeCall c && c.args().size() == 2
                        && (c.callee().qualifiedName().equals(
                                com.legend.builtin.Pure.MAP__T_MANY__FUNCTION_1.qualifiedName())
                                || c.callee().qualifiedName().equals(
                                        com.legend.builtin.Pure.MAP__RELATION_1__FUNCTION_1.qualifiedName()))
                        ? c.args().get(0) : null;
        TypedSpec mapper = s instanceof com.legend.compiler.spec.typed.TypedMap m ? m.mapper()
                : mapped != null ? ((TypedNativeCall) s).args().get(1) : null;
        if (mapped != null && mapper instanceof com.legend.compiler.spec.typed.TypedLambda lam && !lam.body().isEmpty()
                && lam.body().get(lam.body().size() - 1) instanceof TypedNativeCall last && clears(last)) {
            int source = chosen(mapped, lets, seen, depth + 1);
            return source == ROWS_CHOSEN ? ROWS_CHOSEN : NOT_CHOSEN;
        }
        for (TypedSpec k : s.children()) {
            level = Math.max(level, chosen(k, lets, seen, depth + 1));
            if (level == ROWS_CHOSEN) {
                return level;
            }
        }
        return level;
    }

    /** Whether a group's reduction {@code reduce} answers from the order its values arrive in: it joins them as text,
     *  hashes them, picks the first, or gathers them into a list. */
    private static boolean gathersInOrder(com.legend.compiler.spec.typed.TypedLambda reduce) {
        if (reduce.body().isEmpty()) {
            return false;
        }
        TypedSpec last = reduce.body().get(reduce.body().size() - 1);
        if (last instanceof TypedNativeCall c) {
            com.legend.model.FunctionId id = c.callee().id();
            if (com.legend.builtin.Pure.AT_STRING_JOIN_STRINGS.contains(id)
                    || com.legend.builtin.Pure.AT_HASH_HASH_CODE.contains(id)
                    || com.legend.builtin.Pure.AT_COLLECTION_FIRST.contains(id)) {
                return true;
            }
        }
        // the group's values themselves, or a list made from them
        com.legend.compiler.element.type.ExprType info = last.info();
        return !(info.multiplicity() instanceof com.legend.compiler.element.type.Multiplicity.Bounded b
                && b.upper() != null && b.upper() <= 1);
    }

    /** {@code name} bound to a value the walk cannot see (a lambda's or a match's parameter, a query's): read as a
     *  written value, whose order is the language's. */
    static TypedSpec unseen(String name, TypedSpec at) {
        return new com.legend.compiler.spec.typed.TypedLet(name, new com.legend.compiler.spec.typed.TypedCollection(
                List.of(), at.info(), false, false), at.info());
    }

    /** Whether {@code s} is one value at most: to-one or zero-to-one, and no relation. */
    private static boolean oneValue(TypedSpec s) {
        com.legend.compiler.element.type.ExprType info = s.info();
        return info.multiplicity() instanceof com.legend.compiler.element.type.Multiplicity.Bounded b
                && b.upper() != null && b.upper() <= 1
                && !com.legend.compiler.element.type.Type.isRelation(info.type());
    }
}
