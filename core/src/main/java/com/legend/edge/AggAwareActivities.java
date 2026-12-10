// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;


import com.legend.compiler.element.ModelContext;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedFilter;
import com.legend.compiler.spec.typed.TypedFrom;
import com.legend.compiler.spec.typed.TypedGetAll;
import com.legend.compiler.spec.typed.TypedLambda;
import com.legend.compiler.spec.typed.TypedMap;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedProject;
import com.legend.compiler.spec.typed.TypedPropertyAccess;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedVariable;
import com.legend.model.ClassMapping;
import com.legend.model.LegacyMappingDefinition;

import java.util.ArrayList;
import java.util.List;

/**
 * LEGEND-ENGINE'S PRINT OF A ROUTED QUERY, written at its door where a test reads it (census C15 of the one-edition
 * program, 2026-12-03; the user's ruling of that day, plan of record item 35: "kept, as a product fact -- the set an
 * aggregation-aware query was routed to -- which legend-engine's door prints in its own text from that fact and the
 * query it was given"). For a query whose root class an AggregationAware set maps, legend-engine records ONE
 * {@code AggregationAwareActivity} whose {@code rewrittenQuery} is the routed query's print -- the query re-pointed at
 * the set it was routed to ({@code ' | [SCT_Main Class Wholesales].all() -> ...;'}); lite's activity records the set
 * itself ({@code StoreResolver#routedSets}, {@code planner.PlanAllocations}). Where a test body's assert reads that
 * property, the door takes the read as a print ({@link PrintedRelations}; the print rule): the read is planned as any
 * side, and the edge writes the text from the set the product answered and the query the test executed
 * ({@link Routed#text}).
 *
 * <p>The print follows legend-engine's routed ValueSpecification spelling: lambda parameters {@code name:FQN[1]},
 * statements {@code ;}-terminated, chain steps {@code ' -> '}-separated, string literals single-quoted, automap hops
 * as {@code map(v_automap:FQN[1] | ...)} steps; the main set named as legend-engine's protocol names it,
 * {@code <id>_Main}. {@link #routed} answers null for a shape this printer does not know: the read is left as written,
 * and the test compares lite's fact.
 *
 * <p>Until 2026-12-03 the compatibility edge's form of the planner's two-form {@code RoutedQueries} (J5 of the edge
 * audit, 2026-11-17), which wrote the whole row while the query was planned and asked the router a second time.
 */
public final class AggAwareActivities {

    private AggAwareActivities() {
    }

    /** The property of legend-engine's {@code AggregationAwareActivity} that holds the routed query's print. */
    private static final String REWRITTEN_QUERY = "rewrittenQuery";

    private static final String ACTIVITY = "meta::pure::mapping::aggregationAware::AggregationAwareActivity";

    /** The routed print of an executed query, all but the set it was routed to: the main set's id in lite's model
     *  ({@code mainSet}), the root class's simple name and the chain's steps as legend-engine spells them. */
    public record Routed(String mainSet, String className, String steps) {

        /** legend-engine's {@code rewrittenQuery} of the query routed to {@code routedTo}, lite's fact: the main set
         *  named as legend-engine's protocol names it ({@code <id>_Main}), an aggregate view by its own id. */
        public String text(String routedTo) {
            return " | [" + (routedTo.equals(mainSet) ? routedTo + "_Main" : routedTo) + " Class " + className
                    + "].all()" + steps + ";";
        }
    }

    /** Whether {@code e} reads an {@code AggregationAwareActivity}'s {@code rewrittenQuery} (its shape alone). */
    static boolean readsARoutedQuery(TypedSpec e) {
        return e instanceof TypedPropertyAccess pa && pa.property().equals(REWRITTEN_QUERY)
                && pa.source().info().type() instanceof Type.ClassType ct && ct.fqn().equals(ACTIVITY);
    }

    /** The routed print of the query whose activity {@code e} reads ({@link #readsARoutedQuery}), after
     *  {@code lets}: the activity read from an {@code execute(...)}'s result's {@code activities}, the query and the
     *  mapping that call was given, written or through their lets; null where the read reaches no such call, the
     *  query's root class is no AggregationAware set's, or a step is one this printer does not know. */
    public static @com.legend.base.Nullable Routed routed(TypedSpec e, List<TypedSpec> lets, ModelContext ctx) {
        if (!readsARoutedQuery(e)) {
            return null;
        }
        TypedNativeCall execute = executeRead(((TypedPropertyAccess) e).source(), lets);
        if (execute == null || execute.args().size() < 2) {
            return null;
        }
        TypedSpec query = com.legend.compiler.spec.typed.Lets.bound(execute.args().get(0), lets);
        TypedSpec mapping = com.legend.compiler.spec.typed.Lets.bound(execute.args().get(1), lets);
        if (!(query instanceof TypedLambda l) || l.body().size() != 1) {
            return null;
        }
        String mappingFqn = mapping instanceof com.legend.compiler.spec.typed.TypedPackageableRef ref
                ? ref.fullPath() : null;
        TypedSpec cur = l.body().get(0);
        List<TypedSpec> ops = new ArrayList<>();
        TypedGetAll root = null;
        while (cur != null) {
            switch (cur) {
                case TypedFrom f -> {
                    mappingFqn = f.mapping()
                            .map(com.legend.compiler.spec.typed.TypedPackageableRef::fullPath)
                            .orElse(mappingFqn);
                    cur = f.source();
                }
                case TypedGetAll g -> {
                    root = g;
                    cur = null;
                }
                default -> {
                    ops.add(0, cur);
                    List<TypedSpec> ch = cur.children();
                    cur = ch.isEmpty() ? null : ch.get(0);
                }
            }
        }
        if (root == null || mappingFqn == null) {
            return null;
        }
        String mainSet = com.legend.resolver.AggregationAwareRouting.mainSet(ctx, mappingFqn, root.classFqn());
        if (mainSet == null) {
            return null;
        }
        StringBuilder steps = new StringBuilder();
        for (TypedSpec op : ops) {
            if (!step(op, steps)) {
                return null;
            }
        }
        return new Routed(mainSet, root.classFqn().substring(root.classFqn().lastIndexOf("::") + 2),
                steps.toString());
    }

    /** The {@code execute(...)} call whose result's {@code activities} {@code e} reads: down each step's first operand
     *  (a cast, an {@code at}, a filter), through the lets a variable is bound to, past the {@code activities}
     *  property, to the call; null where it reaches anything else. */
    private static @com.legend.base.Nullable TypedNativeCall executeRead(TypedSpec e, List<TypedSpec> lets) {
        TypedSpec cur = e;
        boolean activities = false;
        while (cur != null) {
            if (cur instanceof TypedVariable v) {
                TypedSpec value = com.legend.compiler.spec.typed.Lets.bound(v, lets);
                if (value == v) {
                    return null;
                }
                cur = value;
                continue;
            }
            if (cur instanceof TypedNativeCall c && com.legend.builtin.NativeFn.Handle.isExecute(c.callee().id())) {
                return activities ? c : null;
            }
            if (cur instanceof TypedPropertyAccess pa && pa.property().equals("activities")) {
                activities = true;
            }
            List<TypedSpec> ch = cur.children();
            cur = ch.isEmpty() ? null : ch.get(0);
        }
        return null;
    }

    private static boolean step(TypedSpec op, StringBuilder sb) {
        switch (op) {
            case TypedFilter f -> {
                sb.append(" -> filter(");
                if (!lambda(f.predicate(), sb)) {
                    return false;
                }
                sb.append(')');
            }
            case TypedMap m -> {
                sb.append(" -> map(");
                if (!lambda(m.mapper(), sb)) {
                    return false;
                }
                sb.append(')');
            }
            // collection-position automap hop (.product over the class
            // collection): the engine routes it as a map step
            case TypedPropertyAccess pa
                    when pa.source().info().type()
                            instanceof Type.ClassType hc -> {
                sb.append(" -> map(v_automap:").append(hc.fqn())
                        .append("[1] | $v_automap.").append(pa.property())
                        .append(";)");
            }
            // restrict(['c']) types as the column-subset select
            case com.legend.compiler.spec.typed.TypedSelect sel -> {
                sb.append(" -> restrict(");
                boolean manyR = sel.columns().size() > 1;
                if (manyR) {
                    sb.append('[');
                }
                for (int i = 0; i < sel.columns().size(); i++) {
                    if (i > 0) {
                        sb.append(", ");
                    }
                    sb.append('\'').append(sel.columns().get(i)).append('\'');
                }
                if (manyR) {
                    sb.append(']');
                }
                sb.append(')');
            }
            case TypedProject p -> {
                sb.append(" -> project(");
                boolean many = p.columns().size() > 1;
                if (many) {
                    sb.append('[');
                }
                for (int i = 0; i < p.columns().size(); i++) {
                    if (i > 0) {
                        sb.append(", ");
                    }
                    if (!lambda(p.columns().get(i).fn(), sb)) {
                        return false;
                    }
                }
                if (many) {
                    sb.append(']');
                }
                sb.append(", ");
                if (many) {
                    sb.append('[');
                }
                for (int i = 0; i < p.columns().size(); i++) {
                    if (i > 0) {
                        sb.append(", ");
                    }
                    sb.append('\'').append(p.columns().get(i).name())
                            .append('\'');
                }
                if (many) {
                    sb.append(']');
                }
                sb.append(')');
            }
            default -> {
                return false;
            }
        }
        return true;
    }

    /** {@code name:FQN[1] | <body>;} — the routed lambda spelling. */
    private static boolean lambda(TypedLambda l, StringBuilder sb) {
        if (l.parameters().size() != 1 || l.body().size() != 1
                || !(com.legend.compiler.element.type.PlatformTypes
                        .functionTypeOf(l.info().type())
                        instanceof Type.FunctionType ft)
                || ft.params().size() != 1
                || !(ft.params().get(0).type() instanceof Type.ClassType pct)) {
            return false;
        }
        sb.append(l.parameters().get(0)).append(':').append(pct.fqn())
                .append("[1] | ");
        if (!expr(l.body().get(0), sb)) {
            return false;
        }
        sb.append(';');
        return true;
    }

    private static boolean expr(TypedSpec n, StringBuilder sb) {
        switch (n) {
            case TypedVariable v -> sb.append('$').append(v.name());
            case TypedPropertyAccess pa -> {
                if (!expr(pa.source(), sb)) {
                    return false;
                }
                // access THROUGH a property result routes as an automap
                // step ($x.product -> map(v_automap:Product[1] | …));
                // only the lambda param's own read prints inline
                if (!(pa.source() instanceof TypedVariable)
                        && pa.source().info().type()
                                instanceof Type.ClassType hc2) {
                    sb.append(" -> map(v_automap:").append(hc2.fqn())
                            .append("[1] | $v_automap.")
                            .append(pa.property()).append(";)");
                } else {
                    sb.append('.').append(pa.property());
                }
            }
            case TypedCString s ->
                    sb.append('\'').append(s.value()).append('\'');
            case TypedMap m -> {
                // automap hop in expression position:
                // $x.product -> map(v_automap:Product[1] | …;)
                if (!expr(m.source(), sb)) {
                    return false;
                }
                sb.append(" -> map(");
                if (!lambda(m.mapper(), sb)) {
                    return false;
                }
                sb.append(')');
            }
            case TypedNativeCall c when c.args().size() == 2
                    && "meta::pure::functions::boolean::equal"
                            .equals(com.legend.builtin.Comparisons.name(c.callee().qualifiedName())) -> {
                if (!expr(c.args().get(0), sb)) {
                    return false;
                }
                sb.append(" == ");
                return expr(c.args().get(1), sb);
            }
            default -> {
                return false;
            }
        }
        return true;
    }
}
