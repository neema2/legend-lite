// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.resolver;

import com.legend.compiler.element.ModelContext;
import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.type.Multiplicity;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedDistinct;
import com.legend.compiler.spec.typed.TypedDrop;
import com.legend.compiler.spec.typed.TypedJoin;
import com.legend.compiler.spec.typed.TypedLambda;
import com.legend.compiler.spec.typed.TypedLimit;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedPropertyAccess;
import com.legend.compiler.spec.typed.TypedSlice;
import com.legend.compiler.spec.typed.TypedSortBy;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedVariable;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * SPIKE (not for merge): a positional cut ({@code take}, {@code drop}, {@code slice}) on a class query counts the
 * class's OBJECTS, in every shape. Pure's {@code take} is "the first count elements of a collection"
 * (legend-pure, essential/collection/slice/take.pure): of {@code Person.all()}, people.
 *
 * <p>The resolver materializes the root's rows with every navigation joined, so a to-many join multiplies a row per
 * element. The cut is computed in two steps instead:
 * <ol>
 *   <li>the OBJECTS: the ops from the cut down, over the joined rows, made one row per object (a distinct on the
 *   object's key and what the ordering reads) before the first sort or cut;</li>
 *   <li>the ROWS: every join, as without a cut, restricted to those objects by their key (an inner join), the ops
 *   above the cut on top, ordered by the cut's sort and then the object's key, so an object's rows stay together.</li>
 * </ol>
 */
final class ObjectCut {

    private static final String PREFIX = "__obj_";

    private ObjectCut() {
    }

    /** The outermost positional op's index in {@code ops} (outermost first); -1 when there is none. */
    static int outermostCut(List<TypedSpec> ops) {
        for (int i = 0; i < ops.size(); i++) {
            if (isCut(ops.get(i))) {
                return i;
            }
        }
        return -1;
    }

    static boolean isCut(TypedSpec op) {
        return op instanceof TypedLimit || op instanceof TypedDrop || op instanceof TypedSlice;
    }

    /** Whether a path the chain reads crosses a property of many values: the joined rows hold more than one row per
     *  object. */
    static boolean fansOut(ModelContext ctx, ClassSource cs, Set<List<String>> paths) {
        for (List<String> path : paths) {
            String cur = cs.classFqn();
            for (String hop : path) {
                var pr = ctx.findProperty(cur, SyntheticHeads.realHead(hop)).orElse(null);
                if (pr == null) {
                    break;
                }
                if (pr.multiplicity().isMany()) {
                    return true;
                }
                if (!(pr.type() instanceof Type.ClassType ct)) {
                    break;
                }
                cur = ct.fqn();
            }
        }
        return false;
    }

    /**
     * The ops folded with the cut counting objects.
     *
     * @param full    the joined rows (every navigation the chain reads)
     * @param ops     the chain's ops, outermost first
     * @param cut     the outermost positional op's index
     * @param foldOne one op folded onto a pipeline, as the resolver folds it
     * @param sortKey a sort's key substituted over the joined row
     */
    static TypedSpec fold(Callees callees, ClassSource cs, TypedSpec full, List<TypedSpec> ops, int cut,
            BiFunction<TypedSpec, TypedSpec, TypedSpec> foldOne, Function<TypedSortBy, TypedLambda> sortKey,
            String rowVar, List<String> key) {
        // 1. the objects
        TypedSpec objects = full;
        boolean deduped = false;
        for (int i = ops.size() - 1; i >= cut; i--) {
            TypedSpec op = ops.get(i);
            if (op instanceof TypedDistinct) {
                continue;   // one row per object already, or about to be (the dedup below)
            }
            if (!deduped && (op instanceof TypedSortBy || isCut(op))) {
                Set<String> cols = new LinkedHashSet<>(key);
                for (int j = i; j >= cut; j--) {
                    if (ops.get(j) instanceof TypedSortBy sb) {
                        cols.addAll(reads(sortKey.apply(sb)));
                    }
                }
                objects = distinct(objects, cols);
                deduped = true;
            }
            objects = foldOne.apply(op, objects);
        }
        // 2. the rows: the query without its positional ops -- every filter again, so a row the query keeps without
        //    the cut is the row it keeps with it -- over those objects alone, in the order asked: the outermost sort,
        //    then the object's key (an object's rows together)
        TypedSpec rows = semiJoin(callees, full, objects, key);
        TypedSortBy last = null;
        for (int i = ops.size() - 1; i >= 0; i--) {
            TypedSpec op = ops.get(i);
            if (isCut(op) || op instanceof TypedDistinct) {
                continue;   // the objects are cut, and distinct
            }
            if (op instanceof TypedSortBy sb) {
                last = sb;   // the outermost, once the loop ends
                continue;
            }
            rows = foldOne.apply(op, rows);
        }
        TypedSpec out = sortBy(rows, keyLambda(rows, rowVar, key.get(0)), true);
        return last == null ? out : new TypedSortBy(out, sortKey.apply(last), last.ascending(), last.keyAlias(),
                out.info());
    }

    /** The object's key: its main table's primary key, read on the joined row; else every own column the joined row
     *  carries (a key-less table: the row is the object). */
    static List<String> key(ModelContext ctx, ClassSource cs, TypedSpec full) {
        Set<String> onRow = new LinkedHashSet<>();
        for (Type.Column c : Type.requireRelationSchema(full.info().type()).columns()) {
            onRow.add(c.name());
        }
        var table = tableOf(cs.pipeline());
        if (table != null) {
            List<String> pk = new ArrayList<>();
            ctx.findTableDefinition(table.store(), table.table()).ifPresent(td -> {
                for (var c : td.columns()) {
                    if (c.primaryKey()) {
                        pk.add(c.name());
                    }
                }
            });
            if (!pk.isEmpty() && onRow.containsAll(pk)) {
                return pk;
            }
        }
        List<String> own = new ArrayList<>();
        for (Type.Column c : cs.rowType().columns()) {
            if (onRow.contains(c.name())) {
                own.add(c.name());
            }
        }
        return own;
    }

    private static com.legend.compiler.spec.typed.@com.legend.base.Nullable TypedTableReference tableOf(TypedSpec n) {
        if (n instanceof com.legend.compiler.spec.typed.TypedTableReference tr) {
            return tr;
        }
        for (TypedSpec k : n.children()) {
            var t = tableOf(k);
            if (t != null) {
                return t;
            }
        }
        return null;
    }

    private static TypedSpec distinct(TypedSpec pipe, Set<String> cols) {
        Type.RelationType row = Type.requireRelationSchema(pipe.info().type());
        List<Type.Column> kept = row.columns().stream().filter(c -> cols.contains(c.name())).toList();
        return new TypedDistinct(pipe, kept.stream().map(Type.Column::name).toList(),
                new ExprType(Type.relation(new Type.RelationType(kept)), pipe.info().multiplicity()));
    }

    private static TypedSpec semiJoin(Callees callees, TypedSpec full, TypedSpec objects, List<String> key) {
        Type.RelationType left = Type.requireRelationSchema(full.info().type());
        Type.RelationType right = Type.requireRelationSchema(objects.info().type());
        ExprType one = ExprType.one(Type.Primitive.BOOLEAN);
        String lv = "__l";
        String rv = "__r";
        var equal = java.util.Objects.requireNonNull(callees.equal(), "resolver bug: no equal registration");
        TypedSpec cond = null;
        for (String k : key) {
            Type.Column lc = column(left, k);
            Type.Column rc = column(right, k);
            TypedSpec eq = new TypedNativeCall(equal, List.of(
                    new TypedPropertyAccess(new TypedVariable(lv, ExprType.one(left)), lc.name(),
                            new ExprType(lc.type(), lc.multiplicity())),
                    new TypedPropertyAccess(new TypedVariable(rv, ExprType.one(right)), rc.name(),
                            new ExprType(rc.type(), rc.multiplicity()))), one);
            cond = cond == null ? eq : new TypedNativeCall(callees.bool("and"), List.of(cond, eq), one);
        }
        TypedLambda condLam = new TypedLambda(List.of(lv, rv), List.of(java.util.Objects.requireNonNull(cond)),
                new ExprType(new Type.FunctionType(
                        List.of(new Type.Param(left, Multiplicity.Bounded.ONE),
                                new Type.Param(right, Multiplicity.Bounded.ONE)),
                        new Type.Param(Type.Primitive.BOOLEAN, Multiplicity.Bounded.ONE)), Multiplicity.Bounded.ONE));
        List<Type.Column> cols = new ArrayList<>(left.columns());
        for (Type.Column c : right.columns()) {
            cols.add(new Type.Column(PREFIX + c.name(), c.type(), c.multiplicity()));
        }
        return new TypedJoin(full, objects, AssociationJoins.innerKind(), condLam, Optional.of(PREFIX), null,
                new ExprType(Type.relation(new Type.RelationType(cols)), full.info().multiplicity()), false);
    }

    private static Type.Column column(Type.RelationType row, String name) {
        return row.columns().stream().filter(c -> c.name().equals(name)).findFirst()
                .orElseThrow(() -> new IllegalStateException("spike: no key column " + name + " on " + row));
    }

    private static TypedLambda keyLambda(TypedSpec rows, String rowVar, String col) {
        Type.RelationType row = Type.requireRelationSchema(rows.info().type());
        Type.Column c = column(row, col);
        TypedSpec read = new TypedPropertyAccess(new TypedVariable(rowVar, ExprType.one(row)), c.name(),
                new ExprType(c.type(), c.multiplicity()));
        return new TypedLambda(List.of(rowVar), List.of(read),
                new ExprType(new Type.FunctionType(List.of(new Type.Param(row, Multiplicity.Bounded.ONE)),
                        new Type.Param(c.type(), c.multiplicity())), Multiplicity.Bounded.ONE));
    }

    private static TypedSpec sortBy(TypedSpec rows, TypedLambda key, boolean ascending) {
        return new TypedSortBy(rows, key, ascending, null, rows.info());
    }

    /** The row's columns a substituted lambda reads. */
    private static Set<String> reads(TypedLambda l) {
        Set<String> out = new LinkedHashSet<>();
        String v = l.parameters().get(0);
        for (TypedSpec b : l.body()) {
            collect(b, v, out);
        }
        return out;
    }

    private static void collect(TypedSpec n, String v, Set<String> out) {
        if (n instanceof TypedPropertyAccess pa && pa.source() instanceof TypedVariable tv && tv.name().equals(v)) {
            out.add(pa.property());
        }
        for (TypedSpec k : n.children()) {
            collect(k, v, out);
        }
    }
}
