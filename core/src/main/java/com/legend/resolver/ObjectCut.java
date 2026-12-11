// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.resolver;

import com.legend.compiler.element.ModelContext;
import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.type.Multiplicity;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedDistinct;
import com.legend.compiler.spec.typed.TypedFilter;
import com.legend.compiler.spec.typed.TypedDrop;
import com.legend.compiler.spec.typed.TypedJoin;
import com.legend.compiler.spec.typed.TypedJoinSlot;
import com.legend.compiler.spec.typed.TypedLambda;
import com.legend.compiler.spec.typed.TypedLimit;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedNavigate;
import com.legend.compiler.spec.typed.TypedPropertyAccess;
import com.legend.compiler.spec.typed.TypedSlice;
import com.legend.compiler.spec.typed.TypedSort;
import com.legend.compiler.spec.typed.TypedSortBy;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedVariable;

import com.legend.error.NotImplementedException;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * A positional cut ({@code take}, {@code drop}, {@code slice}) on a class query counts the class's OBJECTS, in every
 * shape (docs/designs/2026-12-11-positional-cut-counts-objects.md). Pure's {@code take} is "the first count elements of
 * a collection" (legend-pure, essential/collection/slice/take.pure): of {@code Person.all()}, people.
 *
 * <p>The resolver joins every navigation a chain reads, so a to-many join gives a row per element and a cut over the
 * joined rows counts rows. One rule instead: a query with a cut answers what the same query without the cut answers,
 * restricted to the objects the cut selects, in the same order. Two steps, in SQL an {@code IN} with a top-level
 * {@code ORDER BY}:
 * <ol>
 *   <li>the OBJECTS: the ops from the cut down, over the joined rows, made one row per object (a distinct on the
 *   object's key and the columns the ordering reads) before the first sort or cut;</li>
 *   <li>the ROWS: the joined rows inner-joined to those objects on the key (the distinct key list: an {@code IN}), every
 *   op but the positional ones applied again, in one {@code ORDER BY}: the outermost sort's key, then the object's key,
 *   so an object's rows stay together, as in Pure.</li>
 * </ol>
 * Only when a path the chain reads crosses a property of many values; a graph fetch and {@code first()} count objects
 * already. The key is the mapping source's primary key; a source with none is refused by name.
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
            List<String> key) {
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
                // one row per object, ordered by its key: the sorts above keep that order among their ties
                // (Sorts.sortBy), so the cut takes the first objects of the order the rows come in
                objects = byKey(distinct(objects, cols), key);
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
        // one ORDER BY: the sort's key first, the object's key after it (a sort over a sorted relation keeps the
        // relation's order behind its own key: Sorts.sortBy, Pure's stable sort)
        TypedSpec out = byKey(rows, key);
        return last == null ? out : new TypedSortBy(out, sortKey.apply(last), last.ascending(), last.keyAlias(),
                out.info());
    }

    /** The object's key: the primary key of its mapping's source (its main table's, seen through the class mapping's
     *  join slots and filter; a mapping {@code ~groupBy} or {@code ~distinct}, its columns), read on the joined row. A
     *  source with none is refused by name: a whole row cannot tell two equal rows apart (the design's question 1, the
     *  user, 2026-12-11). */
    static List<String> key(ModelContext ctx, ClassSource cs, TypedSpec full) {
        Set<String> onRow = new LinkedHashSet<>();
        for (Type.Column c : Type.requireRelationSchema(full.info().type()).columns()) {
            onRow.add(c.name());
        }
        List<String> pk = keyOf(cs.pipeline(), ctx);
        if (pk.isEmpty() || !onRow.containsAll(pk)) {
            throw new NotImplementedException("a positional cut (take, drop, slice) on " + cs.classFqn()
                    + " before a read of a property of many values counts its objects by their key, and its mapping's"
                    + " source declares no primary key" + (pk.isEmpty() ? "" : " its rows carry") + ": declare one");
        }
        return pk;
    }

    private static List<String> keyOf(TypedSpec n, ModelContext ctx) {
        return switch (n) {
            case TypedJoinSlot js -> keyOf(js.source(), ctx);
            case TypedNavigate nav -> keyOf(nav.source(), ctx);
            case TypedFilter f -> keyOf(f.source(), ctx);
            default -> PkInference.infer(n, ctx);
        };
    }

    /** {@code rows} ordered by the object's key. */
    private static TypedSpec byKey(TypedSpec rows, List<String> key) {
        return new TypedSort(rows, key.stream().map(k -> new TypedSort.TypedSortKey(k, true, null)).toList(),
                rows.info());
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
