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
import com.legend.compiler.spec.typed.TypedLambda;
import com.legend.compiler.spec.typed.TypedLimit;
import com.legend.compiler.spec.typed.TypedNativeCall;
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

    /** The navigation paths the joined rows JOIN: each association join's chain, and each path whose head is joined
     *  (an association join's, or a navigation the root materializes), whole: the hops after a joined head ride its
     *  join (a chained join, or the target's own navigation inside it). A path whose head a filter reads through an
     *  {@code EXISTS}, or an aggregate through its own subselect, adds no row and is not one. */
    static Set<List<String>> joinedPaths(Set<String> joinChains, Set<String> demandedNavs,
            java.util.Map<String, String> navHeadByAlias, Set<List<String>> paths) {
        Set<List<String>> out = new LinkedHashSet<>();
        Set<String> heads = new LinkedHashSet<>();
        for (String chain : joinChains) {
            List<String> hops = List.of(chain.split("\\."));
            out.add(hops);
            heads.add(SyntheticHeads.realHead(hops.get(0)));
        }
        for (String alias : demandedNavs) {
            heads.add(SyntheticHeads.realHead(navHeadByAlias.getOrDefault(alias, alias)));
        }
        for (List<String> path : paths) {
            if (!path.isEmpty() && heads.contains(SyntheticHeads.realHead(path.get(0)))) {
                out.add(path);
            }
        }
        return out;
    }

    /** Whether a joined path crosses a property of many values: the joined rows hold more than one row per object. */
    static boolean fansOut(ModelContext ctx, ClassSource cs, Set<List<String>> joined) {
        for (List<String> path : joined) {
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
     * @param full       the joined rows (every navigation the chain reads)
     * @param ops        the chain's ops, outermost first
     * @param cut        the outermost positional op's index
     * @param foldOne    one op folded onto a pipeline, as the resolver folds it
     * @param sortKey    a sort's key substituted over the joined row
     * @param predicate  a filter's predicate substituted over the joined row
     * @param readsMany  whether an op reads a property of many values
     */
    static TypedSpec fold(Callees callees, ClassSource cs, TypedSpec full, List<TypedSpec> ops, int cut,
            BiFunction<TypedSpec, TypedSpec, TypedSpec> foldOne, Function<TypedSortBy, TypedLambda> sortKey,
            Function<TypedFilter, TypedLambda> predicate, java.util.function.Predicate<TypedSpec> readsMany,
            List<String> key) {
        // 1. the objects. The ops from the cut down: up to the first (deepest) cut its filters, over the joined rows (a
        //    filter and a sort commute, so every filter before the first cut runs here, whatever sort it follows);
        //    then one row per object -- its key and every column the sorts and the ops after the first cut read --
        //    ordered by the key; then those sorts, and the first cut and what follows it up to the outermost one, over
        //    the objects. An op after the first cut reads an object's own row: a read of many values there is refused.
        int first = cut;
        for (int i = ops.size() - 1; i >= cut; i--) {
            if (isCut(ops.get(i))) {
                first = i;
                break;
            }
        }
        TypedSpec objects = full;
        for (int i = ops.size() - 1; i > first; i--) {
            if (ops.get(i) instanceof TypedFilter) {
                objects = foldOne.apply(ops.get(i), objects);
            }
        }
        Set<String> cols = new LinkedHashSet<>(key);
        for (int i = ops.size() - 1; i >= cut; i--) {
            TypedSpec op = ops.get(i);
            if (op instanceof TypedSortBy sb) {
                cols.addAll(reads(sortKey.apply(sb)));
            } else if (i <= first && op instanceof TypedFilter f) {
                if (readsMany.test(op)) {
                    throw new NotImplementedException("a filter after a positional cut (take, drop, slice) on "
                            + cs.classFqn() + " reads a property of many values: the cut's objects are filtered by"
                            + " their own row, which holds one value each; filter before the cut, or read one value");
                }
                cols.addAll(reads(predicate.apply(f)));
            }
        }
        objects = byKey(distinct(objects, cols), key);
        List<TypedSortBy> order = new ArrayList<>();   // the sorts applied to the objects, innermost first
        for (int i = ops.size() - 1; i > first; i--) {
            if (ops.get(i) instanceof TypedSortBy sb) {
                objects = foldOne.apply(sb, objects);
                order.add(sb);
            }
        }
        // a filter over an ordered relation keeps no order a database promises: before the next sort (whose ties keep
        // the order before it: Pure's sort is stable) or cut, the order so far again, whole (the key, then each sort)
        boolean ordered = true;
        for (int i = first; i >= cut; i--) {
            TypedSpec op = ops.get(i);
            if (op instanceof TypedDistinct) {
                continue;   // the objects are distinct by their key
            }
            if (!ordered && !(op instanceof TypedFilter)) {
                objects = byKey(objects, key);
                for (TypedSortBy sb : order) {
                    objects = new TypedSortBy(objects, sortKey.apply(sb), sb.ascending(), sb.keyAlias(),
                            objects.info());
                }
                ordered = true;
            }
            objects = foldOne.apply(op, objects);
            if (op instanceof TypedSortBy sb) {
                order.add(sb);
            } else if (op instanceof TypedFilter) {
                ordered = false;
            }
        }
        // 2. the rows: the query without its positional ops -- every filter again, so a row the query keeps without
        //    the cut is the row it keeps with it -- over those objects alone, in the order asked: every sort, the
        //    outermost first (Pure's sort is stable: Sorts.sortBy carries a sorted relation's keys), then the
        //    object's key (an object's rows together)
        TypedSpec rows = semiJoin(callees, full, objects, key);
        List<TypedSortBy> sorts = new ArrayList<>();
        for (int i = ops.size() - 1; i >= 0; i--) {
            TypedSpec op = ops.get(i);
            if (isCut(op) || op instanceof TypedDistinct) {
                continue;   // the objects are cut, and distinct
            }
            if (op instanceof TypedSortBy sb) {
                sorts.add(sb);   // innermost first
                continue;
            }
            rows = foldOne.apply(op, rows);
        }
        TypedSpec out = byKey(rows, key);
        for (TypedSortBy sb : sorts) {
            out = new TypedSortBy(out, sortKey.apply(sb), sb.ascending(), sb.keyAlias(), out.info());
        }
        return out;
    }

    /** The object's key: lite's identity of the class (ClassSources: the mapping's declared {@code ~primaryKey}, else
     *  its main table's PRIMARY KEY, as legend-engine's resolvePrimaryKey; under a flattened navigation's prefix the
     *  last hop's; a union's, its arms' own keys), read on the joined row; on a milestoned table, its version's start dates too (all versions of one
     *  object are that many objects). A class lite cannot identify on these rows is refused by name (the design's
     *  question 1, the user, 2026-12-11). */
    static List<String> key(ModelContext ctx, ClassSource cs, TypedSpec full) {
        Set<String> onRow = new LinkedHashSet<>();
        for (Type.Column c : Type.requireRelationSchema(full.info().type()).columns()) {
            onRow.add(c.name());
        }
        List<String> key = new ArrayList<>();
        for (var e : cs.bindings().entrySet()) {
            if (com.legend.model.ClassMapping.isPrimaryKeyBinding(e.getKey())
                    && e.getValue() instanceof TypedPropertyAccess pa && pa.source() instanceof TypedVariable) {
                key.add(pa.property());
            }
        }
        if (key.isEmpty()) {
            // a union: each arm's own key, under its own name (null on the other arms' rows: the key's equality is
            // null-safe, two optional columns); the shared table key only when no arm has its own
            List<com.legend.model.KeyThread> threads = StackBuilder.keyThreads(ctx, cs.mappingFqn(), cs.classFqn());
            for (var t : threads) {
                if (!t.shared()) {
                    key.add(t.name());
                }
            }
            if (key.isEmpty()) {
                threads.forEach(t -> key.add(t.name()));
            }
        }
        if (key.isEmpty() || !onRow.containsAll(key)) {
            throw new NotImplementedException("a positional cut (take, drop, slice) on " + cs.classFqn()
                    + " before a read of a property of many values counts its objects by their identity, and lite"
                    + " finds none on its rows: declare a primary key (the mapping's ~primaryKey or the table's"
                    + " PRIMARY KEY)");
        }
        for (String version : versionColumns(ctx, cs)) {
            if (onRow.contains(version) && !key.contains(version)) {
                key.add(version);
            }
        }
        return key;
    }

    /** The start dates of a milestoned table's versions (business from, processing in), as the class's row names them
     *  (its flattened prefix). */
    private static List<String> versionColumns(ModelContext ctx, ClassSource cs) {
        List<String> out = new ArrayList<>();
        collectTables(cs.pipeline(), ctx, out, cs.composedPrefix());
        return out;
    }

    private static void collectTables(TypedSpec n, ModelContext ctx, List<String> out, String prefix) {
        if (n instanceof com.legend.compiler.spec.typed.TypedTableReference tr) {
            ctx.findTableDefinition(tr.store(), tr.table()).ifPresent(td -> {
                var ms = td.milestoning();
                if (ms != null && ms.business() != null && ms.business().from() != null) {
                    out.add(prefix + ms.business().from());
                }
                if (ms != null && ms.processing() != null && ms.processing().in() != null) {
                    out.add(prefix + ms.processing().in());
                }
            });
            return;
        }
        for (TypedSpec k : n.children()) {
            collectTables(k, ctx, out, prefix);
        }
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
        // the key compared as Pure compares an object's identity: null-safe over two optional columns (a union's
        // arms' own keys, each null on the other arms' rows), plain '=' over a key no row lacks (TypedJoin's
        // userCondition)
        return new TypedJoin(full, objects, AssociationJoins.innerKind(), condLam, Optional.of(PREFIX), null,
                new ExprType(Type.relation(new Type.RelationType(cols)), full.info().multiplicity()), true);
    }

    private static Type.Column column(Type.RelationType row, String name) {
        return row.columns().stream().filter(c -> c.name().equals(name)).findFirst()
                .orElseThrow(() -> new IllegalStateException("resolver bug: no key column " + name + " on " + row));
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
