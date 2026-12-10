// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;

import java.util.List;

/**
 * THE REFEREE'S GATES for a verified chain (moved from the product's AssertVerdicts.ReplayGates and
 * AssertConditions.extentSubset, 2026-11-18, the edge audit's J40: the referee is the edge's, G6), derived ONCE from the
 * typed chain where the door recognises the assert (its record carries each, {@code SqlTextAtTheDoor.Judged}): the
 * extent-subset fact, the order view (ends in a sort = order is contract), and the tail-most sort's keys. Typed-tree
 * navigation only -- nothing evaluated.
 */
record ReplayGates(boolean extentSubset, boolean ordered, @com.legend.base.Nullable List<String> sortKeys,
        @com.legend.base.Nullable List<String> pageKeys) {

    static final ReplayGates NONE = new ReplayGates(false, false, null, null);

    static ReplayGates of(TypedSpec chain, List<TypedSpec> letPrefix) {
        boolean ordered = com.legend.compiler.spec.OrderView.of(chain, letPrefix)
                == com.legend.compiler.spec.OrderView.SORTED;
        TypedSpec pageInput = pageInput(chain);
        return new ReplayGates(extentSubset(chain), ordered,
                ordered ? sortKeys(chain, letPrefix, new java.util.HashSet<>(), false) : null,
                pageKeys(pageInput, letPrefix));
    }

    /** The keys of the sort {@code pageInput} reads; an EMPTY list where it is sorted on keys that cannot be derived
     *  (a computed key, a native sort: the referee refuses that page by name, the audit's N1, 2026-12-06); null where it
     *  is not sorted, or there is no page. */
    private static @com.legend.base.Nullable List<String> pageKeys(@com.legend.base.Nullable TypedSpec pageInput,
            List<TypedSpec> lets) {
        if (pageInput == null
                || com.legend.compiler.spec.OrderView.of(pageInput, lets) != com.legend.compiler.spec.OrderView.SORTED) {
            return null;
        }
        List<String> keys = sortKeys(pageInput, lets, new java.util.HashSet<>(), false);
        return keys == null ? List.of() : keys;
    }

    /** What the chain's tail page reads: the source of the first {@code limit}, {@code take}, {@code drop} or
     *  {@code slice} reached through the order-preserving tails {@code SqlTextReads.unpagedRead} descends (the
     *  referee's page verdict, the user's ruling on L9 of 2026-12-06, "yes should be same rule as sort/order by": a
     *  page of a SORTED input holds rows Pure defines, but for a tie it cuts); null where the chain carries no page at
     *  its tail. Typed-tree navigation, nothing evaluated. */
    private static @com.legend.base.Nullable TypedSpec pageInput(TypedSpec read) {
        if (read instanceof com.legend.compiler.spec.typed.TypedLimit l) {
            return l.source();
        }
        if (read instanceof com.legend.compiler.spec.typed.TypedDrop d) {
            return d.source();
        }
        if (read instanceof com.legend.compiler.spec.typed.TypedSlice sl) {
            return sl.source();
        }
        boolean wrapper = read instanceof com.legend.compiler.spec.typed.TypedFrom
                || read instanceof com.legend.compiler.spec.typed.TypedFilter
                || read instanceof com.legend.compiler.spec.typed.TypedProject
                || read instanceof com.legend.compiler.spec.typed.TypedSelect
                || read instanceof com.legend.compiler.spec.typed.TypedRename
                || read instanceof com.legend.compiler.spec.typed.TypedDistinct
                || read instanceof com.legend.compiler.spec.typed.TypedSort
                || read instanceof com.legend.compiler.spec.typed.TypedSortBy
                || read instanceof com.legend.compiler.spec.typed.TypedMap
                || read instanceof com.legend.compiler.spec.typed.TypedPropertyAccess
                || read instanceof com.legend.compiler.spec.typed.TypedCast
                || read instanceof com.legend.compiler.spec.typed.TypedNavigate;
        if (read instanceof TypedNativeCall c) {
            wrapper = com.legend.compiler.spec.OrderView.ORDER_PRESERVING.contains(c.callee().qualifiedName())
                    && !c.args().isEmpty();
        }
        return wrapper && !read.children().isEmpty() ? pageInput(read.children().get(0)) : null;
    }

    /** Whether a typed chain is a SUB-COLLECTION of a class extent:
     * getAll through filter/sort/limit/slice/drop/from/first/last/toOne
     * (the walk lane's extentSubset, on the typed tree). */
    private static boolean extentSubset(TypedSpec n) {
        return switch (n) {
            case com.legend.compiler.spec.typed.TypedGetAll g -> true;
            case com.legend.compiler.spec.typed.TypedFilter f ->
                    extentSubset(f.source());
            case com.legend.compiler.spec.typed.TypedSort s ->
                    extentSubset(s.source());
            case com.legend.compiler.spec.typed.TypedSortBy s ->
                    extentSubset(s.source());
            case com.legend.compiler.spec.typed.TypedLimit l ->
                    extentSubset(l.source());
            case com.legend.compiler.spec.typed.TypedSlice l ->
                    extentSubset(l.source());
            case com.legend.compiler.spec.typed.TypedDrop d ->
                    extentSubset(d.source());
            case com.legend.compiler.spec.typed.TypedFrom f ->
                    extentSubset(f.source());
            case com.legend.compiler.spec.typed.TypedNativeCall c when !c.args().isEmpty() -> {
                // as written: legend-engine's edition writes a toOne as toOneAsTheDatabase (L4 of the one-edition
                // program; read by its own name until 2026-12-03, the order-free join's defect, plan of record item 30)
                String q = c.writtenName();
                String simple = q.substring(q.lastIndexOf(':') + 1);
                yield switch (simple) {
                    case "first", "last", "toOne", "take", "limit", "drop",
                            "slice" -> extentSubset(c.writtenArgs().get(0));
                    default -> false;
                };
            }
            default -> false;
        };
    }

    /** The key names of the sort nearest the tail of {@code s}, read as {@link #sortKeys(TypedSpec, List, Set,
     *  boolean)} reads them, where no limit, take, drop or slice, and no rename, projection or map, stands after
     *  that sort; null otherwise. A printed
     *  side's tie runs are read by them (the burn-down list of step 8, A12): after a cut, WHICH of a sort's tied rows
     *  are kept is the database's choice too, not only their order. */
    static @com.legend.base.Nullable List<String> sortKeysUncut(TypedSpec s, List<TypedSpec> lets) {
        return sortKeys(s, lets, new java.util.HashSet<>(), true);
    }

    /** The key names of the sort NEAREST THE TAIL (the engine's own
     * last-sort-wins semantics), through the same order-preserving tails
     * OrderView descends; null = underivable (a computed key,
     * a native sort spelling, a value the compared output cannot carry). */
    private static @com.legend.base.Nullable List<String> sortKeys(TypedSpec s,
            List<TypedSpec> lets, java.util.Set<String> seen, boolean uncut) {
        // limit, take, drop and slice are each their own typed node, of a list and of a table alike (the typer's
        // SlicingChecker); and a key read past a rename, a projection or a map may name another column (the audit of
        // 2026-11-30, finding 8)
        if (uncut && (s instanceof com.legend.compiler.spec.typed.TypedLimit
                || s instanceof com.legend.compiler.spec.typed.TypedSlice
                || s instanceof com.legend.compiler.spec.typed.TypedDrop
                || s instanceof com.legend.compiler.spec.typed.TypedRename
                || s instanceof com.legend.compiler.spec.typed.TypedProject
                || s instanceof com.legend.compiler.spec.typed.TypedMap)) {
            return null;
        }
        if (s instanceof com.legend.compiler.spec.typed.TypedSort so) {
            List<String> keys = new java.util.ArrayList<>();
            for (var k : so.keys()) {
                keys.add(k.column());
            }
            return keys.isEmpty() ? null : keys;
        }
        if (s instanceof com.legend.compiler.spec.typed.TypedSortBy sb) {
            if (sb.keyAlias() != null) {
                return List.of(sb.keyAlias());
            }
            List<TypedSpec> body = sb.key().body();
            return body.size() == 1 && body.get(0)
                    instanceof com.legend.compiler.spec.typed.TypedPropertyAccess pa
                    ? List.of(pa.property()) : null;
        }
        if (s instanceof TypedNativeCall c) {
            String fqn = c.callee().qualifiedName();
            if (com.legend.compiler.spec.OrderView.EXECUTE_FRAMES.contains(fqn) && !c.args().isEmpty()
                    && c.args().get(0) instanceof com.legend.compiler.spec.typed.TypedLambda lam
                    && !lam.body().isEmpty()) {
                return sortKeys(lam.body().get(lam.body().size() - 1), lets, seen, uncut);
            }
            return com.legend.compiler.spec.OrderView.ORDER_PRESERVING.contains(fqn)
                    && !c.args().isEmpty() ? sortKeys(c.args().get(0), lets, seen, uncut) : null;
        }
        if (s instanceof com.legend.compiler.spec.typed.TypedVariable v) {
            if (!seen.add(v.name())) {
                return null;
            }
            com.legend.compiler.spec.typed.TypedLet l =
                    com.legend.compiler.spec.typed.Lets.binding(lets, v.name());
            return l == null ? null : sortKeys(l.value(), lets, seen, uncut);
        }
        if (s instanceof com.legend.compiler.spec.typed.TypedFilter
                || s instanceof com.legend.compiler.spec.typed.TypedProject
                || s instanceof com.legend.compiler.spec.typed.TypedSelect
                || s instanceof com.legend.compiler.spec.typed.TypedRename
                || s instanceof com.legend.compiler.spec.typed.TypedDistinct
                || s instanceof com.legend.compiler.spec.typed.TypedLimit
                || s instanceof com.legend.compiler.spec.typed.TypedDrop
                || s instanceof com.legend.compiler.spec.typed.TypedSlice
                || s instanceof com.legend.compiler.spec.typed.TypedMap
                || s instanceof com.legend.compiler.spec.typed.TypedPropertyAccess
                || s instanceof com.legend.compiler.spec.typed.TypedCast
                || s instanceof com.legend.compiler.spec.typed.TypedFrom
                || s instanceof com.legend.compiler.spec.typed.TypedNavigate
                || s instanceof com.legend.compiler.spec.typed.TypedMilestonedAccess) {
            List<TypedSpec> ch = s.children();
            return ch.isEmpty() ? null : sortKeys(ch.get(0), lets, seen, uncut);
        }
        return null;
    }
}
