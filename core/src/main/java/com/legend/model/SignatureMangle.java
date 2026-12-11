// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.model;

import com.legend.protocol.Multiplicity;
import com.legend.protocol.TypeExpression;

import java.util.ArrayList;
import java.util.List;

/**
 * THE engine function id, GENERATED from a declaration — never parsed
 * back out of a string. Real pure identifies an overload by the id its
 * {@code FunctionDescriptor} spells (legend-pure m3 navigation/function/
 * FunctionDescriptor.java:196–232): the qualified name, then one
 * {@code _Type_mult_} segment per parameter and one for the return type,
 * where a type is its raw simple name and a multiplicity is {@code 1}
 * (exact), {@code MANY} ({@code *}), {@code $lo_MANY$} ({@code lo..*}),
 * {@code $lo_hi$} (a range) or the multiplicity PARAMETER's own name
 * ({@code sortBy<T,U|m>(col:T[m], …)} is {@code sortBy_T_m__…}). A
 * reference such as {@code sortBy_T_m__Function_$0_1$__T_m_} resolves by
 * spelling each declaration under a prefix of it (the base as the reference
 * spells it, bare or qualified, plus the declaration's tail) and keeping the
 * EXACT match — a spelling this platform cannot reproduce is a miss, loud at
 * the caller, never a redirect (text-surgery audit §1.1 #4; the previous
 * regex decoder guessed the grammar and missed every multiplicity
 * parameter, Phase 5 batch 147).
 */
public final class SignatureMangle {

    private SignatureMangle() {
    }

    /** The signature TAIL of {@code def} — its engine id without the qualified
     * name (a reference spells the base as its author did, bare or
     * qualified; the tail is what the declaration contributes). */
    public static String tail(Function def) {
        return mangle(def).substring(def.qualifiedName().length());
    }

    /** The engine id of {@code def}. */
    public static String mangle(Function def) {
        // a user function's relation parameter spells its columns (register S146, the user's 2a, 2026-11-03), so two
        // overloads that differ only in a column's type are two functions, ranked by m3's RelationTypeMatch. A native
        // keeps upstream's id, which spells a relation's raw type alone, and so does every function of upstream's own
        // namespace, meta::, bodied or native: its id is legend-pure's (the catalog and the census compare it with the
        // pinned sources; the A2 gate found average, zScore and joinStrings spelled with their columns, 2026-11-03)
        return mangle(def, !(def instanceof NativeFunctionDefinition) && !def.qualifiedName().startsWith("meta::"));
    }

    /** {@code def}'s tail as legend-pure spells it ({@code FunctionDescriptor}: a relation its raw type alone) --
     *  the same as {@link #tail} for a function with no relation parameter of named columns (S146). */
    static String upstreamTail(Function def) {
        return mangle(def, false).substring(def.qualifiedName().length());
    }

    private static String mangle(Function def, boolean columns) {
        // sized for a typical id at once: a mangle is a hot path of every compile (the planner's profile, 2026-12-11)
        StringBuilder id = new StringBuilder(def.qualifiedName().length() + 24 * (def.parameters().size() + 1))
                .append(def.qualifiedName());
        if (def.parameters().isEmpty()) {
            id.append('_');
        }
        for (var p : def.parameters()) {
            segment(id, p.type(), p.multiplicity(), columns);
        }
        segment(id, def.returnType(), def.returnMultiplicity(), false);
        return id.toString();
    }

    private static void segment(StringBuilder id, TypeExpression type, Multiplicity mult, boolean columns) {
        appendTypeId(id.append('_'), type);
        if (columns && type instanceof TypeExpression.Generic g) {
            for (TypeExpression a : g.arguments()) {
                // a relation's columns; a column specification's concrete column ({@code ColSpec<(?:All)⊆T>}: the
                // left of its ⊆), so its overload by the column's type is another function too (S146)
                TypeExpression row = "Relation".equals(typeId(g)) ? a
                        : a instanceof TypeExpression.SchemaAlgebra sa && sa.op() == TypeExpression.Op.SUBSET
                                ? sa.left() : null;
                if (row instanceof TypeExpression.RelationType r) {
                    id.append('$');
                    for (TypeExpression.Column c : r.columns()) {
                        appendTypeId(id.append(c.name()).append('~'), c.type()).append('$');
                    }
                }
            }
        }
        appendMultId(id.append('_'), mult).append('_');
    }

    /** {@link #typeId} written into {@code id}, the simple name copied from the full one (no substring). */
    private static StringBuilder appendTypeId(StringBuilder id, TypeExpression t) {
        String q = rawName(t);
        return id.append(q, simpleStart(q), q.length());
    }

    /** A multiplicity's id ({@code 1}, {@code MANY}, {@code $0_1$}, a parameter's name) written into {@code id}. */
    private static StringBuilder appendMultId(StringBuilder id, Multiplicity m) {
        return switch (m) {
            case Multiplicity.Parameter p -> id.append(p.name());
            case Multiplicity.Concrete c -> {
                if (c.upperBound() == null) {
                    yield c.lowerBound() == 0 ? id.append("MANY")
                            : id.append('$').append(c.lowerBound()).append("_MANY$");
                }
                int upper = c.upperBound();
                yield c.lowerBound() == upper ? id.append(upper)
                        : id.append('$').append(c.lowerBound()).append('_').append(upper).append('$');
            }
        };
    }

    /** The raw simple name — a type parameter is its own name; a function
     * or relation type is its m3 metaclass. */
    private static String typeId(TypeExpression t) {
        String q = rawName(t);
        return q.substring(simpleStart(q));
    }

    /** Where {@code q}'s simple name starts: after its last {@code ::}, else at 0 (the one cut both ids make). */
    private static int simpleStart(String q) {
        int cut = q.lastIndexOf("::");
        return cut < 0 ? 0 : cut + 2;
    }

    /** The name {@link #typeId} cuts its simple name from. */
    private static String rawName(TypeExpression t) {
        return switch (t) {
            case TypeExpression.NameRef n -> n.name();
            case TypeExpression.Generic g -> g.name();
            case TypeExpression.FunctionType f -> "Function";
            case TypeExpression.RelationType r -> "Relation";
            case TypeExpression.SchemaAlgebra s -> "Relation";
        };
    }

    /** The outcome of resolving a reference: the declarations whose engine
     * id is exactly {@code ref}, and whether SOME declaration exists under a
     * prefix of it (a base this platform spells differently — the caller
     * decides what an opaque reference to it means). */
    public record Resolution<F>(List<F> exact, boolean baseExists, List<F> base) {
    }

    /**
     * Resolve a possibly-mangled reference against declarations looked up
     * by base name: every {@code _} in the reference's last segment is a
     * candidate cut, {@code lookup} returns the declarations under that
     * base, {@code def} their parser definition. A plain (unmangled) name
     * resolves through the same loop at its full length.
     */
    public static <F> Resolution<F> resolve(String ref,
            java.util.function.Function<String, List<F>> lookup,
            java.util.function.Function<F, com.legend.model.@com.legend.base.Nullable Function> def) {
        int from = Math.max(ref.lastIndexOf("::") + 2, 0);
        boolean baseExists = false;
        List<F> base = List.of();
        for (int i = ref.length() - 1; i > from; i--) {
            if (ref.charAt(i) != '_') {
                continue;
            }
            List<F> cands = lookup.apply(ref.substring(0, i));
            if (cands.isEmpty()) {
                continue;
            }
            baseExists = true;
            if (base.isEmpty()) {
                base = cands;   // the declarations under the longest base that exists
            }
            List<F> exact = new ArrayList<>();
            for (F c : cands) {
                Function d = def.apply(c);
                if (d != null && ref.equals(ref.substring(0, i) + tail(d))) {
                    exact.add(c);
                }
            }
            // a reference in legend-pure's own spelling (a relation parameter its raw type alone, S146): the
            // declarations it spells, exactly -- two overloads that differ only in a column's type are both, for the
            // caller to refuse as ambiguous
            if (exact.isEmpty()) {
                for (F c : cands) {
                    Function d = def.apply(c);
                    if (d != null && ref.equals(ref.substring(0, i) + upstreamTail(d))) {
                        exact.add(c);
                    }
                }
            }
            if (!exact.isEmpty()) {
                return new Resolution<>(exact, true, base);
            }
        }
        return new Resolution<>(List.of(), baseExists, base);
    }
}
