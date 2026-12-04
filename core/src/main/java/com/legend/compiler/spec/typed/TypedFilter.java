package com.legend.compiler.spec.typed;

import com.legend.compiler.element.type.ExprType;

import java.util.List;

/**
 * A type-checked {@code filter} (engine {@code TypedFilter}) &mdash; one node for
 * both overloads, {@code filter<T>(Relation<T>[1], {T[1]->Boolean[1]}):Relation<T>[1]}
 * and the collection {@code filter<T>(T[*], {T[1]->Boolean[1]}):T[*]}; lowering
 * disambiguates by the source's type. Filter only removes rows/elements, so
 * {@link #info()} is the source type unchanged (checked generically against the
 * registered signature; this node is <em>emission</em>, not a bespoke rule).
 *
 * @param source    the relation or collection being filtered
 * @param predicate the boolean row/element predicate
 * @param info      the result type &mdash; the source's, from the signature's {@code Relation<T>}/{@code T[*]} return
 * @param stamp     the RESOLVER-GENERATED provenance of this filter &mdash;
 *                  {@link Stamp#CORRELATION} for an EXISTS's correlating
 *                  equality, which the lowering writes verbatim (never
 *                  null-safe); {@link Stamp#NONE} for every other filter, every
 *                  user-written one included. (A third stamp, TEMPORAL, put a
 *                  milestoning filter last in legend-engine's WHERE order for
 *                  the edge's zone merge: deleted 2026-12-02 with that merge, the
 *                  one-edition program's L2, census C12f -- every door appends
 *                  conjuncts as written, so the stamp was read by nothing.)
 */
public record TypedFilter(TypedSpec source, TypedLambda predicate, ExprType info,
        Stamp stamp) implements TypedRelationOp {

    /** Resolver provenance classes: a correlating equality, or none. */
    public enum Stamp { NONE, CORRELATION }

    /** This filter over other children or another type, its stamp KEPT: a
     * rebuild never chooses provenance (rebuild W0.6 push 3: a rebuilt
     * EXISTS filter lost CORRELATION and lowered null-safe). A NEW filter
     * writes its stamp explicitly, with the reason beside it. */
    public TypedFilter rebuilt(TypedSpec source, TypedLambda predicate, ExprType info) {
        return new TypedFilter(source, predicate, info, stamp);
    }

    @Override
    public List<TypedSpec> children() {
        return List.of(source, predicate);
    }

    @Override
    public TypedSpec withChildren(java.util.List<TypedSpec> kids) {
        TypedSpec.expectChildren(kids, 2, "TypedFilter");
        // the stamp is NODE metadata, not a child — it must survive every
        // walker rebuild or the correlation provenance silently erases
        return new TypedFilter(kids.get(0), (TypedLambda) kids.get(1), info,
                stamp);
    }
    @Override
    public TypedSpec withInfo(ExprType info) {
        return new TypedFilter(source, predicate, info, stamp);
    }
}
