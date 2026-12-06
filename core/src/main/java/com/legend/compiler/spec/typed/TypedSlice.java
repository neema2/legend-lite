package com.legend.compiler.spec.typed;

import com.legend.compiler.element.type.ExprType;
import com.legend.model.FunctionId;

import java.util.List;

/**
 * A type-checked {@code slice} (SQL {@code LIMIT}+{@code OFFSET}) &mdash;
 * {@code <T>(Relation<T>[1], start:Integer[1], stop:Integer[1]):Relation<T>[1]}
 * or the collection form; the range is {@code [start, stop)}.
 *
 * @param source   the relation or collection
 * @param start    inclusive start index
 * @param stop     exclusive stop index
 * @param info     the source type unchanged
 * @param function the slice function it means: Pure's, of a relation or of a list, or the edition's own the type-checker
 *                 chose for a list's (legend-engine's {@code sliceAsTheDatabase}, which writes no check of inverted
 *                 bounds inside a store query; L4 of the one-edition program, 2026-12-02). A function, never who is
 *                 asking: a reader of the node's shape reads none of it
 */
public record TypedSlice(TypedSpec source, TypedSpec start, TypedSpec stop, ExprType info, FunctionId function,
        @com.legend.base.Nullable FunctionId outside) implements TypedRelationOp {

    /** Pure's slice of a list. */
    public static final FunctionId OF_A_LIST = FunctionId.of(com.legend.builtin.Pure.SLICE__T_MANY__INTEGER_1__INTEGER_1);

    /** Pure's slice of a relation. */
    public static final FunctionId OF_A_RELATION =
            FunctionId.of(com.legend.builtin.Pure.SLICE__RELATION_1__INTEGER_1__INTEGER_1);

    public TypedSlice {
        java.util.Objects.requireNonNull(function, "a slice names the slice function it means");
    }

    /** A slice whose function means the same outside a store query (Pure's own). */
    public TypedSlice(TypedSpec source, TypedSpec start, TypedSpec stop, ExprType info, FunctionId function) {
        this(source, start, stop, info, function, null);
    }

    /** This slice as it is outside any store query: Pure's own slice, where the type-checker chose an edition's
     *  function for it and wrote Pure's in {@code outside} (B1b of the one-edition program, 2026-12-06: until then the
     *  planner asked the edition's rows, {@code EditionRules.puresOwn}); itself otherwise. */
    public TypedSlice outsideAStoreQuery() {
        return outside == null ? this : new TypedSlice(source, start, stop, info, outside, null);
    }

    @Override
    public List<TypedSpec> children() {
        return List.of(source, start, stop);
    }

    @Override
    public TypedSpec withChildren(java.util.List<TypedSpec> kids) {
        TypedSpec.expectChildren(kids, 3, "TypedSlice");
        return new TypedSlice(kids.get(0), kids.get(1), kids.get(2), info, function, outside);
    }
    @Override
    public TypedSpec withInfo(ExprType info) {
        return new TypedSlice(source, start, stop, info, function, outside);
    }

    /** This slice meaning {@code function}, its answer outside a store query kept. */
    public TypedSlice meaning(FunctionId function) {
        return new TypedSlice(source, start, stop, info, function, outside);
    }
}
