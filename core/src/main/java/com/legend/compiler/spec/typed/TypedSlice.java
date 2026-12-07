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
        boolean outside)
        implements TypedRelationOp {

    /** A slice placed where the planner places it. {@code outside}: placed outside any store query, a fact of the
     *  program's shape read by the pass after store resolution alone (the venue spike, 2026-12-07; as
     *  {@code TypedNativeCall.outside}). */
    public TypedSlice(TypedSpec source, TypedSpec start, TypedSpec stop, ExprType info, FunctionId function) {
        this(source, start, stop, info, function, false);
    }

    /** Its placement excluded from equality, as a call's is: where code runs is not what it is. */
    @Override
    public boolean equals(Object o) {
        return o instanceof TypedSlice other && source.equals(other.source) && start.equals(other.start)
                && stop.equals(other.stop) && info.equals(other.info) && function.equals(other.function);
    }

    @Override
    public int hashCode() {
        return java.util.Objects.hash(source, start, stop, info, function);
    }

    /** The record's text without its placement, as a call's is ({@code TypedNativeCall#toString}): a function body's
     *  scope id is its printed tree ({@code resolver.FunctionBodyRows.scopeId}), which where it runs must not move (the
     *  placement-pass build, 2026-12-07). */
    @Override
    public String toString() {
        return "TypedSlice[source=" + source + ", start=" + start + ", stop=" + stop + ", info=" + info + ", function="
                + function + "]";
    }

    /** A slice the planner makes after the type-checker, placed inside a store query (the placement-pass build,
     *  2026-12-07; as {@code TypedNativeCall#mintedInside}). */
    public static TypedSlice mintedInside(TypedSpec source, TypedSpec start, TypedSpec stop, ExprType info,
            FunctionId function) {
        return new TypedSlice(source, start, stop, info, function, false);
    }

    /** This slice placed outside any store query. */
    public TypedSlice placedOutside() {
        return outside ? this : new TypedSlice(source, start, stop, info, function, true);
    }

    /** Pure's slice of a list. */
    public static final FunctionId OF_A_LIST = FunctionId.of(com.legend.builtin.Pure.SLICE__T_MANY__INTEGER_1__INTEGER_1);

    /** Pure's slice of a relation. */
    public static final FunctionId OF_A_RELATION =
            FunctionId.of(com.legend.builtin.Pure.SLICE__RELATION_1__INTEGER_1__INTEGER_1);

    public TypedSlice {
        java.util.Objects.requireNonNull(function, "a slice names the slice function it means");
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

    /** This slice meaning {@code function}. */
    public TypedSlice meaning(FunctionId function) {
        return new TypedSlice(source, start, stop, info, function, false);
    }
}
