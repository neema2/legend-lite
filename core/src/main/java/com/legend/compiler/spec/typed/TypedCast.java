package com.legend.compiler.spec.typed;

import com.legend.compiler.element.type.Type;
import com.legend.compiler.element.type.ExprType;

import java.util.List;

/**
 * A type conversion (engine {@code TypedCast}): {@code cast(@T)} ({@code T[m]}),
 * {@code to(@T)} ({@code T[0..1]}), {@code toMany(@T)} ({@code T[*]}). Checked
 * generically (the {@code @Type} argument is a {@link TypedTypeRef} prototype
 * value binding the signature's target variable); this node carries the resolved
 * target for lowering (SQL {@code CAST}).
 *
 * @param source the value being converted
 * @param target the resolved conversion target
 * @param info   the result &mdash; target type at the signature's multiplicity
 * @param function the cast function the node is, as the type-checker chose it: Pure's {@code cast}/{@code to}/
 *                 {@code toMany}, the String target's {@code castAsDeclared(value)}, or the generic
 *                 {@code castAsDeclared}, a mapping's WIRE coercion ({@link #wire}). A function, never who is asking
 *                 (the honest-verdicts build's audit, 2026-12-05: until then a boolean the type-checker worked out
 *                 from the edition's chosen function, which {@code nothingDecidesByWhatAnEditionSwapped} could not
 *                 see; the chosen function is carried as {@code TypedSlice} carries its own)
 */
public record TypedCast(TypedSpec source, Type target, ExprType info,
        com.legend.model.FunctionId function) implements TypedSpec {

    /** Pure's {@code cast}: the function of a cast the compiler makes of its own (a conformance, a coercion of a
     *  frame's value), never a mapping's wire coercion. */
    public static final com.legend.model.FunctionId PURE_CAST = com.legend.builtin.Pure.AT_LANG_CAST.get(0);

    // NO short overload: a defaulted function re-founded the user-cast vs
    // conformance-cast provenance at rebuild sites (remediation T2.2);
    // every construction names every field.

    public TypedCast {
        java.util.Objects.requireNonNull(function, "a cast names the cast function it is");
    }

    /** A mapping's WIRE coercion: the generic {@code castAsDeclared}, whose meaning is the database's own conversion
     *  where the value is consumed and the raw cell at a projection's root ({@code CastPolicy.cellRootUnwrapWire}); the
     *  cross-kind raise never applies to it. Read off the function the node is. */
    public boolean wire() {
        return com.legend.builtin.Pure.CAST_AS_DECLARED_WIRE.equals(function);
    }

    @Override
    public List<TypedSpec> children() {
        return List.of(source);
    }

    @Override
    public TypedSpec withChildren(java.util.List<TypedSpec> kids) {
        TypedSpec.expectChildren(kids, 1, "TypedCast");
        return new TypedCast(kids.get(0), target, info, function);
    }
    @Override
    public TypedSpec withInfo(ExprType info) {
        return new TypedCast(source, target, info, function);
    }
}
