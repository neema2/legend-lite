package com.legend.compiler.spec;

import com.legend.error.TypeInferenceException;

import com.legend.compiler.spec.typed.TypedCast;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedTypeRef;
import com.legend.protocol.spec.AppliedFunction;

/**
 * Type conversions (engine {@code CastChecker} + {@code TypeConversionChecker}):
 * {@code cast<T|m>(Any[m], type:T[1]):T[m]}, {@code to<T,V>(T[0..1], type:V[0..1]):V[0..1]},
 * {@code toMany<T,V>(T[0..1], type:V[0..1]):V[*]}. All fully generic &mdash; the
 * {@code @Type} argument synthesizes as a prototype value of the target
 * ({@link TypedTypeRef}), the signature's target variable binds from it, and the
 * output type/multiplicity come from {@code resolveOutput}. This class only emits
 * the {@link TypedCast} node lowering dispatches on. ({@code toOne}/{@code toVariant}
 * have no {@code @Type} argument and ride the generic path as plain natives.)
 */
final class CastChecker {

    private CastChecker() {
    }

    static TypedSpec check(Typer t, AppliedFunction af, Env env) {
        Application a = t.checkGeneric(af, env);
        if (a.args().size() != 2 || !(a.args().get(1) instanceof TypedTypeRef ref)) {
            throw new TypeInferenceException(af.function() + " expects (source, @Type)");
        }
        // cast(@TabularDataSet) over a relation value: the engine's TDS IS
        // the relation carrier — a type ASSERTION, identity by emission;
        // the SOURCE (with its row schema) is the result, so downstream
        // rows.getString('col') keeps the columns. A non-relation source
        // falls through to the plain TypedCast and stays loud downstream.
        if (ref.target() instanceof com.legend.compiler.element.type.Type.GenericType g
                && com.legend.compiler.element.type.PlatformTypes.TABULAR_DATA_SET
                        .equals(g.rawFqn())
                && com.legend.compiler.element.type.Type
                        .isRelation(a.args().get(0).info().type())) {
            return a.args().get(0);
        }
        // cast(@T) over a value whose STATIC class already conforms to T is
        // the identity (real pure: a cast never narrows a value that is
        // already of the type) — the source stands, so a navigation read
        // through it ($c.owner->cast(@Table).name) keeps its property-path
        // shape for the resolver's slot demand. Only cast itself: to/toMany
        // over a Variant DECODE (an array explodes), never the identity.
        // (never the []-born Nil: the bottom conforms to every class, and the cast is what TYPES the empty --
        // []->cast(@Variant) is Variant[0..0], as []->cast(@String) is String[0..0]; 2026-10-17, the Cypher
        // island's typed null Variant column under a concatenate)
        if (a.chosen().qualifiedName().equals("meta::pure::functions::lang::cast")
                && ref.target() instanceof com.legend.compiler.element.type.Type.ClassType tc
                && a.args().get(0).info().type()
                        instanceof com.legend.compiler.element.type.Type.ClassType sc
                && !com.legend.compiler.element.type.PlatformTypes.isVariant(sc)
                && !com.legend.compiler.element.type.PlatformTypes.isNil(sc)
                && (sc.fqn().equals(tc.fqn()) || t.model().isSubtype(sc.fqn(), tc.fqn()))) {
            return a.args().get(0);
        }
        TypedSpec lam = deactivatedLambda(a.args().get(0), ref.target());
        if (lam != null) {
            return lam;
        }
        // a lambda LITERAL cast to a function carrier
        // (cast(lambda, @FunctionDefinition<Any>)) is the lambda: identity
        if (a.args().get(0) instanceof com.legend.compiler.spec.typed.TypedLambda lit
                && ref.target() instanceof com.legend.compiler.element.type.Type.GenericType g2
                && InferenceKernel.FUNCTION_CARRIER_FQNS.contains(g2.rawFqn())) {
            return lit;
        }
        // P1 (2026-12-01): a cast that can never succeed, in an edition where it is a function of its own
        if (a.chosen().qualifiedName().equals("meta::pure::functions::lang::cast")
                && editionsOwnCast(t, a.args().get(0), ref.target(), a.out(), af) instanceof TypedSpec own) {
            return own;
        }
        return new TypedCast(a.args().get(0), ref.target(), a.out(), a.chosen().id());
    }

    /**
     * A String property read from a column of another kind, {@code castAsDeclared(value)}, as the function the code's
     * edition chose for it ({@code own}, {@code Typer.doorsOwn}; the honest-verdicts build's part 2 and its audit,
     * 2026-12-05). The user's ruling 1: "declared String, so it holds the text, by a cast in the SQL".
     * <ul>
     *   <li>The generic castAsDeclared (legend-engine's row) is the WIRE cast: the database's own conversion where the
     *       value is consumed, the raw cell at a projection's root, exempt from the cross-kind rule.</li>
     *   <li>The String target's own function (lite's and legend-pure's) is a cast to the text: where the column's kind
     *       converts to text by a cast (a number, a date, a text), that cast; where a cast of it to a String can never
     *       succeed ({@code Type.castNeverSucceeds}), the edition's rule for such a cast first (as {@link #check}
     *       reads it: a function of its own, the database's, where the edition's rows say so), else a Boolean's text by
     *       the product's own spelling of it ({@code toString}), and any other kind (a binary column) refused by name.
     *   </li>
     * </ul>
     */
    static TypedSpec declaredText(Typer t, TypedSpec value, TypedSpec own, AppliedFunction af) {
        if (!(own instanceof com.legend.compiler.spec.typed.TypedNativeCall call)) {
            throw new IllegalStateException("type-checker bug: castAsDeclared's own function is no call: " + own);
        }
        com.legend.compiler.element.type.Type text = com.legend.compiler.element.type.Type.Primitive.STRING;
        TypedCast cast = new TypedCast(value, text, call.info(), call.callee().id());
        com.legend.compiler.element.type.Type source = value.info().type();
        if (cast.wire() || !com.legend.compiler.element.type.Type.castNeverSucceeds(source, text)) {
            return cast;
        }
        if (editionsOwnCast(t, value, text, call.info(), af) instanceof TypedSpec theDatabases) {
            return theDatabases;
        }
        if (source == com.legend.compiler.element.type.Type.Primitive.BOOLEAN) {
            var toString = t.model().findFunctionById(com.legend.model.FunctionId.of(
                    com.legend.builtin.Pure.TO_STRING__ANY_1).qualified());
            return new com.legend.compiler.spec.typed.TypedNativeCall(toString.get(0), java.util.List.of(value),
                    call.info(), af.pos());
        }
        throw new TypeInferenceException("a String property mapped to a column of type "
                + source.typeName() + " has no text by a cast: map it to a column that holds text, or declare the"
                + " property as the column's type");
    }

    /** A cast of {@code value} to {@code target} that can never succeed, as the code's edition means it where that is a
     *  function of its own (castAsTheDatabase; P1 of the one-edition program, 2026-12-01), or none: the one place a
     *  cast reads the edition's rule ({@code EditionRules.castIsItsOwnFunction}). */
    private static @com.legend.base.Nullable TypedSpec editionsOwnCast(Typer t, TypedSpec value,
            com.legend.compiler.element.type.Type target, com.legend.compiler.element.type.ExprType out,
            AppliedFunction af) {
        if (!com.legend.compiler.spec.edition.EditionRules.castIsItsOwnFunction(t.edition(), value.info().type(),
                target)) {
            return null;
        }
        var own = t.model().findFunctionById(com.legend.model.FunctionId.of(
                com.legend.builtin.Pure.CAST_AS_THE_DATABASE__ANY_MANY).qualified());
        return new com.legend.compiler.spec.typed.TypedNativeCall(own.get(0), java.util.List.of(value), out, af.pos());
    }

    /** {@code {..}->deactivate()->cast(@InstanceValue).values->at(0)
     * ->cast(@LambdaFunction<..>)} — the reflection round trip real pure
     * makes of a lambda literal (deactivate wraps it in an InstanceValue
     * whose single value is the lambda): the lambda itself. */
    private static @com.legend.base.Nullable TypedSpec deactivatedLambda(
            TypedSpec src, com.legend.compiler.element.type.Type target) {
        if (!(target instanceof com.legend.compiler.element.type.Type.GenericType g
                && InferenceKernel.FUNCTION_CARRIER_FQNS.contains(g.rawFqn()))) {
            return null;
        }
        if (src instanceof com.legend.compiler.spec.typed.TypedNativeCall at
                && at.args().size() == 2
                && "meta::pure::functions::collection::at".equals(at.callee().qualifiedName())
                && at.args().get(1) instanceof com.legend.compiler.spec.typed.TypedCInteger k
                && k.value().longValue() == 0
                && at.args().get(0) instanceof com.legend.compiler.spec.typed.TypedPropertyAccess pa
                && pa.property().equals("values")
                && pa.source() instanceof TypedCast iv
                && iv.target() instanceof com.legend.compiler.element.type.Type.ClassType ic
                && ic.fqn().equals("meta::pure::metamodel::valuespecification::InstanceValue")
                && iv.source() instanceof com.legend.compiler.spec.typed.TypedDeactivate d
                && d.inner() instanceof com.legend.compiler.spec.typed.TypedLambda lam) {
            return lam.asQuoted();
        }
        return null;
    }
}
