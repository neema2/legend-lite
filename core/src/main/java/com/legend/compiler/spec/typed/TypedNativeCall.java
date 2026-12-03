package com.legend.compiler.spec.typed;

import com.legend.compiler.element.TypedFunction;
import com.legend.compiler.element.type.ExprType;

import java.util.List;

/**
 * A type-checked call to a native (built-in) function &mdash; the generic node
 * for library natives on the signature-driven path (G-&eta;: core structural
 * constructs get their own distinct nodes instead). The resolved {@code callee}
 * (the chosen overload) rides <strong>on the node</strong>, never a name string
 * (§5/§6) &mdash; lowering dispatches on the callee's identity, symmetric with
 * {@link TypedUserCall}.
 *
 * @param callee the resolved native overload this call dispatches to
 * @param args   the type-checked argument expressions, in source order
 * @param info   the resolved result type
 * @param pos    the call-name token's source span, when this node came from a
 *               parsed {@code AppliedFunction} (null on synthesized calls) —
 *               the raise-emission provenance channel (leg 2: interpreted
 *               {@code AssertError} hands the matcher the RAISING expression's
 *               source info, and our raising expressions are native calls).
 *               Excluded from equality, exactly the {@code AppliedFunction}
 *               idiom — a position is provenance, never call identity.
 * @param written what the code wrote, where its edition chose another function for the call
 *               ({@code Typer.doorsOwn}; null where it did not): PROVENANCE for a measurement, never an input to a
 *               decision (the user, 2026-12-03: "Yes add the original when we swap function but make sure nothing
 *               uses it for any real decision"). No class of any module's main code reads it
 *               ({@code ArchitectureTest.nothingDecidesByWhatAnEditionSwapped}); the reference lane reads it, to
 *               compare the overload the code chose with legend-pure's. Excluded from equality, as {@code pos} is.
 */
public record TypedNativeCall(TypedFunction callee, List<TypedSpec> args, ExprType info,
        @com.legend.base.Nullable com.legend.protocol.SourceInfo pos, @com.legend.base.Nullable Written written)
        implements TypedSpec {

    /**
     * The call as its code wrote it, where an edition chose another function for it (2026-12-03): the overload the
     * written call resolved to, and how many of the call's arguments are the code's own (an edition's word argument
     * follows them). Kept because the choice cannot be read back from the edition's function: two overloads can become
     * one (legend-pure's {@code max(Number[*])} and {@code max(X[*])} both become the tie-keeping maximum).
     *
     * @param callee the overload the written call resolved to
     * @param args   how many of the call's arguments the code wrote
     */
    public record Written(TypedFunction callee, int args) {
        public Written {
            java.util.Objects.requireNonNull(callee, "callee");
        }
    }

    // the stamp (outsideStore, the edition program's step 2, 2026-11-25) went with L4 of the one-edition program,
    // 2026-12-02: the door's table that read it is deleted, each of its rows a function the type-checker chooses and
    // the planner makes Pure's own outside a store query (compiler.spec.edition.OutsideAStoreQuery)
    public TypedNativeCall {
        args = List.copyOf(args);
    }

    /** A call no edition swapped. */
    public TypedNativeCall(TypedFunction callee, List<TypedSpec> args, ExprType info,
            @com.legend.base.Nullable com.legend.protocol.SourceInfo pos) {
        this(callee, args, info, pos, null);
    }

    /** Position-free form — synthesis, rewrites, tests. */
    public TypedNativeCall(TypedFunction callee, List<TypedSpec> args, ExprType info) {
        this(callee, args, info, null, null);
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof TypedNativeCall other
                && callee.equals(other.callee())
                && args.equals(other.args())
                && info.equals(other.info());
    }

    @Override
    public int hashCode() {
        return java.util.Objects.hash(callee, args, info);
    }

    /** The record's text without {@code written}, as it was before it (2026-12-03): what an edition swapped is read by
     *  the measurement alone, never from a call's text. */
    @Override
    public String toString() {
        return "TypedNativeCall[callee=" + callee + ", args=" + args + ", info=" + info + ", pos=" + pos + "]";
    }

    /** The native's simple name (e.g. {@code length}) &mdash; display convenience, not a dispatch key. */
    public String function() {
        return callee.qualifiedName();
    }

    @Override
    public List<TypedSpec> children() {
        return args;
    }

    @Override
    public TypedSpec withChildren(java.util.List<TypedSpec> kids) {
        return new TypedNativeCall(callee, kids, info, pos, written);
    }
    /** The qualified name of the platform function this call's code wrote ({@link com.legend.builtin.WrittenAs}: an
     *  edition's function read as the one it stands for); the callee's own for any other call. */
    public String writtenName() {
        return com.legend.builtin.WrittenAs.qualifiedName(callee.id(), callee.qualifiedName());
    }

    /** The arguments as this call's code wrote them ({@link com.legend.builtin.WrittenAs}: an edition's word arguments
     *  dropped). */
    public List<TypedSpec> writtenArgs() {
        return com.legend.builtin.WrittenAs.args(callee.id(), args);
    }

    @Override
    public TypedSpec withInfo(ExprType info) {
        return new TypedNativeCall(callee, args, info, pos, written);
    }
}
