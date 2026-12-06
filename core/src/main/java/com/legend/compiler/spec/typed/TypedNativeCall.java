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
 *               ({@code Typer.doorsOwn}; null where it did not): the one record of it (the user, 2026-12-03, "ideally
 *               merges into one way of writing", then "Okay agree with all": the catalogue's table that read an
 *               edition's function back as a platform function, {@code builtin.WrittenAs}, is deleted, since it could
 *               not tell which of two overloads the code wrote). A reader that recognises a call by what its code
 *               wrote reads it through {@link #writtenId}, {@link #writtenName} and {@link #writtenArgs}, which say
 *               the same in every edition: what the code wrote does not depend on who is asking. The record itself
 *               is read by no class of any module's main code but this one
 *               ({@code ArchitectureTest.nothingDecidesByWhatAnEditionSwapped}), so no planner, lowering, door or
 *               presenter can ask WHETHER an edition swapped a call (a mode after the type-checker, tenet 6 of the
 *               six); the reference lane reads it, to compare the overload the code chose with legend-pure's. Kept
 *               by every rewrite of the call ({@link #withChildren}, {@link #withInfo}, {@link #with}). Excluded
 *               from equality, as {@code pos} is.
 */
public record TypedNativeCall(TypedFunction callee, List<TypedSpec> args, ExprType info,
        @com.legend.base.Nullable com.legend.protocol.SourceInfo pos, @com.legend.base.Nullable Written written,
        boolean asserted)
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
            if (args < 0) {
                throw new IllegalArgumentException("a call's written arguments: " + args);
            }
        }
    }

    // the stamp (outsideStore, the edition program's step 2, 2026-11-25) went with L4 of the one-edition program,
    // 2026-12-02: the door's table that read it is deleted, each of its rows a function the type-checker chooses and
    // the planner makes Pure's own outside a store query (compiler.spec.edition.OutsideAStoreQuery)
    public TypedNativeCall {
        args = List.copyOf(args);
        if (written == null && com.legend.builtin.Pure.WRITTEN_IN_PLACE_OF_A_CALL.contains(callee.qualifiedName())) {
            throw new IllegalStateException("a call of " + callee.qualifiedName() + ", which the type-checker writes only"
                    + " in place of a call the code wrote, holds no record of what the code wrote: a rewrite lost it"
                    + " (rebuild the call with TypedNativeCall.with)");
        }
        if (written != null && written.args() > args.size()) {
            throw new IllegalStateException("a call of " + callee.qualifiedName() + " written with " + written.args()
                    + " arguments holds " + args.size());
        }
    }

    /** SPIKE 7 (2026-12-06, scratch): a call that is no assert's own condition. */
    public TypedNativeCall(TypedFunction callee, List<TypedSpec> args, ExprType info,
            @com.legend.base.Nullable com.legend.protocol.SourceInfo pos, @com.legend.base.Nullable Written written) {
        this(callee, args, info, pos, written, false);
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

    /** SPIKE 7 (2026-12-06, scratch): THE COMPARISON AN ASSERT MEANS, as a typed fact of the call ({@code asserted}):
     *  the condition a test's assert is judged by ({@code AssertConditions}), its author's as much as a comparison
     *  written in the query is -- never read off a source position. */
    public TypedNativeCall asAssertCondition() {
        return new TypedNativeCall(callee, args, info, pos, written, true);
    }

    /** Whether the query's or the test's author wrote this comparison: it stands at a place in the code, or it is the
     *  comparison an assert means ({@link #asAssertCondition}). */
    public boolean authored() {
        return pos != null || asserted;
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
        return new TypedNativeCall(callee, kids, info, pos, written, asserted);
    }
    /** This call rebuilt over {@code args}, typed {@code info}, at {@code pos}: the same function, and what its code
     *  wrote kept (a rewrite that keeps the call keeps it; one that changes how many arguments a call an edition swapped
     *  holds is refused, above). */
    public TypedNativeCall with(List<TypedSpec> args, ExprType info,
            @com.legend.base.Nullable com.legend.protocol.SourceInfo pos) {
        return new TypedNativeCall(callee, args, info, pos, written, asserted);
    }

    /** This call with {@code other} in its callee's place: its arguments, type and position, and what its code wrote,
     *  kept (an edition's function that answers by another, a database's or Pure's own: census C11, 2026-12-03). What
     *  the code wrote is carried here, never read out of the call (ArchitectureTest.nothingDecidesByWhatAnEditionSwapped). */
    public TypedNativeCall calling(TypedFunction other) {
        return new TypedNativeCall(other, args, info, pos, written, asserted);
    }

    /** The id of the function this call's code wrote: the overload the written call resolved to, where its edition
     *  chose another function for it; the callee's own for any other call. */
    public com.legend.model.FunctionId writtenId() {
        return written == null ? callee.id() : written.callee().id();
    }

    /** The qualified name of the function this call's code wrote ({@link #writtenId}'s). */
    public String writtenName() {
        return written == null ? callee.qualifiedName() : written.callee().qualifiedName();
    }

    /** The arguments as this call's code wrote them: an edition's word arguments, which follow them, dropped. */
    public List<TypedSpec> writtenArgs() {
        return written == null ? args : args.subList(0, written.args());
    }

    @Override
    public TypedSpec withInfo(ExprType info) {
        return new TypedNativeCall(callee, args, info, pos, written, asserted);
    }
}
