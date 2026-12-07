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
 * @param outside WHERE THE CALL RUNS, a fact of the program's shape (the venue spike, 2026-12-07): true where the
 *               planner placed it outside any store query (the inliner for a query's own code, the resolver for model
 *               and mapping code: {@code compiler.spec.typed.Venue}). Never who is asking, and never an
 *               answer: the one pass after store resolution reads it ({@code compiler.spec.edition.EditionPass}) and
 *               writes the call each placement-dependent function is there, and no call leaves that pass marked. Kept by
 *               every rewrite of the call; excluded from equality, as {@code pos} is.
 */
public record TypedNativeCall(TypedFunction callee, List<TypedSpec> args, ExprType info,
        @com.legend.base.Nullable com.legend.protocol.SourceInfo pos, @com.legend.base.Nullable Notes notes)
        implements TypedSpec {

    /** What a call carries beside its function, arguments and type, where it carries anything: what its code wrote
     *  ({@link Written}), and, on a call placed outside any store query, that placement ({@link Placed}). One nullable
     *  component, so a call that carries neither -- nearly every call -- is as small as before the placement mark (the
     *  placement-pass build, 2026-12-07: two components of their own made every call larger, and typing allocated about
     *  2% more). */
    public sealed interface Notes permits Written, Placed {
    }

    /** A call placed outside any store query, with what its code wrote ({@code written}, or null) and its comparison's
     *  two types where they differ ({@code across}, or null); {@code decided} once the one pass after store resolution
     *  has written it as it is there, the mark kept so no later pass decides it again (the audit of the placement-pass
     *  build, 2026-12-07: a decided call that lost its mark read as one placed inside a store query). */
    public record Placed(@com.legend.base.Nullable Written written, @com.legend.base.Nullable Across across,
            boolean decided) implements Notes {
    }

    /** What the code wrote, where an edition chose another function for the call; null for any other call. */
    public @com.legend.base.Nullable Written written() {
        return notes instanceof Written w ? w : notes instanceof Placed p ? p.written() : null;
    }

    /** Whether the planner placed this call outside any store query, decided or not (see the class's
     *  {@code outside}). */
    public boolean outside() {
        return notes instanceof Placed;
    }

    /** Whether this call is placed outside any store query and the pass has not decided it yet. */
    public boolean undecided() {
        return notes instanceof Placed p && !p.decided();
    }

    /** A placed comparison's two types where they differ, recorded where it was placed; null otherwise. */
    public @com.legend.base.Nullable Across across() {
        return notes instanceof Placed p ? p.across() : null;
    }

    /** The notes of a call with {@code written}, placed as {@code placed} says (null: not placed outside), with
     *  {@code across}. */
    private static @com.legend.base.Nullable Notes notes(@com.legend.base.Nullable Written written,
            @com.legend.base.Nullable Placed placed, @com.legend.base.Nullable Across across) {
        return placed == null ? written : new Placed(written, across, placed.decided());
    }

    /** This call's placement, or null where it is not placed outside a store query. */
    private @com.legend.base.Nullable Placed placement() {
        return notes instanceof Placed p ? p : null;
    }

    /** A comparison's two sides' types where they differ, read where the planner placed the call outside any store
     *  query, while its operands still have the types the code gives them (the venue spike, 2026-12-07: store
     *  resolution rewrites an operand read off a frame into a relation, after which the two types cannot be read): a
     *  fact of the program's types, never an answer. */
    public record Across(TypedCrossTypeComparison.Kind kind, String operator,
            com.legend.compiler.element.type.Type left, com.legend.compiler.element.type.Type right) {
    }

    /**
     * The call as its code wrote it, where an edition chose another function for it (2026-12-03): the overload the
     * written call resolved to, and how many of the call's arguments are the code's own (an edition's word argument
     * follows them). Kept because the choice cannot be read back from the edition's function: two overloads can become
     * one (legend-pure's {@code max(Number[*])} and {@code max(X[*])} both become the tie-keeping maximum).
     *
     * @param callee the overload the written call resolved to
     * @param args   how many of the call's arguments the code wrote
     */
    public record Written(TypedFunction callee, int args) implements Notes {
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
        Written written = notes instanceof Written w ? w : notes instanceof Placed p ? p.written() : null;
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

    /** This call placed outside any store query (the venue spike, 2026-12-07): read by the pass after store
     *  resolution alone. */
    public TypedNativeCall placedOutside(@com.legend.base.Nullable Across across) {
        return outside() ? this : new TypedNativeCall(callee, args, info, pos, new Placed(written(), across, false));
    }

    /** A call the planner makes after the type-checker, placed inside a store query (the placement-pass build,
     *  2026-12-07: after the type-checker a call is made only through the canonical constructor or a method that names
     *  its placement, {@code NoDefaultPlacementTest}; a rebuild of an existing call is {@link #placedAs}). */
    public static TypedNativeCall mintedInside(TypedFunction callee, List<TypedSpec> args, ExprType info) {
        return new TypedNativeCall(callee, args, info, null, null);
    }

    /** {@link #mintedInside}, at {@code pos}. */
    public static TypedNativeCall mintedInside(TypedFunction callee, List<TypedSpec> args, ExprType info,
            com.legend.protocol.@com.legend.base.Nullable SourceInfo pos) {
        return new TypedNativeCall(callee, args, info, pos, null);
    }

    /** {@link #mintedInside}, at {@code pos}, with what its code wrote. */
    public static TypedNativeCall mintedInside(TypedFunction callee, List<TypedSpec> args, ExprType info,
            com.legend.protocol.@com.legend.base.Nullable SourceInfo pos, @com.legend.base.Nullable Written written) {
        return new TypedNativeCall(callee, args, info, pos, written);
    }

    /** This call, rebuilt from {@code from}, placed where {@code from} was (the placement-pass build, 2026-12-07): the
     *  mark alone is carried, never what the code wrote, so a rebuild moves no scope id. The comparison's recorded
     *  types are carried only where the rebuild is the same function over as many operands; otherwise the pass reads
     *  them off the operands. Every call made from another after the planner's placing places goes through here, so
     *  no placement is dropped and none is a default. */
    public TypedNativeCall placedAs(TypedNativeCall from) {
        Placed placed = from.placement();
        Across kept = placed != null && from.callee.equals(callee) && from.args.size() == args.size()
                ? placed.across() : null;
        return java.util.Objects.equals(placed, placement()) && kept == across() ? this
                : new TypedNativeCall(callee, args, info, pos, notes(written(), placed, kept));
    }

    /** This call decided by the pass after store resolution: still placed outside, its recorded types consumed, never
     *  decided again. */
    public TypedNativeCall decided() {
        return undecided() ? new TypedNativeCall(callee, args, info, pos, new Placed(written(), null, true)) : this;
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
        return new TypedNativeCall(callee, kids, info, pos, notes);
    }
    /** This call rebuilt over {@code args}, typed {@code info}, at {@code pos}: the same function, and what its code
     *  wrote kept (a rewrite that keeps the call keeps it; one that changes how many arguments a call an edition swapped
     *  holds is refused, above). */
    public TypedNativeCall with(List<TypedSpec> args, ExprType info,
            @com.legend.base.Nullable com.legend.protocol.SourceInfo pos) {
        return new TypedNativeCall(callee, args, info, pos, notes);
    }

    /** This call with {@code other} in its callee's place: its arguments, type and position, and what its code wrote,
     *  kept (an edition's function that answers by another, a database's or Pure's own: census C11, 2026-12-03). What
     *  the code wrote is carried here, never read out of the call (ArchitectureTest.nothingDecidesByWhatAnEditionSwapped). */
    public TypedNativeCall calling(TypedFunction other) {
        return new TypedNativeCall(other, args, info, pos, notes);
    }

    /** The id of the function this call's code wrote: the overload the written call resolved to, where its edition
     *  chose another function for it; the callee's own for any other call. */
    public com.legend.model.FunctionId writtenId() {
        Written written = written();
        return written == null ? callee.id() : written.callee().id();
    }

    /** The qualified name of the function this call's code wrote ({@link #writtenId}'s). */
    public String writtenName() {
        Written written = written();
        return written == null ? callee.qualifiedName() : written.callee().qualifiedName();
    }

    /** The arguments as this call's code wrote them: an edition's word arguments, which follow them, dropped. */
    public List<TypedSpec> writtenArgs() {
        Written written = written();
        return written == null ? args : args.subList(0, written.args());
    }

    /** This call as its code wrote it: the overload the written call resolved to, over the arguments its code wrote,
     *  where its edition chose another function for it; itself for any other call. For a name a piece of code is known
     *  by that must not depend on the edition it was typed in (a function body's rows' scope, {@code
     *  resolver.FunctionBodyRows.scopeId}; the door-parity lanes' move of 2026-12-07): read through the call, as
     *  {@link #writtenId} is, never out of it. */
    public TypedNativeCall asWritten() {
        Written written = written();
        return written == null ? this : new TypedNativeCall(written.callee(), writtenArgs(), info, pos,
                notes(null, placement(), across()));
    }

    @Override
    public TypedSpec withInfo(ExprType info) {
        return new TypedNativeCall(callee, args, info, pos, notes);
    }
}
