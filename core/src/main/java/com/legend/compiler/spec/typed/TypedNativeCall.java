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
    public record Written(TypedFunction callee, int args, @com.legend.base.Nullable Outside outside,
            @com.legend.base.Nullable ByDatabase byDatabase) {
        public Written {
            java.util.Objects.requireNonNull(callee, "callee");
            if (args < 0) {
                throw new IllegalArgumentException("a call's written arguments: " + args);
            }
        }

        /** What the code wrote, with no answer outside a store query that differs from the call. */
        public Written(TypedFunction callee, int args) {
            this(callee, args, null, null);
        }

        /** This record with {@code outside} as the call's answer outside any store query. */
        public Written outsideAs(@com.legend.base.Nullable Outside outside) {
            return new Written(callee, args, outside, byDatabase);
        }

        /** This record with {@code byDatabase} as the call's answers inside a store query, by database. */
        public Written byDatabaseAs(@com.legend.base.Nullable ByDatabase byDatabase) {
            return new Written(callee, args, outside, byDatabase);
        }
    }

    /**
     * HOW A CALL WHOSE ANSWER DEPENDS ON THE DATABASE IS ANSWERED INSIDE A STORE QUERY, by the statement's database,
     * written by the type-checker (B1b of the one-edition program, 2026-12-06): the database's own function on the
     * databases each row names, the first that names it winning; Pure's own elsewhere; or, where neither, a refusal by
     * {@code named}. The planner, which knows the statement's database, picks; until B1b it asked the edition's rows
     * itself ({@code compiler.spec.edition.OfTheDatabase.settle}).
     */
    public record ByDatabase(List<On> ons, @com.legend.base.Nullable TypedFunction pures, String named) {
        public ByDatabase {
            ons = List.copyOf(ons);
            java.util.Objects.requireNonNull(named, "named");
        }

        /** The database's own function on {@code on}. */
        public record On(java.util.Set<com.legend.model.ConnectionDefinition.DatabaseType> on, TypedFunction function) {
            public On {
                on = java.util.Collections.unmodifiableSet(new java.util.LinkedHashSet<>(on));
            }
        }
    }

    /** The type-checker's answers inside a store query by database, or null where the call's answer is the same on
     *  every database. */
    public @com.legend.base.Nullable ByDatabase byDatabase() {
        return written == null ? null : written.byDatabase();
    }

    /** This call with {@code byDatabase} as its answers inside a store query (the type-checker's). */
    public TypedNativeCall withByDatabase(ByDatabase byDatabase) {
        Written w = written != null ? written : new Written(callee, args.size());
        return new TypedNativeCall(callee, args, info, pos, w.byDatabaseAs(byDatabase));
    }

    /**
     * HOW A CALL AN EDITION CHOSE IS ANSWERED OUTSIDE ANY STORE QUERY, written by the type-checker where it chooses the
     * edition's function (B1b of the one-edition program, 2026-12-06): data, so that the planner -- which learns where
     * code runs, inside a store query or in the code's own Java -- reads the call and never the edition's rows. Until
     * then the planner asked the rows itself, after the type-checker ({@code compiler.spec.edition.OutsideAStoreQuery},
     * called from the inliner and the store resolver).
     *
     * @param kind        Pure's own function in the call's place; a cast; an answer the types alone give (legend-pure's
     *                    answer to a comparison across types in a body: false, or an index of -1); or the call itself,
     *                    written so ({@link Kind#SAME}: an edition chose the call and it means the same outside)
     * @param function    Pure's own function, for {@link Kind#FUNCTION}
     * @param acrossTypes for {@link Kind#FUNCTION} or {@link Kind#SAME}, a comparison whose arguments' types the body cannot see (typed
     *                    against {@code Any} or a type variable): legend-pure's answer where they cross at the call,
     *                    finished where the code is placed outside a store query and the types are the call's (B1b's
     *                    audit, MUST-FIX 2, 2026-12-06); null where the types decide nothing more
     */
    public record Outside(Kind kind, @com.legend.base.Nullable TypedFunction function,
            @com.legend.base.Nullable AcrossTypes acrossTypes) {
        public enum Kind { FUNCTION, CAST, FALSE, MINUS_ONE, SAME }

        /** legend-pure's answer to a comparison whose arguments' types cross: false (an equality never empty, a
         *  membership), or -1 (an index). */
        public enum AcrossTypes { FALSE, MINUS_ONE }

        public Outside {
            java.util.Objects.requireNonNull(kind, "kind");
            if ((kind == Kind.FUNCTION) != (function != null)) {
                throw new IllegalArgumentException("an outside answer names a function exactly when it is one: " + kind);
            }
            if (acrossTypes != null && kind != Kind.FUNCTION && kind != Kind.SAME) {
                throw new IllegalArgumentException("an answer across types is a comparison's, as Pure's own function or"
                        + " as itself: " + kind);
            }
        }

        /** An answer with no comparison left to finish. */
        public Outside(Kind kind, @com.legend.base.Nullable TypedFunction function) {
            this(kind, function, null);
        }

        /** The call itself: an edition chose it, and it means the same outside a store query. */
        public static final Outside SAME_OUTSIDE = new Outside(Kind.SAME, null);
    }

    /** The answer the type-checker wrote for this call outside any store query, or null where it is the call itself. */
    public @com.legend.base.Nullable Outside outsideAnswer() {
        return written == null ? null : written.outside();
    }

    /** This call, where an edition chose it and no answer outside a store query is written on it yet, with the call
     *  itself written as that answer ({@link Outside#SAME_OUTSIDE}): the type-checker's, where it finds the call means
     *  the same there, so that a call reaching the place where code runs with no answer is one built after it wrote
     *  them, refused by name ({@link #outsideAStoreQuery}; B1b's audit, S4, 2026-12-06). Itself for any other call. */
    public TypedNativeCall answeredAlikeOutside() {
        return written == null || written.outside() != null ? this
                : new TypedNativeCall(callee, args, info, pos, written.outsideAs(Outside.SAME_OUTSIDE));
    }

    /** This call with {@code outside} as its answer outside any store query, what its code wrote kept (the call's own
     *  function where no edition swapped it). The type-checker's, where it writes the answers. */
    public TypedNativeCall withOutside(Outside outside) {
        Written w = written != null ? written : new Written(callee, args.size());
        return new TypedNativeCall(callee, args, info, pos, w.outsideAs(outside));
    }

    /** This call as it is outside any store query: the answer its edition's type-checker wrote for it, over the call's
     *  arguments as they are now; itself where it wrote none. The planner's one way to read it. */
    public TypedSpec outsideAStoreQuery() {
        if (written == null) {
            // no edition chose this call (the type-checker writes the code's record on every call it swaps)
            return this;
        }
        Outside o = written.outside();
        if (o == null) {
            // a call an edition chose that reached the place where code runs with no answer written for it: built after
            // the type-checker's last pass (B1b's audit, S4, 2026-12-06: until then it read as "the same")
            throw new IllegalStateException("a call of " + callee.qualifiedName() + ", which an edition chose for the"
                    + " code's " + written.callee().qualifiedName() + ", holds no answer outside a store query: it was"
                    + " built after the type-checker wrote them (rebuild it with TypedNativeCall.with or calling)");
        }
        return switch (o.kind()) {
            case SAME -> this;
            // Pure's own function: no answer by database is left to settle (it is no "as the database" call there)
            case FUNCTION -> new TypedNativeCall(java.util.Objects.requireNonNull(o.function()), args, info, pos,
                    written.byDatabaseAs(null).outsideAs(o.acrossTypes() == null ? Outside.SAME_OUTSIDE
                            : new Outside(Outside.Kind.FUNCTION, o.function(), o.acrossTypes())));
            case CAST -> new TypedCast(args.get(0), info.type(), info, TypedCast.PURE_CAST);
            case FALSE -> new TypedCBoolean(false, info);
            case MINUS_ONE -> new TypedCInteger(-1L, info);
        };
    }

    /** The literal legend-pure answers for this call where its arguments' types cross ({@link Outside#acrossTypes}),
     *  over the call's arguments as they are now; null where no such answer is written. */
    public @com.legend.base.Nullable TypedSpec acrossTypesAnswer() {
        Outside o = written == null ? null : written.outside();
        if (o == null || o.acrossTypes() == null) {
            return null;
        }
        return switch (o.acrossTypes()) {
            case FALSE -> new TypedCBoolean(false, info);
            case MINUS_ONE -> new TypedCInteger(-1L, info);
        };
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
    /** This call rebuilt over {@code args}, typed {@code info}, at {@code pos}: the same function, and what its code
     *  wrote kept (a rewrite that keeps the call keeps it; one that changes how many arguments a call an edition swapped
     *  holds is refused, above). */
    public TypedNativeCall with(List<TypedSpec> args, ExprType info,
            @com.legend.base.Nullable com.legend.protocol.SourceInfo pos) {
        return new TypedNativeCall(callee, args, info, pos, written);
    }

    /** This call with {@code other} in its callee's place: its arguments, type and position, and what its code wrote,
     *  kept (an edition's function that answers by another, a database's or Pure's own: census C11, 2026-12-03). What
     *  the code wrote is carried here, never read out of the call (ArchitectureTest.nothingDecidesByWhatAnEditionSwapped). */
    public TypedNativeCall calling(TypedFunction other) {
        return new TypedNativeCall(other, args, info, pos, written);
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
        return new TypedNativeCall(callee, args, info, pos, written);
    }
}
