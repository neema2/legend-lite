// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.builtin.Pure;
import com.legend.compiler.element.type.Multiplicity;
import com.legend.compiler.element.type.PlatformTypes;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import java.util.ArrayList;
import java.util.List;

/**
 * ONE EQUALITY, MEMBERSHIP (the one-equality plan's phase 3, 2026-11-29): {@code contains}, {@code in} and
 * {@code indexOf} over a list of the user's values -- whether a value is among them, and where. Moved here whole
 * from the native rules' file ({@link Scalars}), where it was a comparison of the user's values written outside
 * the equality classes (the census of 2026-11-29; {@code OneEqualityGuardTest}). Each reads its two sides by the
 * one equality ({@link Equalities#member}) and writes the membership.
 */
final class EqMember {
    private EqMember() {
    }

    /** A membership's two sides after its rule's first steps: the answer, where one of those steps gave it; else
     *  the list and the value sought, as the remaining steps take them. */
    record Sides(@com.legend.base.Nullable SqlExpr answer, List<SqlExpr> args) {
    }

    /** {@code contains} (a collection's and a String's), lite's own: its first steps, the list and the value read
     *  by the one equality ({@link Equalities#member}: two kinds the query's text names that can never be equal are
     *  no member, both sides still evaluated; a date-time written as its text meets held ones by their instants;
     *  step 6B, slice 5), then its last steps. */
    static SqlExpr contains(TypedNativeCall n, List<SqlExpr> args) {
        Sides sides = containsHead(n, args, KindFamilies.EXACT_TOGETHER);
        if (sides.answer() != null) {
            return sides.answer();
        }
        Equalities.Member member = Equalities.member(n, n.args().get(0), sides.args().get(0), n.args().get(1),
                sides.args().get(1));
        return member.never() != null ? member.never() : containsTail(n, List.of(member.list(), member.needle()));
    }

    /** {@code contains}' first steps, shared by every function of the family: the forms that answer by themselves
     *  (a Variant, a comparator, the TDS null, a String's own contains, a mixed list by {@code families}), and the
     *  list boxed. */
    static Sides containsHead(TypedNativeCall n, List<SqlExpr> args, KindFamilies families) {
        // dispatch by the RESOLVED CALLEE's param mult (C1
        // indexOf pattern) — string::contains keeps the scalar.
        // The COLLECTION callee over a to-one value (a [0..1]
        // column, a c1-collapsed literal) is membership in a list
        // of at most one: it boxes, so the SQL is list membership
        // (`$x.qty->contains(1)` wrote list_contains(t0.qty, 1),
        // which DuckDB refuses). A [0..1] STRING source no longer
        // reaches this callee: it resolves to engine's
        // contains(String[0..1], String[1]) (stringExtension.pure:21).
        boolean collCallee = !(n.callee().parameters().get(0)
                .multiplicity() instanceof Multiplicity.Bounded pb0
                && pb0.upper() != null && pb0.upper() <= 1);
        if (collCallee && args.size() == 2 && com.legend.compiler.spec.typed.VariantEquality.between(n.args().get(0),
                n.args().get(1)) == com.legend.compiler.spec.typed.VariantEquality.Verdict.DISJOINT) {
            // a Variant's membership by equality: among Variants only identity decides (register S401),
            // refused by name (VariantEquality.between); among values of other types alone, never a member
            return new Sides(new SqlExpr.BoolLit(false), args);
        }
        if (collCallee) {
            args = new java.util.ArrayList<>(args);
            args.set(0, PureSql.asList(args.get(0),
                    !Scalars.isToOne(n.args().get(0))));
        }
        // contains(coll, val, comparator): filter by the comparator
        // against the needle, then non-empty. SQL lambdas are
        // positional and list_filter is 1-param — the needle
        // parameter closes over by SUBSTITUTION.
        if (args.size() == 3 && args.get(2) instanceof SqlExpr.Lambda comp
                && comp.params().size() == 2 && args.get(0) instanceof SqlExpr.TaggedList tlc) {
            // a mixed list (track L): the comparator over the needle and the element at each position
            return new Sides(TaggedLists.containsBy(tlc, args.get(1), comp), args);
        }
        if (args.size() == 3 && args.get(2) instanceof SqlExpr.Lambda comp
                && comp.params().size() == 2) {
            // pure contains.pure: exists(x | $comparator->eval($value, $x))
            // — the FIRST comparator param binds the NEEDLE, the
            // second each element (C1.5b; the reversed binding sent
            // [1,2,3]->contains(5, {v,e|$v>$e}) the wrong way)
            SqlExpr needle = args.get(1);
            SqlExpr body = Scalars.substituteRef(comp.body(), comp.params().get(0), needle);
            return new Sides(new SqlExpr.Call(SqlFn.GREATER, List.of(
                    SqlExpr.Call.of(SqlFn.LIST_LENGTH,
                            SqlExpr.Call.of(SqlFn.LIST_FILTER, args.get(0),
                                    new SqlExpr.Lambda(
                                            List.of(comp.params().get(1)), body))),
                    new SqlExpr.IntLit(0))), args);
        }
        // TO-ONE singleton-literal needle (['ISIN2']) unwraps
        if (args.get(1) instanceof SqlExpr.ArrayLit al
                && al.elements().size() == 1
                && Scalars.isToOne(n.args().get(1))) {
            args = List.of(args.get(0), al.elements().get(0));
        }
        Type elem = n.args().get(0).info().type();
        Type val = n.args().get(1).info().type();
        // a ^TDSNull()-TYPED needle (TDSNull is DATA): membership
        // of the null cell is an IS NULL scan — the ctor lowers
        // to the SQL NULL literal, and list containment of NULL
        // is never true under three-valued equality (resolver-bug
        // burn follow-on: the right-outer-join goldens assert
        // contains(^TDSNull()) over the null-fanned key column)
        if (val instanceof Type.ClassType nc0
                && PlatformTypes.TDS_NULL_FQN.equals(nc0.fqn())) {
            return new Sides(CollectionLanes.nullMembership(args.get(0)), args);
        }
        // the TDSNull sentinel (^TDSNull() travels as the literal
        // string 'TDSNull' on the wire) probes for a NULL cell —
        // against a NON-string element list the string could never
        // match anyway (today it dies as a cross-type comparison)
        if (args.get(1) instanceof SqlExpr.StringLit snl
                && "TDSNull".equals(snl.value())
                && elem != Type.Primitive.STRING) {
            return new Sides(CollectionLanes.nullMembership(args.get(0)), args);
        }
        if (!collCallee) {
            // string::contains, [1] or engine's [0..1] overload
            // (stringExtension.pure:21: isNotEmpty && contains) —
            // same guard as startsWith/endsWith; STRPOS' accidental
            // NULL>0 was filter-equivalent but NULL != false in value
            // position
            return new Sides(NullSemantics.optionalOperandGuards(n, args,
                    new SqlExpr.Call(SqlFn.GREATER, List.of(
                            new SqlExpr.Call(SqlFn.STRPOS, args),
                            new SqlExpr.IntLit(0)))), args);
        }
        // a MIXED list (track L, 2026-10-29; an Any-LUB literal, or a Number-LUB literal mix read as one):
        // membership by the needle's kind's channel, a tagged needle by element; a kind the list has no
        // channel for (an instance, another kind) is a member of nothing
        SqlExpr.TaggedList mixedColl = Scalars.asTaggedList(n.args().get(0), args.get(0));
        if (mixedColl != null) {
            return new Sides(args.get(1) instanceof SqlExpr.Tagged needleT
                    ? TaggedLists.containsElement(mixedColl, needleT, families)
                    : TaggedLists.contains(mixedColl,
                            MixedEncoding.kindOfValue(n.args().get(1), args.get(1)), args.get(1),
                            n.args().get(1).info().type(), families), args);
        }
        if (collCallee && args.get(1) instanceof SqlExpr.Tagged sought
                && EqTagged.oneKindOf(n.args().get(0)) instanceof String kind) {
            // a value typed when the query runs, sought in a list of one kind
            return new Sides(EqTagged.taggedAmong(sought, kind, args.get(0), families), args);
        }
        return new Sides(null, args);
    }

    /** {@code contains}' last steps over the list and the value sought as its rule read them. */
    static SqlExpr containsTail(TypedNativeCall n, List<SqlExpr> args) {
        Type elem = n.args().get(0).info().type();
        Type val = n.args().get(1).info().type();
        if (!PlatformTypes.isAny(elem) && MixedEncoding.unwrapVariant(args.get(1)) instanceof SqlExpr.Tagged known
                && known.candidates().size() == 1) {
            // the value sought is of ONE kind under its author's upcast (1->cast(@Any)): sought as that kind, so a
            // list of another kind holds it nowhere (EqTagged.byItsKind; the clean equality, 2026-11-28)
            val = MixedEncoding.kindType(known.candidates().get(0).kind());
            args = List.of(args.get(0), known.candidates().get(0).value());
        }
        // A heterogeneous (Any) list is variant-wrapped — wrap the
        // needle the same way so containment compares JSON to JSON.
        // This MUST precede the cross-kind rule: an Any list can
        // legitimately contain an instance (audit: class-in-mixed-list
        // containment was constant FALSE).
        if (PlatformTypes.isAny(elem)) {
            return new SqlExpr.Membership(MixedEncoding.unwrapVariant(args.get(1)) instanceof SqlExpr.Tagged t
                    ? EqTagged.asVariant(t) : SqlExpr.Call.of(SqlFn.TO_VARIANT, args.get(1)),
                    args.get(0));
        }
        // Pure equality never relates an instance to a primitive —
        // CONCRETE cross-kind containment is statically FALSE (SQL
        // list_contains would refuse to even type it).
        if (Scalars.isClassish(elem) != Scalars.isClassish(val)) {
            return new SqlExpr.BoolLit(false);
        }
        // NULL-safe: containment in a NULL list (toMany over JSON
        // null) is pure's empty-collection FALSE, not SQL NULL.
        return SqlExpr.Call.of(SqlFn.COALESCE,
                new SqlExpr.Membership(args.get(1), args.get(0)),
                new SqlExpr.BoolLit(false));
    }

    /** {@code in}, lite's own: its first steps, the value and the list read by the one equality as contains'
     *  ({@link Equalities#member}; step 6B, slice 5), then its last steps. */
    static SqlExpr in(TypedNativeCall n, List<SqlExpr> args) {
        SqlExpr early = inEarly(n, args);
        if (early != null) {
            return early;
        }
        SqlExpr raw = inSought(n, args);
        SqlExpr mixed = inMixed(n, args, raw, KindFamilies.EXACT_TOGETHER);
        if (mixed != null) {
            return mixed;
        }
        Equalities.Member member = Equalities.member(n, n.args().get(1), args.get(1), n.args().get(0), raw);
        if (member.never() != null) {
            return member.never();
        }
        if (member.list() != args.get(1) || member.needle() != raw) {
            // (a list of one the SQL writes as its one value is compared with the needle)
            return SqlExpr.Call.of(SqlFn.COALESCE, Equalities.aList(member.list())
                    ? new SqlExpr.Membership(member.needle(), member.list())
                    : SqlExpr.Call.of(SqlFn.EQUAL, member.needle(), member.list()), new SqlExpr.BoolLit(false));
        }
        return inTail(n, args, raw);
    }

    /** {@code in}'s answers by the two sides' types and shapes alone, shared by every function of the family; null
     *  where none of them answers. */
    static @com.legend.base.Nullable SqlExpr inEarly(TypedNativeCall n, List<SqlExpr> args) {
        // a Variant's membership: among Variants only identity decides (register S401), refused by name; among
        // values of other types alone, never a member
        if (com.legend.compiler.spec.typed.VariantEquality.between(n.args().get(0), n.args().get(1))
                == com.legend.compiler.spec.typed.VariantEquality.Verdict.DISJOINT) {
            return new SqlExpr.BoolLit(false);
        }
        // TYPE-aware membership: a kind-mismatched needle is never a
        // member — static FALSE, not a DB error.
        if (MixedEncoding.kindMismatch(n.args().get(0).info().type(),
                n.args().get(1).info().type())) {
            return new SqlExpr.BoolLit(false);
        }
        // in(x, []) is FALSE in pure; empty lowers to NULL and
        // `x IN (NULL)` would drop rows under negation (audit).
        if (args.get(1) instanceof SqlExpr.NullLit) {
            return new SqlExpr.BoolLit(false);
        }
        return null;
    }

    /** The value sought, on the wire type the list gives it. */
    static SqlExpr inSought(TypedNativeCall n, List<SqlExpr> args) {
        return CastPolicy.comparisonWireOperand(n.args().get(0), args.get(0), n.args().get(1));
    }

    /** {@code in} over a MIXED list (track L, 2026-10-29), by {@code families}; null where the list is none. */
    static @com.legend.base.Nullable SqlExpr inMixed(TypedNativeCall n, List<SqlExpr> args, SqlExpr raw,
            KindFamilies families) {
        SqlExpr.TaggedList tl = args.get(1) instanceof SqlExpr.Tagged one ? EqTagged.listOfOne(one)
                : Scalars.asTaggedList(n.args().get(1), args.get(1));
        if (tl != null) {
            return raw instanceof SqlExpr.Tagged needleT
                    ? TaggedLists.containsElement(tl, needleT, families)
                    : TaggedLists.contains(tl, MixedEncoding.kindOfValue(n.args().get(0), raw), raw,
                            n.args().get(0).info().type(), families);
        }
        if (args.get(0) instanceof SqlExpr.Tagged sought && EqTagged.oneKindOf(n.args().get(1)) instanceof String kind) {
            // a value typed when the query runs, sought in a list of one kind
            return EqTagged.taggedAmong(sought, kind, args.get(1), families);
        }
        return null;
    }

    /** {@code in}'s last steps over the value sought as its rule read it. */
    static SqlExpr inTail(TypedNativeCall n, List<SqlExpr> args, SqlExpr raw) {
        // Any-collection variant wrap decided by LOWERED shape
        // (ListShapes rule): plain-lowered literal lists compare plain.
        boolean collVariant = PlatformTypes.isAny(
                n.args().get(1).info().type())
                && !(args.get(1) instanceof SqlExpr.ArrayLit al
                        && al.elements().stream().noneMatch(
                                MixedEncoding::variantWrapped))
                // a SCALAR-STAMPED RHS compares PLAIN — one element,
                // no variant harmonization (to_json(needle) IN
                // ('John') did not bind). Stamp-read (burn-to-zero;
                // was wrap-by-proof).
                && !Scalars.isToOne(n.args().get(1));
        SqlExpr needle = collVariant
                ? SqlExpr.Call.of(SqlFn.TO_VARIANT, raw) : raw;
        // A RELATION-shaped collection = LIST-aggregated subquery;
        // membership is list containment (NULL list = empty = FALSE).
        if (Type.relationValued(n.args().get(1).info())) {
            return SqlExpr.Call.of(SqlFn.COALESCE,
                    new SqlExpr.Membership(needle, args.get(1)),
                    new SqlExpr.BoolLit(false));
        }
        // a COLLECTION-VALUED expression RHS (split(...) etc.) is
        // MEMBERSHIP, never a 2-element literal list — the flat IN
        // collapsed to '=' downstream (ledger cluster 35: silent
        // wrong rows, 'LEGALNAME = string_split(...)')
        if (!(args.get(1) instanceof SqlExpr.ArrayLit)
                && !(args.get(1) instanceof SqlExpr.PlanParam)
                && n.args().get(1).info().multiplicity().isMany()) {
            return SqlExpr.Call.of(SqlFn.COALESCE,
                    new SqlExpr.Membership(needle, args.get(1)),
                    new SqlExpr.BoolLit(false));
        }
        List<SqlExpr> flat = new ArrayList<>();
        flat.add(needle);
        if (args.get(1) instanceof SqlExpr.ArrayLit arr) {
            flat.addAll(arr.elements());
        } else {
            flat.add(args.get(1));
        }
        // pure in() is TOTAL (Boolean[1] — false over an empty needle,
        // never empty): coalesce the SQL three-valued NULL to false so
        // a [0..1] read's in() projects pure's false, not TDSNull.
        // (not(in) stays correct: not(coalesce(NULL->false)) = true =
        // the engine's processNotIn 'OR IS NULL' outcome.)
        return SqlExpr.Call.of(SqlFn.COALESCE,
                new SqlExpr.Call(SqlFn.IN, flat),
                new SqlExpr.BoolLit(false));
    }

    /** {@code indexOf}, lite's own: a list's (0-based, -1 on a miss) or a String's, by the resolved callee; the list
     *  and the value read by the one equality as contains' ({@link Equalities#member}; step 6B, slice 5: two kinds
     *  that can never be equal are found nowhere, both sides still evaluated). */
    static SqlExpr indexOf(TypedNativeCall n, List<SqlExpr> args) {
        if (!indexOfAList(n)) {
            return Scalars.indexOfText(args);
        }
        if (indexOfNothing(n)) {
            return new SqlExpr.IntLit(-1);
        }
        SqlExpr.TaggedList mixed = Scalars.asTaggedList(n.args().get(0), args.get(0));
        if (mixed != null && (args.get(1) instanceof SqlExpr.Tagged
                || MixedEncoding.kindOfValue(n.args().get(1), args.get(1)) != null)) {
            // (a value whose kind only its runtime value names keeps the membership's own rule, below)
            return EqTagged.indexOf(mixed, n.args().get(1), args.get(1));
        }
        if (mixed == null && args.get(1) instanceof SqlExpr.Tagged sought
                && EqTagged.oneKindOf(n.args().get(0)) instanceof String kind) {
            // a value typed when the query runs, sought in a list of one kind
            return EqTagged.taggedPlaceIn(sought, kind, indexOfsList(n, args), KindFamilies.EXACT_TOGETHER);
        }
        Equalities.Member member = Equalities.member(n, n.args().get(0), indexOfsList(n, args), n.args().get(1),
                args.get(1));
        if (member.never() != null) {
            return new SqlExpr.Case(List.of(new SqlExpr.Case.When(member.never(), new SqlExpr.IntLit(0))),
                    new SqlExpr.IntLit(-1), SqlExpr.Reason.OPERATOR);
        }
        return positionIn(member.list(), member.needle());
    }

    /** Whether {@code indexOf}'s call is the LIST search: by the RESOLVED CALLEE's declared param -- a [*] set is
     *  the list search (collection::indexOf), a [1] string the substring search -- never the operand's SQL shape
     *  (C1: scalar-stamped singletons lower scalar; the old type+ArrayLit sniff sent ['a']->indexOf to strpos). */
    static boolean indexOfAList(TypedNativeCall n) {
        boolean listCallee = !(n.callee().parameters().get(0)
                .multiplicity() instanceof Multiplicity.Bounded pb
                && pb.upper() != null && pb.upper() <= 1);
        return listCallee || n.args().get(0).info().type() != Type.Primitive.STRING;
    }

    /** A Variant's position: among Variants only identity decides (register S401), refused by name; among values
     *  of other types alone it is never found. */
    static boolean indexOfNothing(TypedNativeCall n) {
        return com.legend.compiler.spec.typed.VariantEquality.between(n.args().get(0), n.args().get(1))
                == com.legend.compiler.spec.typed.VariantEquality.Verdict.DISJOINT;
    }

    /** The list a list's {@code indexOf} searches: the operand conforms to the list contract by stamp (asList) and
     *  COMPACTS on the value lane (§5 positional consumer — R1 instrument). */
    static SqlExpr indexOfsList(TypedNativeCall n, List<SqlExpr> args) {
        return CollectionLanes.compactIfValueLane(n.args().get(0),
                PureSql.asList(args.get(0), !Scalars.isToOne(n.args().get(0))));
    }

    /** The 0-based place of {@code needle} in {@code list} by the database's own position, -1 on a miss. */
    static SqlExpr positionIn(SqlExpr list, SqlExpr needle) {
        return new SqlExpr.Call(SqlFn.MINUS, List.of(
                new SqlExpr.Call(SqlFn.COALESCE, List.of(
                        new SqlExpr.Call(SqlFn.LIST_POSITION, List.of(list, needle)),
                        new SqlExpr.IntLit(0))),
                new SqlExpr.IntLit(1)));
    }
}
