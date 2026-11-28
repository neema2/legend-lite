// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec;

import com.legend.builtin.Pure;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.element.TypedFunction;
import com.legend.compiler.element.type.PlatformTypes;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedCrossTypeComparison;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.model.FunctionId;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * THE ONE EQUALITY'S TYPE RULE (B3 step 5; the user's ruling of 2026-11-24, docs/records/compat-stage-b-plan-2026-11-24.md,
 * "The one equality"): two values are equal only when they have the same type and the same value. A comparison whose
 * two sides' types are known when the query is compiled and differ is a mistake -- {@code 1 == 1.0}, an enumeration
 * against a String, a day against a date-time, two unrelated classes -- and the typer marks it
 * ({@link TypedCrossTypeComparison}). Ordering is held to the same rule.
 *
 * <p>The type of a side, as the rule reads it: Integer, Float and Decimal each a type (a Decimal of any precision is a
 * Decimal); String; Boolean; Byte; a day ({@code StrictDate}); a date-time; a time; each enumeration; Variant; a class,
 * crossing another only when no value can be of both (neither is a subtype of the other and they share no subclass).
 * Known only when the query runs, and never marked: {@code Number}, the abstract {@code Date}, {@code LatestDate},
 * {@code Any}, the {@code Enum} class, the SQL null's sentinel in both spellings ({@code TDSNull}, {@code SQLNull}), a type variable, a generic, a function, a relation. Each comparison is known by its declaration's identity, never its name.
 */
public final class EqualityClasses {

    private EqualityClasses() {
    }

    /** A comparison whose two sides' types differ: its kind, its operator as a message writes it, and the two types. */
    public record Crossing(TypedCrossTypeComparison.Kind kind, String operator, Type left, Type right) {
    }

    /**
     * {@code answer}, a comparison written in a FUNCTION's body, marked as the function's and not the query's: the
     * comparison without its source position. What the mark is for: a comparison of two values typed only by the
     * columns they read is refused where the query is planned ({@code lowering.HeldKinds}) only when the query's
     * author wrote it -- a function's author who declared a side {@code Number}, {@code Any} or the abstract
     * {@code Date} said the values are compared when the query runs, and a library may refuse such a pair itself, in
     * its own words (the time-series library's meeting of a line of days and a line of moments: found 2026-11-27, the
     * planning-time refusal pre-empted it). The lowering reads "no position" as "not the query's own" already (a
     * mapping's translation, a milestoning filter). An assert keeps its position (its failure's record names it), as
     * does anything that is no plain comparison (a refusal's record, a comparison kept for its call).
     */
    static TypedSpec notTheQuerys(TypedSpec answer) {
        if (!(answer instanceof com.legend.compiler.spec.typed.TypedNativeCall c) || c.pos() == null
                || c.callee().definition() == null) {
            return answer;
        }
        Comparison comparison = COMPARISONS.get(com.legend.builtin.Comparisons.lites(c.callee().id()));
        return comparison == null || comparison.kind() == TypedCrossTypeComparison.Kind.ASSERT ? answer
                : new com.legend.compiler.spec.typed.TypedNativeCall(c.callee(), c.args(), c.info(), null,
                        c.outsideStore());
    }

    /** A comparison the rule reads: its kind and its operator as a message writes it. */
    private record Comparison(TypedCrossTypeComparison.Kind kind, String operator) {
    }

    /** Each comparison the rule reads, by its declaration's identity. */
    private static final Map<FunctionId, Comparison> COMPARISONS = comparisons();

    private static Map<FunctionId, Comparison> comparisons() {
        java.util.Map<FunctionId, Comparison> all = new java.util.LinkedHashMap<>();
        put(all, Pure.AT_BOOLEAN_EQUAL, TypedCrossTypeComparison.Kind.EQUALITY, "==");
        put(all, Pure.AT_BOOLEAN_EQ, TypedCrossTypeComparison.Kind.EQUALITY, "eq");
        // lite's own comparison of two sides in any order (register S430): held to the rule where == is, by lite's
        // setting at every door (litesOwn)
        put(all, Pure.AT_LEGEND_LITE_HAS_SAME_ELEMENTS, TypedCrossTypeComparison.Kind.EQUALITY, "hasSameElements");
        put(all, Pure.AT_COLLECTION_IN, TypedCrossTypeComparison.Kind.MEMBERSHIP, "in");
        put(all, List.of(FunctionId.of(Pure.CONTAINS__ANY_MANY__ANY_1)), TypedCrossTypeComparison.Kind.MEMBERSHIP,
                "contains");
        put(all, Pure.AT_COLLECTION_INDEX_OF, TypedCrossTypeComparison.Kind.INDEX, "indexOf");
        put(all, Pure.AT_BOOLEAN_LESS_THAN, TypedCrossTypeComparison.Kind.ORDERING, "<");
        put(all, Pure.AT_BOOLEAN_LESS_THAN_EQUAL, TypedCrossTypeComparison.Kind.ORDERING, "<=");
        put(all, Pure.AT_BOOLEAN_GREATER_THAN, TypedCrossTypeComparison.Kind.ORDERING, ">");
        put(all, Pure.AT_BOOLEAN_GREATER_THAN_EQUAL, TypedCrossTypeComparison.Kind.ORDERING, ">=");
        put(all, Pure.AT_LANG_COMPARE, TypedCrossTypeComparison.Kind.ORDERING, "compare");
        put(all, List.of(FunctionId.of(Pure.MAX__NUMBER_1__NUMBER_1), FunctionId.of(Pure.MAX__DATE_1__DATE_1)),
                TypedCrossTypeComparison.Kind.ORDERING, "max");
        put(all, List.of(FunctionId.of(Pure.MIN__NUMBER_1__NUMBER_1), FunctionId.of(Pure.MIN__DATE_1__DATE_1)),
                TypedCrossTypeComparison.Kind.ORDERING, "min");
        // an assert of two sides compares them: its first two arguments (a message and its values may follow)
        put(all, Pure.AT_ASSERTS_ASSERT_EQUALS, TypedCrossTypeComparison.Kind.ASSERT, "assertEquals");
        put(all, Pure.AT_ASSERTS_ASSERT_NOT_EQUALS, TypedCrossTypeComparison.Kind.ASSERT, "assertNotEquals");
        put(all, Pure.AT_ASSERTS_ASSERT_EQ, TypedCrossTypeComparison.Kind.ASSERT, "assertEq");
        put(all, Pure.AT_ASSERTS_ASSERT_NOT_EQ, TypedCrossTypeComparison.Kind.ASSERT, "assertNotEq");
        put(all, Pure.AT_ASSERTS_ASSERT_IS, TypedCrossTypeComparison.Kind.ASSERT, "assertIs");
        put(all, Pure.AT_ASSERTS_ASSERT_IS_NOT, TypedCrossTypeComparison.Kind.ASSERT, "assertIsNot");
        put(all, Pure.AT_ASSERTS_ASSERT_SAME_ELEMENTS, TypedCrossTypeComparison.Kind.ASSERT, "assertSameElements");
        put(all, Pure.AT_ASSERTS_ASSERT_CONTAINS, TypedCrossTypeComparison.Kind.ASSERT, "assertContains");
        put(all, Pure.AT_ASSERTS_ASSERT_NOT_CONTAINS, TypedCrossTypeComparison.Kind.ASSERT, "assertNotContains");
        return java.util.Collections.unmodifiableMap(all);
    }

    /** Whether {@code chosen} is LITE'S OWN comparison ({@code hasSameElements}, register S430): no upstream
     *  function, so no compatibility door's setting has an answer for it -- lite's rule is its meaning whichever door
     *  admitted the code that calls it (two known types never compare: its marker, refused by name where a query is
     *  planned and where a body is compiled; the closing batch of step 6, 2026-11-27: until then the planner checked
     *  it, when the comparison was planned, and a model's compile check did not see it). */
    static boolean litesOwn(TypedFunction chosen) {
        return chosen.definition() != null && Pure.AT_LEGEND_LITE_HAS_SAME_ELEMENTS.contains(chosen.id());
    }

    /** {@link #litesOwn(TypedFunction)} of the function {@code comparison} calls. */
    static boolean litesOwn(TypedSpec comparison) {
        return comparison instanceof com.legend.compiler.spec.typed.TypedNativeCall call && litesOwn(call.callee());
    }

    private static void put(java.util.Map<FunctionId, Comparison> all, List<FunctionId> ids,
            TypedCrossTypeComparison.Kind kind, String operator) {
        for (FunctionId id : ids) {
            all.put(id, new Comparison(kind, operator));
        }
    }

    /** The crossing {@code chosen} applied to {@code args} makes, if it is a comparison whose sides' types are known and
     *  differ. */
    public static Optional<Crossing> crossing(TypedFunction chosen, List<TypedSpec> args, ModelContext ctx) {
        return !compares(chosen, args) ? Optional.empty()
                : crossing(chosen, args.get(0).info().type(), args.get(1).info().type(), ctx);
    }

    /** Whether {@code chosen} applied to {@code args} is a comparison the rule reads: of its two arguments, or an
     *  assert's of its first two. */
    private static boolean compares(TypedFunction chosen, List<TypedSpec> args) {
        Comparison comparison = chosen.definition() == null ? null : COMPARISONS.get(com.legend.builtin.Comparisons.lites(chosen.id()));
        return comparison != null && (args.size() == 2
                || args.size() > 2 && comparison.kind() == TypedCrossTypeComparison.Kind.ASSERT);
    }

    /** {@link #crossing} by the types the two sides' values HOLD, where an upcast written over a side hides it:
     *  {@code 1->cast(@Number)} is the Integer it was, {@code 'a'->cast(@Any)} the String -- a widening cast is the
     *  value as it is. So a comparison one side of which is declared {@code Number}, the abstract {@code Date} or
     *  {@code Any} by such a cast is still known to be between two types (the equality rule's run-time item: equal
     *  means the same type and the same value). */
    public static Optional<Crossing> heldCrossing(TypedFunction chosen, List<TypedSpec> args, ModelContext ctx) {
        return !compares(chosen, args) ? Optional.empty()
                : crossing(chosen, held(args.get(0)), held(args.get(1)), ctx);
    }

    private static Type held(TypedSpec side) {
        Type t = side.info().type();
        if (side instanceof com.legend.compiler.spec.typed.TypedCast c && !c.wire() && c.target().equals(t)
                && declaredOpen(t)) {
            // (a cast DOWN from Any names no held type either: its source's is Any, which has no class here)
            return held(c.source());
        }
        // (what only keeps, reorders or picks among the values it is given holds what they hold -- step 6B, slice 5:
        // read at the upcast alone, [2, 1]->cast(@Number)->sort()->at(0) against a Float inside a function of Any
        // was the database's own = and answered true, where the same written in the query answered false)
        TypedSpec of = declaredOpen(t) ? valuesOf(side) : null;
        return of == null ? t : held(of);
    }

    /** The expression whose values {@code side}'s are, read as {@link #held} reads a side's type: under an upcast,
     *  and through what only keeps, reorders or picks among the values it is given. */
    private static TypedSpec heldBy(TypedSpec side) {
        Type t = side.info().type();
        if (side instanceof com.legend.compiler.spec.typed.TypedCast c && !c.wire() && c.target().equals(t)
                && declaredOpen(t)) {
            return heldBy(c.source());
        }
        TypedSpec of = declaredOpen(t) ? valuesOf(side) : null;
        return of == null ? side : heldBy(of);
    }

    /**
     * Whether one of {@code l} and {@code r} holds a WRITTEN year or year-month and the other a day or a date-time
     * (step 6B part 2, 2026-11-28): a year is typed the abstract {@code Date}, the family a day is of, so the types
     * say nothing -- but a year is no day and no instant, and the two are never equal. What a comparison inside a
     * function is answered by where its call gives such two sides ({@code LiteCrossTypeRule.atTheCall}); the same
     * comparison written in the query is answered by the lowering's reading of the text ({@code
     * lowering.Equalities.apartByTheText}). Until this the database was handed the day against the year's text.
     */
    static boolean aPartialDateAgainstAFullOne(TypedSpec l, TypedSpec r) {
        return writtenPartial(l) && fullDate(r) || writtenPartial(r) && fullDate(l);
    }

    private static boolean writtenPartial(TypedSpec side) {
        TypedSpec by = heldBy(side);
        if (by instanceof com.legend.compiler.spec.typed.TypedCollection list) {
            return !list.elements().isEmpty() && list.elements().stream().allMatch(e -> partial(heldBy(e)));
        }
        return partial(by);
    }

    private static boolean partial(TypedSpec written) {
        return written instanceof com.legend.compiler.spec.typed.TypedCDate d
                && !d.value().precision().atLeast(com.legend.values.PureDateLiteral.Precision.DAY);
    }

    private static boolean fullDate(TypedSpec side) {
        Type t = held(side);
        if (t == Type.Primitive.STRICT_DATE || t == Type.Primitive.DATE_TIME) {
            return true;
        }
        TypedSpec by = heldBy(side);
        if (by instanceof com.legend.compiler.spec.typed.TypedCollection list) {
            return !list.elements().isEmpty() && list.elements().stream().allMatch(e -> full(heldBy(e)));
        }
        return full(by);
    }

    private static boolean full(TypedSpec written) {
        return written.info().type() == Type.Primitive.STRICT_DATE || written.info().type() == Type.Primitive.DATE_TIME
                || written instanceof com.legend.compiler.spec.typed.TypedCDate d
                && d.value().precision().atLeast(com.legend.values.PureDateLiteral.Precision.DAY);
    }

    /** {@link com.legend.compiler.spec.typed.HeldValues#valuesOf}: what a side's values are values of. */
    public static @com.legend.base.Nullable TypedSpec valuesOf(TypedSpec side) {
        return com.legend.compiler.spec.typed.HeldValues.valuesOf(side);
    }

    private static Optional<Crossing> crossing(TypedFunction chosen, Type l, Type r, ModelContext ctx) {
        Comparison comparison = COMPARISONS.get(com.legend.builtin.Comparisons.lites(chosen.id()));
        if (comparison == null) {
            return Optional.empty();
        }
        return differing(l, r, ctx).map(d -> new Crossing(comparison.kind(), comparison.operator(), d[0], d[1]));
    }

    /**
     * The two types by which {@code l} and {@code r} differ, or empty where they are one type or one of them is known
     * only when the query runs. A PAIR, a LIST and a MAP are compared by the types INSIDE them (the edition program's
     * step 6, the plan's 6.3): {@code Pair<Integer, String>} against {@code Pair<Float, String>} differs as an
     * Integer does from a Float, so the answer names those two. Where several of the types inside differ, a pair of
     * two exact numbers (an Integer against a Decimal, which a setting may compare by value) is named only if no
     * other pair differs.
     */
    private static Optional<Type[]> differing(Type l, Type r, ModelContext ctx) {
        Type.RelationType ltab = Type.schemaView(l);
        Type.RelationType rtab = Type.schemaView(r);
        if (ltab != null && rtab != null) {
            // two TABLES are compared column by column, matched by name (step 6B part 2, 2026-11-28): a column of
            // whole numbers against one of Floats, or of Strings, is two types as the same two values are anywhere.
            // Until then the tables' comparison read each cell as its own column's type and answered false when the
            // query ran. Columns the two do not share, and columns that exist only when the query runs, are not this
            // rule's: two tables of other columns are never equal, a fact answered by their names
            if (ltab.isLateBound() || rtab.isLateBound()) {
                return Optional.empty();
            }
            Optional<Type[]> exactOnly = Optional.empty();
            for (Type.Column lc : ltab.columns()) {
                for (Type.Column rc : rtab.columns()) {
                    if (!lc.name().equals(rc.name())) {
                        continue;
                    }
                    Optional<Type[]> inside = differing(lc.type(), rc.type(), ctx);
                    if (inside.isPresent() && !(exactNumber(inside.get()[0]) && exactNumber(inside.get()[1]))) {
                        return inside;
                    }
                    exactOnly = inside.isPresent() ? inside : exactOnly;
                }
            }
            return exactOnly;
        }
        if (l instanceof Type.GenericType gl && r instanceof Type.GenericType gr) {
            if (!(PlatformTypes.isPairCarrier(l) && PlatformTypes.isPairCarrier(r)
                    || PlatformTypes.isListCarrier(l) && PlatformTypes.isListCarrier(r)
                    || PlatformTypes.isMapCarrier(l) && PlatformTypes.isMapCarrier(r))) {
                return Optional.empty();
            }
            Optional<Type[]> exactOnly = Optional.empty();
            for (int i = 0; i < gl.arguments().size(); i++) {
                Optional<Type[]> inside = differing(gl.arguments().get(i), gr.arguments().get(i), ctx);
                if (inside.isPresent() && !(exactNumber(inside.get()[0]) && exactNumber(inside.get()[1]))) {
                    return inside;
                }
                exactOnly = inside.isPresent() ? inside : exactOnly;
            }
            return exactOnly;
        }
        // a side declared Number, or the abstract Date, holds a value of that FAMILY alone: against a type of another
        // family the two can never be equal, which is known where the comparison is compiled -- refused there, as a
        // day against a whole number is (the user, 2026-11-28: "For lite/product, the earlier issues caught the
        // better I think"). Until then `1 == %2020` (a year is typed Date) and `1->cast(@Number) == 'a'` answered
        // false when the query ran. A side declared Any holds anything, and is compared when the query runs still
        String lf = family(l);
        String rf = family(r);
        if (lf != null && rf != null && !lf.equals(rf) && (openFamily(l) || openFamily(r))) {
            return Optional.of(new Type[] {l, r});
        }
        Optional<Type> lc = of(l);
        Optional<Type> rc = of(r);
        if (lc.isEmpty() || rc.isEmpty() || lc.get().equals(rc.get())) {
            return Optional.empty();
        }
        if (l instanceof Type.ClassType lt && r instanceof Type.ClassType rt && related(lt.fqn(), rt.fqn(), ctx)) {
            return Optional.empty();
        }
        return Optional.of(new Type[] {lc.get(), rc.get()});
    }

    private static boolean exactNumber(Type t) {
        return t == Type.Primitive.INTEGER || t == Type.Primitive.DECIMAL;
    }

    /** Whether values of {@code l} and of {@code r} are of two families of types, so never equal whatever each
     *  holds when the query runs ({@link #family}): a date against a number, a number against a String. */
    static boolean acrossFamilies(Type l, Type r) {
        String lf = family(l);
        String rf = family(r);
        return lf != null && rf != null && !lf.equals(rf);
    }

    /** Whether {@code t} is declared a whole family of types: any number, any date. */
    private static boolean openFamily(Type t) {
        return t == Type.Primitive.NUMBER || t == Type.Primitive.DATE;
    }

    /** The family of types a value of {@code t} is of, values of two families never equal: the numbers, the dates,
     *  or the type itself (a String, a Boolean, a time, an enumeration, a model class); null where {@code t} says
     *  none (Any, a type variable, a container, a relation). */
    private static @com.legend.base.Nullable String family(Type t) {
        if (t instanceof Type.PrecisionDecimal) {
            return "a number";
        }
        if (t instanceof Type.Primitive p) {
            String own = p.name();
            return switch (p) {
                case NUMBER, INTEGER, FLOAT, DECIMAL -> "a number";
                case DATE, STRICT_DATE, DATE_TIME, LATEST_DATE -> "a date";
                case STRING, BOOLEAN, BYTE, STRICT_TIME -> own;
            };
        }
        if (t instanceof Type.EnumType e) {
            return "an enumeration";
        }
        return t instanceof Type.ClassType && of(t).isPresent() ? "an object" : null;
    }

    /** The two types by which values of {@code l} and of {@code r} can never be equal under the product's rule, or
     *  empty: {@link #differing}, less a pair of two exact numbers (an Integer and a Decimal compare by value). The
     *  question the rule asks of a comparison it reads, for a caller that compares two sides it plans itself
     *  ({@code hasSameElements}, {@code planner.RootComparison}). */
    public static Optional<Type[]> neverEqual(Type l, Type r, ModelContext ctx) {
        return differing(l, r, ctx).filter(d -> !(exactNumber(d[0]) && exactNumber(d[1])));
    }

    /** {@code call}, the application of {@code chosen} to {@code args}, as a comparison whose sides' types are known
     *  only where its function is used: a comparison the rule reads with a side declared {@code Number}, the abstract
     *  {@code Date}, {@code Any} or a type variable -- a type a parameter's argument fills in. Empty for any other
     *  call. */
    static Optional<com.legend.compiler.spec.typed.TypedRunTimeComparison> atRunTime(TypedSpec call,
            TypedFunction chosen, List<TypedSpec> args) {
        Comparison comparison = chosen.definition() == null || args.size() != 2 ? null : COMPARISONS.get(com.legend.builtin.Comparisons.lites(chosen.id()));
        // (an assert is never kept for its call: its sides are judged when the test runs, by the types they hold)
        if (comparison == null || comparison.kind() == TypedCrossTypeComparison.Kind.ASSERT
                || !filledAtTheCall(args.get(0).info().type()) && !filledAtTheCall(args.get(1).info().type())) {
            return Optional.empty();
        }
        // compared when the query runs where the author declared a side so (Number, the abstract Date, Any); else the
        // sides are a type variable's values, which each call fixes
        return Optional.of(new com.legend.compiler.spec.typed.TypedRunTimeComparison(call, comparison.kind(),
                comparison.operator(), NumberLiterals.written(args.get(0)), NumberLiterals.written(args.get(1)),
                !declaredOpen(args.get(0).info().type()) && !declaredOpen(args.get(1).info().type()), null));
    }

    /** Whether {@code t} is a type its author declared open: any number, any date, anything -- values compared by
     *  the types they hold when the query runs. */
    static boolean declaredOpen(Type t) {
        return t == Type.Primitive.NUMBER || t == Type.Primitive.DATE
                || t instanceof Type.ClassType c && PlatformTypes.isAny(c);
    }

    private static boolean filledAtTheCall(Type t) {
        return t == Type.Primitive.NUMBER || t == Type.Primitive.DATE || t instanceof Type.TypeVar
                || t instanceof Type.ClassType c && PlatformTypes.isAny(c);
    }

    /** Whether one value can be of both classes: one is the other's subtype, or they share a subclass (B3 step 5a's
     *  review, M4, 2026-11-25: a class with two supertypes). */
    private static boolean related(String l, String r, ModelContext ctx) {
        if (ctx.isSubtype(l, r) || ctx.isSubtype(r, l)) {
            return true;
        }
        java.util.Set<String> below = ctx.subtree(r);
        return ctx.subtree(l).stream().anyMatch(below::contains);
    }

    /** {@code t}'s type as the rule reads it, or empty where it is known only when the query runs. */
    public static Optional<Type> of(Type t) {
        return switch (t) {
            case Type.Primitive p -> switch (p) {
                case INTEGER, FLOAT, DECIMAL, STRING, BOOLEAN, BYTE, STRICT_DATE, DATE_TIME, STRICT_TIME -> Optional.of(p);
                case NUMBER, DATE, LATEST_DATE -> Optional.empty();
            };
            case Type.PrecisionDecimal ignored -> Optional.of(Type.Primitive.DECIMAL);
            case Type.EnumType e -> Optional.of(e);
            // the SQL null, in both its spellings (a TDSNull instance and the bare reference's sqlNull() funnel), is
            // a presence test's sentinel, never a value's class: $v != TDSNull asks whether $v is there (step 4,
            // 2026-11-26: strict bodies met the funnel in a function, TdsNullTypingPinTest)
            case Type.ClassType c -> PlatformTypes.isAny(c) || PlatformTypes.isNil(c) || PlatformTypes.isTdsNull(c)
                    || PlatformTypes.isSqlNull(c) || PlatformTypes.isEnumClass(c) ? Optional.empty() : Optional.of(c);
            case Type.TypeVar ignored -> Optional.empty();
            case Type.GenericType ignored -> Optional.empty();
            case Type.FunctionType ignored -> Optional.empty();
            case Type.RelationType ignored -> Optional.empty();
            case Type.SchemaAlgebra ignored -> Optional.empty();
        };
    }
}
