// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import java.util.List;

/**
 * THE COMPARABLE FORM OF EACH KIND (the clean equality; {@code docs/records/edition-homework/step-6b/
 * CLEAN-EQUALITY-DESIGN-2026-11-28.md}): an object of a keyed class its run-time class and its keys, of a keyless
 * class its identity; a Pair the forms of its two values; a list the forms of its elements; a map its entries' forms
 * in one order; a date typed the abstract {@code Date} one text for every holding; any other value itself. Two values
 * are the same where their forms are ({@link EqSame}). Nothing here is told which door asked.
 */
public final class EqForm {

    private EqForm() {
    }

    /** The element a lambda over a list ranges over. */
    static final String ELEMENT = "_eqe";

    /** What a side IS under an upcast its author wrote over it ({@code %2020->cast(@Date)} is the year,
     *  {@code 1->cast(@Any)} the Integer): the value compared, whatever type it was declared. */
    public static TypedSpec held(TypedSpec side) {
        return side instanceof com.legend.compiler.spec.typed.TypedCast up && !up.wire()
                && neverFails(up.source().info().type(), up.target()) ? held(up.source()) : side;
    }

    /** Whether a cast from {@code from} to the abstract {@code to} can never fail: an upcast (any value to Any, a
     *  number to Number, a date to Date), or a source typed only when the query runs (Any), which lite's cast reads
     *  as it is. A cast that CAN fail (a day to Number) is no upcast: it keeps its raise and is never read through
     *  (the second audit's M-7, 2026-11-29: an assert over one passed where the cast raises). */
    private static boolean neverFails(Type from, Type to) {
        if (to instanceof Type.ClassType c && com.legend.compiler.element.type.PlatformTypes.isAny(c)
                || from instanceof Type.ClassType f && com.legend.compiler.element.type.PlatformTypes.isAny(f)) {
            return to instanceof Type.ClassType || to == Type.Primitive.NUMBER || to == Type.Primitive.DATE;
        }
        return to == Type.Primitive.NUMBER && (from instanceof Type.PrecisionDecimal
                        || from instanceof Type.Primitive p && p.isNumeric())
                || to == Type.Primitive.DATE && (from == Type.Primitive.DATE || from == Type.Primitive.STRICT_DATE
                        || from == Type.Primitive.DATE_TIME);
    }

    /** {@code sides}, each what it IS under an upcast its author wrote ({@link #held}): what a test's assert
     *  judges -- the value, whatever type it was declared. */
    public static List<TypedSpec> held(List<TypedSpec> sides) {
        return sides.stream().map(EqForm::held).toList();
    }

    /** THE COMPARABLE FORM OF A DATE TYPED THE ABSTRACT {@code Date}, by how the SQL holds it: one text for every
     *  holding, so two such dates are the same where their forms are. A date written as its text (a year, a
     *  year-month, a day; a date-time to the hour or finer) is the text of its instant where it is one, else the
     *  text itself -- a year is its text and equals no other writing; a day the database holds is the day's text; a
     *  date-time it holds, its instant's. Null where the holding states none of these. */
    static @com.legend.base.Nullable SqlExpr dateForm(SqlExpr value, com.legend.sql.@com.legend.base.Nullable SqlType held) {
        if (held == com.legend.sql.SqlType.Scalar.TEMPORAL_TEXT) {
            return SqlExpr.Call.of(SqlFn.COALESCE, new SqlExpr.Cast(SideEqualities.instantOfTextOrNone(value),
                    com.legend.sql.SqlType.Scalar.VARCHAR, SqlExpr.Reason.OPERATOR), value);
        }
        return held == com.legend.sql.SqlType.Scalar.DATE || held == com.legend.sql.SqlType.Scalar.TIMESTAMP
                ? new SqlExpr.Cast(value, com.legend.sql.SqlType.Scalar.VARCHAR, SqlExpr.Reason.OPERATOR) : null;
    }

    /** {@link #dateForm} of {@code value} by the holding it states; null where it states none of them. */
    static @com.legend.base.Nullable SqlExpr dateFormOf(SqlExpr value) {
        return dateForm(value, stated(value));
    }

    /** {@code side}, a date typed the abstract Date or a list of them, as the list of its forms ({@link #dateForm});
     *  null where its holding states no form. */
    static @com.legend.base.Nullable SqlExpr dateForms(SqlExpr side) {
        com.legend.sql.SqlType held = stated(side);
        if (held instanceof com.legend.sql.SqlType.Array list) {
            String e = ELEMENT + "t";
            SqlExpr form = dateForm(SqlExpr.Column.of(null, e, list.element(), true,
                    com.legend.sql.OutputCol.Origin.DERIVED), list.element());
            return form == null ? null : SqlExpr.Call.of(SqlFn.LIST_TRANSFORM, side, new SqlExpr.Lambda(List.of(e), form));
        }
        SqlExpr form = dateForm(side, held);
        return form == null ? null : PureSql.asList(form, false);
    }

    /** The SQL type {@code e} states for itself; null where it states none. */
    static com.legend.sql.@com.legend.base.Nullable SqlType stated(SqlExpr e) {
        return e.type() instanceof com.legend.sql.TypeFact.Typed t ? t.type() : null;
    }

    /** A list's elements, each as its comparable form; the list itself where its elements are their own form.
     *  {@code listType} is the list's SQL type where the caller knows it (a literal's layout is its expression's,
     *  never a declared class's), else null and the declared type's is asked. */
    static SqlExpr forms(SqlExpr list, com.legend.sql.@com.legend.base.Nullable SqlType listType,
            Type element,
            java.util.function.Function<Type, com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys> keysOf,
            java.util.function.Function<Type, com.legend.sql.SqlType> sqlTypeOf, int depth) {
        if (!hasOwnForm(element)) {
            return list;
        }
        if (listType == null && stated(list) == null && list instanceof SqlExpr.ArrayLit written) {
            // a written list that states no one layout (two elements state two: a Decimal at two scales): each
            // element's form by its own. Any other list's form is written ONCE, in the list's function (lean SQL:
            // unrolled, each element's literal was written three and four times -- measured 2026-11-29)
            return new SqlExpr.ArrayLit(written.elements().stream().map(e -> form(e, stated(e), element, keysOf,
                    sqlTypeOf, depth)).toList());
        }
        String name = ELEMENT + depth;
        com.legend.sql.SqlType own = listType instanceof com.legend.sql.SqlType.Array a ? a.element()
                : stated(list) instanceof com.legend.sql.SqlType.Array a ? a.element() : sqlTypeOf.apply(element);
        SqlExpr each = SqlExpr.Column.of(null, name, own, true, com.legend.sql.OutputCol.Origin.DERIVED);
        return SqlExpr.Call.of(SqlFn.LIST_TRANSFORM, list, new SqlExpr.Lambda(List.of(name),
                form(each, own, element, keysOf, sqlTypeOf, depth + 1)));
    }

    /** Whether a value of type {@code t} is compared by a form of its own, never by the database's comparison of
     *  the value as it is held: an object, a map, or a Pair, a list or a map that holds one. */
    static boolean hasOwnForm(Type t) {
        return anObject(t) || com.legend.compiler.element.type.PlatformTypes.isMapCarrier(t)
                || (com.legend.compiler.element.type.PlatformTypes.isPairCarrier(t)
                        || com.legend.compiler.element.type.PlatformTypes.isListCarrier(t))
                && t instanceof Type.GenericType holder && holder.arguments().stream().anyMatch(EqForm::hasOwnForm);
    }

    /** Whether {@code side} is typed a container: a Pair, a List or a map (one, or a list of them). */
    public static boolean aContainer(TypedSpec side) {
        Type t = side.info().type();
        return com.legend.compiler.element.type.PlatformTypes.isPairCarrier(t)
                || com.legend.compiler.element.type.PlatformTypes.isListCarrier(t)
                || com.legend.compiler.element.type.PlatformTypes.isMapCarrier(t);
    }

    /** Whether {@code side} is compared by its form: a container, or an object. */
    public static boolean comparedByForm(TypedSpec side) {
        return aContainer(side) || anObject(side.info().type());
    }

    /** Whether {@code side} is typed a class of objects (one, or a list of them). */
    public static boolean anObject(TypedSpec side) {
        return anObject(side.info().type());
    }

    /** Whether {@code t} is a class of objects: a user's class, never a table's type. */
    static boolean anObject(Type t) {
        return InstanceEquality.userClass(t) && !Type.isRelation(t);
    }

    /** Whether a list function over {@code side} needs the forms: its elements have a form of their own, or are
     *  objects, or are Lists (a written list of Lists is no list of their elements). Any other container is compared by the
     *  database as it is held, by the function's own rule. */
    static boolean needsForms(TypedSpec side) {
        return containerWithAForm(side) || anObject(side.info().type())
                || com.legend.compiler.element.type.PlatformTypes.isListCarrier(side.info().type());
    }

    /** Whether {@code side} is a container compared by its form ({@link #hasOwnForm}): not an object itself. */
    public static boolean containerWithAForm(TypedSpec side) {
        Type t = side.info().type();
        return hasOwnForm(t) && !InstanceEquality.userClass(t) && !Type.isRelation(t);
    }

    /** Whether {@code side} is a container (a Pair, a list, a map) that holds an object at some depth: a value no
     *  typed rows carry, so a test's assert over it is the comparison it means. */
    public static boolean containerHoldingAnObject(TypedSpec side) {
        Type t = side.info().type();
        return !InstanceEquality.userClass(t) && !Type.isRelation(t) && holdsAUserClass(t);
    }

    /** Whether either side is a container holding an object ({@link #containerHoldingAnObject}). */
    public static boolean eitherHoldsAnObject(TypedSpec one, TypedSpec other) {
        return containerHoldingAnObject(one) || containerHoldingAnObject(other);
    }

    static boolean holdsAUserClass(Type t) {
        return anObject(t) || t instanceof Type.GenericType holder
                && (com.legend.compiler.element.type.PlatformTypes.isPairCarrier(t)
                        || com.legend.compiler.element.type.PlatformTypes.isListCarrier(t)
                        || com.legend.compiler.element.type.PlatformTypes.isMapCarrier(t))
                && holder.arguments().stream().anyMatch(EqForm::holdsAUserClass);
    }

    /** Whether the text of {@code t}'s form says what each value it holds IS: an object's does (its class and its
     *  keys, each key by its value); a List's or a map's only where everything it holds, at every depth, does. A
     *  plain value's print says no type (the String {@code '1'} and the Integer {@code 1} print alike). */
    private static boolean printsWhatItHolds(Type t) {
        return anObject(t) || t instanceof Type.GenericType holder
                && (com.legend.compiler.element.type.PlatformTypes.isListCarrier(t)
                        || com.legend.compiler.element.type.PlatformTypes.isMapCarrier(t))
                && holder.arguments().stream().allMatch(EqForm::printsWhatItHolds);
    }

    /** {@link #form} as ONE TEXT, for a value held among values of other kinds (a mixed list's element): a Pair by
     *  the text of its two values as its keys' text writes them (a Decimal by its number, whatever scale it was
     *  written at), any other form's own text. */
    static SqlExpr formText(SqlExpr value, Type t,
            java.util.function.Function<Type, com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys> keysOf,
            java.util.function.Function<Type, com.legend.sql.SqlType> sqlTypeOf) {
        com.legend.compiler.element.EqualityKeys keys = com.legend.compiler.element.type.PlatformTypes.isPairCarrier(t)
                ? keysOf.apply(t) : null;
        com.legend.sql.SqlType layout = stated(value);
        SqlExpr text = keys == null || layout == null ? null
                : CanonicalRenderSql.instanceEqualityCanon(value, keys, keys.classFqn(), layout);
        if (text == null && !printsWhatItHolds(t)) {
            // (the second audit's M-3, 2026-11-29: the database's print of a List of plain values drops their
            // types and keeps a Decimal's scale -- [list(['1']), 'x'] == [list([1]), 'x'] answered true)
            throw new com.legend.error.NotImplementedException("a List or a map of plain values held among values of"
                    + " other kinds (a mixed list's element) has no comparable text yet: the database's print of it"
                    + " says neither what type each value is nor a Decimal by its number");
        }
        return new SqlExpr.Cast(text != null ? text : form(value, t, keysOf, sqlTypeOf),
                com.legend.sql.SqlType.Scalar.VARCHAR, SqlExpr.Reason.OPERATOR);
    }

    /** THE COMPARABLE FORM of a value of type {@code t} (the design's table): an object of a keyed class its
     *  run-time class and its keys, of a keyless class its identity; a Pair the forms of its two values; a list the
     *  forms of its elements; a map its entries' forms in one order; any other value itself. Two values are the
     *  same where their forms are. */
    static SqlExpr form(SqlExpr value, Type t,
            java.util.function.Function<Type, com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys> keysOf,
            java.util.function.Function<Type, com.legend.sql.SqlType> sqlTypeOf) {
        return form(value, stated(value), t, keysOf, sqlTypeOf, 1);
    }

    static SqlExpr form(SqlExpr value, com.legend.sql.@com.legend.base.Nullable SqlType own, Type t,
            java.util.function.Function<Type, com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys> keysOf,
            java.util.function.Function<Type, com.legend.sql.SqlType> sqlTypeOf, int depth) {
        if (!hasOwnForm(t)) {
            return value;
        }
        if (com.legend.compiler.element.type.PlatformTypes.isPairCarrier(t) && t instanceof Type.GenericType pair) {
            List<SqlExpr.StructLit.Field> fields = new java.util.ArrayList<>(2);
            for (int i = 0; i < 2; i++) {
                String field = i == 0 ? "first" : "second";
                com.legend.sql.SqlType fieldType = own instanceof com.legend.sql.SqlType.Struct st ? st.fields().stream()
                        .filter(f -> f.name().equals(field)).map(com.legend.sql.SqlType.Struct.Field::type).findFirst()
                        .orElse(null) : null;
                fields.add(new SqlExpr.StructLit.Field(field, form(new SqlExpr.StructGet(value, field), fieldType,
                        pair.arguments().get(i), keysOf, sqlTypeOf, depth)));
            }
            return new SqlExpr.StructLit(fields);
        }
        if (com.legend.compiler.element.type.PlatformTypes.isListCarrier(t) && t instanceof Type.GenericType list) {
            return forms(value, own, list.arguments().get(0), keysOf, sqlTypeOf, depth);
        }
        if (com.legend.compiler.element.type.PlatformTypes.isMapCarrier(t) && t instanceof Type.GenericType map) {
            com.legend.sql.SqlType.Map layout = own instanceof com.legend.sql.SqlType.Map m ? m : null;
            return SqlExpr.Call.of(SqlFn.LIST_SORT, SqlExpr.Call.of(SqlFn.LIST_ZIP,
                    forms(SqlExpr.Call.of(SqlFn.MAP_KEYS, value), layout == null ? null
                            : new com.legend.sql.SqlType.Array(layout.key()), map.arguments().get(0), keysOf, sqlTypeOf,
                            depth),
                    forms(SqlExpr.Call.of(SqlFn.MAP_VALUES, value), layout == null ? null
                            : new com.legend.sql.SqlType.Array(layout.value()), map.arguments().get(1), keysOf,
                            sqlTypeOf, depth)));
        }
        if (own == com.legend.sql.SqlType.Scalar.VARCHAR) {
            return value;   // (an instance carried as its document's text, an element by its path: compared by it)
        }
        com.legend.compiler.element.EqualityKeys keys = keysOf.apply(t);
        // (a key declared Variant: comparing two such objects compares their Variants, register S401, refused by name)
        com.legend.compiler.spec.typed.VariantEquality.refuseVariantKeys(keys);
        if (keys == null) {
            return CanonicalRenderSql.trackedId(value);
        }
        // the keys' text, which carries the class the object IS (CanonicalRenderSql.classItIs): an object declared
        // its parent's class is the same as itself declared its own (the audit of 2026-11-29, H2)
        SqlExpr text = CanonicalRenderSql.instanceEqualityCanon(value, keys, keys.classFqn(),
                own != null ? own : sqlTypeOf.apply(t));
        if (text == null) {
            throw new com.legend.error.NotImplementedException("equal over objects whose key has no canonical form"
                    + " here");
        }
        return new SqlExpr.Cast(text, com.legend.sql.SqlType.Scalar.VARCHAR, SqlExpr.Reason.OPERATOR);
    }

    /** Whether {@code side} is ONE map (at most one value, typed a map): what is compared as the value it is. A
     *  list of maps is a list. */
    public static boolean oneMap(TypedSpec side) {
        return com.legend.compiler.element.type.PlatformTypes.isMapCarrier(side.info().type())
                && side.info().multiplicity() instanceof com.legend.compiler.element.type.Multiplicity.Bounded b
                && b.upper() != null && b.upper() <= 1;
    }
}
