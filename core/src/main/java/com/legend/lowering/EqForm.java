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
    static final String ELEMENT = "_q";

    /** What a side IS under an upcast its author wrote over it ({@code %2020->cast(@Date)} is the year,
     *  {@code 1->cast(@Any)} the Integer): the value compared, whatever type it was declared. */
    public static TypedSpec held(TypedSpec side) {
        return side instanceof com.legend.compiler.spec.typed.TypedCast up && !up.wire()
                && com.legend.compiler.element.type.EqualityFacts.castNeverFails(up.source().info().type(), up.target())
                ? held(up.source()) : side;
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

    /** {@code n}, an equality of TWO SINGLE DATES BOUND FOR AN ASSERT (each a column of its side's bound rows), one
     *  at least typed the abstract Date and both carried as their written texts: the same where their forms are
     *  ({@link #dateForm}: the instant's text where the text is one) -- bound, '...T10:00:00.5' and
     *  '...T10:00:00.500' were compared as the texts they are (core's
     *  AssertBarTest.aDateTimeIsComparedAtEveryDigitItCarries, 2026-11-29). Null for any other two: above all a
     *  product's own {@code ==} of two such dates, which is lowered as it was (the audit of phase 0, H3: taken here
     *  too, it raised on H2, which folds the form's cast over a written constant, and moved a product answer). */
    static @com.legend.base.Nullable SqlExpr sameBoundDates(com.legend.compiler.spec.typed.TypedNativeCall n,
            List<SqlExpr> sides) {
        if (!(sides.get(0) instanceof SqlExpr.Column) || !(sides.get(1) instanceof SqlExpr.Column)
                || stated(sides.get(0)) != com.legend.sql.SqlType.Scalar.TEMPORAL_TEXT
                || stated(sides.get(1)) != com.legend.sql.SqlType.Scalar.TEMPORAL_TEXT
                || !Equalities.datesReadByTheirForms(n.args().get(0).info().type(), n.args().get(1).info().type())) {
            return null;
        }
        SqlExpr l = dateFormOf(sides.get(0));
        SqlExpr r = dateFormOf(sides.get(1));
        return l == null || r == null ? null : SqlExpr.Call.of(SqlFn.EQUAL, l, r);
    }

    /** Whether {@code list} and {@code value} state ONE typed holding of a date: a list of the database's days
     *  beside a day, or of its instants beside an instant. The database's own comparison of the two IS the
     *  comparison of their forms there, so no form is written (typed wherever the database can: a Cypher list of
     *  dates searched for a date was cast to texts, element by element, measured 2026-11-29). */
    static boolean heldAlike(SqlExpr list, SqlExpr value) {
        com.legend.sql.SqlType held = stated(value);
        return (held == com.legend.sql.SqlType.Scalar.DATE || held == com.legend.sql.SqlType.Scalar.TIMESTAMP)
                && stated(list) instanceof com.legend.sql.SqlType.Array of && of.element() == held;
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
        com.legend.sql.SqlType one = null;
        if (list instanceof SqlExpr.ArrayLit written && !written.elements().isEmpty()) {
            // A WRITTEN LIST. Where it states no one layout and its elements state two (a Decimal at two scales):
            // each element's form by its own. Where every element's form is itself a written value (an object with
            // no key is its identity, written with it): the list of those, no function over the list. Any other
            // list of one layout has its form written ONCE, in the list's function (lean SQL: unrolled, each
            // element's literal was written three and four times -- measured 2026-11-29)
            List<com.legend.sql.SqlType> layouts = written.elements().stream().map(EqForm::stated).distinct().toList();
            boolean unstated = listType == null && stated(list) == null;
            boolean two = unstated && (layouts.size() != 1 || layouts.get(0) == null);
            if (two || anObject(element) && keysOf.apply(element) == null) {
                List<SqlExpr> each = written.elements().stream().map(e -> form(e, stated(e), element, keysOf,
                        sqlTypeOf, depth)).toList();
                if (two || each.stream().allMatch(f -> f instanceof SqlExpr.StringLit)) {
                    return new SqlExpr.ArrayLit(each);
                }
            }
            one = unstated ? layouts.get(0) : null;
        }
        String name = ELEMENT + depth;
        com.legend.sql.SqlType own = one != null ? one : listType instanceof com.legend.sql.SqlType.Array a ? a.element()
                : stated(list) instanceof com.legend.sql.SqlType.Array a ? a.element() : sqlTypeOf.apply(element);
        SqlExpr each = SqlExpr.Column.of(null, name, own, true, com.legend.sql.OutputCol.Origin.DERIVED);
        return SqlExpr.Call.of(SqlFn.LIST_TRANSFORM, list, new SqlExpr.Lambda(List.of(name),
                elementForm(list, each, own, element, keysOf, sqlTypeOf, depth + 1)));
    }

    /** THE IDENTITY AN OBJECT IS COMPARED BY ({@link CanonicalRenderSql#trackedId}: an object that carries none
     *  raises by name where it is read). A WRITTEN object's is written with it, so it is read where it stands with
     *  nothing to guard (lean SQL, 2026-11-29); an object that carries none is written with a NULL there, and keeps
     *  the guard. Only where two objects are compared: a statement that prints an identity is as it was. */
    static SqlExpr identity(SqlExpr object) {
        return SqlExpr.StructGet.of(object, com.legend.compiler.element.ClassLayouts.SYNTHETIC_ID)
                instanceof SqlExpr.StringLit written ? written : CanonicalRenderSql.trackedId(object);
    }

    /** The form of {@code each}, an element of {@code list} read where a function over the list stands. A list
     *  whose objects are all WRITTEN as one class -- a written list's, or a function's that writes each: the class
     *  each IS is that class, a fact of the written tokens, so its name is written where the element's own would
     *  be read (lean SQL, 2026-11-29). */
    static SqlExpr elementForm(SqlExpr list, SqlExpr each, com.legend.sql.@com.legend.base.Nullable SqlType own,
            Type element,
            java.util.function.Function<Type, com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys> keysOf,
            java.util.function.Function<Type, com.legend.sql.SqlType> sqlTypeOf, int depth) {
        SqlExpr form = form(each, own, element, keysOf, sqlTypeOf, depth);
        String written = oneWrittenClass(list);
        return written == null ? form : with(form, SqlExpr.StructGet.of(each,
                com.legend.compiler.element.ClassLayouts.SYNTHETIC_TYPE), new SqlExpr.StringLit(written));
    }

    /** The class every object of {@code list} is written as, where they are all written as one; else null. */
    private static @com.legend.base.Nullable String oneWrittenClass(SqlExpr list) {
        List<SqlExpr> objects = list instanceof SqlExpr.ArrayLit written ? written.elements()
                : list instanceof SqlExpr.Call made && made.fn() == SqlFn.LIST_TRANSFORM && made.args().size() == 2
                        && made.args().get(1) instanceof SqlExpr.Lambda writes ? List.of(writes.body()) : List.of();
        String one = null;
        for (SqlExpr e : objects) {
            String its = e instanceof SqlExpr.StructLit object ? object.fields().stream()
                    .filter(f -> com.legend.compiler.element.ClassLayouts.SYNTHETIC_TYPE.equals(f.name())
                            && f.value() instanceof SqlExpr.StringLit)
                    .map(f -> ((SqlExpr.StringLit) f.value()).value()).findFirst().orElse(null) : null;
            if (its == null || one != null && !one.equals(its)) {
                return null;
            }
            one = its;
        }
        return one;
    }

    /** {@code e} with every {@code what} in it replaced by {@code by}. */
    private static SqlExpr with(SqlExpr e, SqlExpr what, SqlExpr by) {
        return e.equals(what) ? by : e.mapChildren(c -> with(c, what, by));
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
        Type t = com.legend.compiler.element.type.Type.withoutDatePrecision(side.info().type());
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
        Type t = com.legend.compiler.element.type.Type.withoutDatePrecision(side.info().type());
        return hasOwnForm(t) && !InstanceEquality.userClass(t) && !Type.isRelation(t);
    }

    /** Whether {@code side} is a container (a Pair, a list, a map) that holds an object at some depth: a value no
     *  typed rows carry, so a test's assert over it is the comparison it means. */
    public static boolean containerHoldingAnObject(TypedSpec side) {
        Type t = com.legend.compiler.element.type.Type.withoutDatePrecision(side.info().type());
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

    /** THE COMPARABLE FORM of a value of type {@code t} (the design's table): an object of a keyed class its
     *  run-time class and its keys, of a keyless class its identity; a Pair the forms of its two values; a list the
     *  forms of its elements; a map its entries' forms in one order; any other value itself. Two values are the
     *  same where their forms are. */
    static SqlExpr form(SqlExpr value, Type t,
            java.util.function.Function<Type, com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys> keysOf,
            java.util.function.Function<Type, com.legend.sql.SqlType> sqlTypeOf) {
        SqlExpr form = form(value, stated(value), t, keysOf, sqlTypeOf, 1);
        // (a WRITTEN object: each property its form reads is the value written for it, read where it is written
        // -- the object's literal was written once for each read, three and four times; lean SQL, 2026-11-29)
        return value instanceof SqlExpr.StructLit ? readWhereWritten(form, value) : form;
    }

    private static SqlExpr readWhereWritten(SqlExpr e, SqlExpr object) {
        return e instanceof SqlExpr.StructGet read && read.source().equals(object)
                ? SqlExpr.StructGet.of(object, read.field()) : e.mapChildren(c -> readWhereWritten(c, object));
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
            return identity(value);
        }
        // the keys' text, which carries the class the object IS (CanonicalRenderSql.classItIs): an object declared
        // its parent's class is the same as itself declared its own (the audit of 2026-11-29, H2)
        SqlExpr text = CanonicalRenderSql.instanceEqualityCanon(value, keys, keys.classFqn(),
                own != null ? own : sqlTypeOf.apply(t));
        if (text == null) {
            throw new NoForm();
        }
        return new SqlExpr.Cast(text, com.legend.sql.SqlType.Scalar.VARCHAR, SqlExpr.Reason.OPERATOR);
    }

    /** An object whose key has no canonical text (a key its layout does not hold, a leaf of no kind): a refusal by
     *  name, unless the rule that asked answers as it did before the forms stood ({@code Lowerer.comparedByForms}). */
    static final class NoForm extends com.legend.error.NotImplementedException {
        NoForm() {
            super("equal over objects whose key has no canonical form here");
        }
    }

    /** Whether {@code side} is ONE map (at most one value, typed a map): what is compared as the value it is. A
     *  list of maps is a list. */
    public static boolean oneMap(TypedSpec side) {
        return com.legend.compiler.element.type.PlatformTypes.isMapCarrier(side.info().type())
                && side.info().multiplicity() instanceof com.legend.compiler.element.type.Multiplicity.Bounded b
                && b.upper() != null && b.upper() <= 1;
    }

    /** THE FORMS A LIST OF DATES IS COMPARED BY where the database's own comparison of its holding is not the rule:
     *  dates carried as their written texts (a date built to the hour beside one built to the minute are one
     *  instant and two texts), each as {@link #dateForm} reads it -- what {@code ==}, {@code contains} and
     *  {@code in} compare two such by. Null for any other list: days and date-times the database holds are compared
     *  by the database, which is the rule there. Until 2026-11-29 removeDuplicates, distinct and isDistinct compared
     *  the texts. */
    static @com.legend.base.Nullable SqlExpr formsOfDates(TypedSpec list, SqlExpr values) {
        Type t = com.legend.compiler.element.type.Type.withoutDatePrecision(list.info().type());
        return (t == Type.Primitive.DATE || t == Type.Primitive.DATE_TIME)
                && stated(values) instanceof com.legend.sql.SqlType.Array held
                && held.element() == com.legend.sql.SqlType.Scalar.TEMPORAL_TEXT ? dateForms(values) : null;
    }

    /** The elements of {@code values} that are the FIRST of their value there, in the order they stand: by
     *  {@code forms} (one for each element, in order) where the elements have a form of their own, by the elements
     *  themselves where {@code forms} is null (the database's comparison is the rule). */
    static SqlExpr firstOfEach(SqlExpr values, @com.legend.base.Nullable SqlExpr forms) {
        SqlExpr at = SqlExpr.Column.derived(null, "_ddi");
        return SqlExpr.Call.of(SqlFn.LIST_FILTER, values, new SqlExpr.Lambda(List.of("_ddx", "_ddi"),
                SqlExpr.Call.of(SqlFn.EQUAL, SqlExpr.Call.of(SqlFn.LIST_POSITION, forms == null ? values : forms,
                        forms == null ? SqlExpr.Column.derived(null, "_ddx") : SqlExpr.Call.of(SqlFn.LIST_GET, forms, at)),
                        at)));
    }
}
