// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.compiler.element.ClassLayouts;
import com.legend.compiler.element.EqualityKeys;
import com.legend.compiler.element.type.Multiplicity;
import com.legend.compiler.element.type.PlatformTypes;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import com.legend.sql.SqlType;

import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * F13c — the in-SQL INSTANCE-EQUALITY arm family: ONE owner of the
 * equality relation — the same canonical renders the verdict layer
 * byte-judges with ({@link CanonicalRenderSql}). D91 armed the KEYED
 * half on every lane ({@code <<equality.Key>>} governs equal()
 * wherever it lowers); the IDENTITY half (eq, keyless equal, the
 * static cross-class fold) still needs the minted {@code __id} and
 * stays verdict-lane-gated.
 *
 * <ul>
 *   <li>{@code eq(a,b)} is IDENTITY — {@code a.__id = b.__id} — with NO
 *       static classifier fold: a supertype-stamped alias of the same
 *       instance still compares TRUE (ids are unique per construction
 *       site, so cross-class ids can never collide).</li>
 *   <li>{@code equal(a,b)}/{@code ==} compares canonical renders (keyed
 *       classes their key tree, keyless their identity); a static
 *       classifier mismatch folds FALSE (the engine's exact-classifier
 *       rule — the witnessed shapes are static-exact).</li>
 *   <li>{@code contains}/{@code in} is {@code equal()} per element
 *       (contains.pure) — membership over canon texts, never the raw
 *       structs (which carry the identity field in this lane).</li>
 * </ul>
 *
 * <p>Null returns = unclaimed shape (no identity field in the layout,
 * unclaimable key tree) — the caller keeps the generic rule. The claim
 * gates are TYPE-ONLY and never lower.
 */
final class InstanceEquality {

    private InstanceEquality() {
    }

    private static final String REMOVE_DUPLICATES = "meta::pure::functions::collection::removeDuplicates";
    private static final String DISTINCT = "meta::pure::functions::collection::distinct";
    private static final String IS_DISTINCT = "meta::pure::functions::collection::isDistinct";
    private static final String INDEX_OF = "meta::pure::functions::collection::indexOf";
    private static final String EQUAL = "meta::pure::functions::boolean::equal";

    /** Type-only claim gate over the owned natives: every operation built on equal() over objects
     *  (docs/OBJECT_IDENTITY_2026_10_20.md §3.3; the engine's distinct, isDistinct and union are removeDuplicates'). */
    static boolean claims(TypedNativeCall n) {
        String callee = com.legend.builtin.Comparisons.name(n.callee().qualifiedName());
        if (n.args().size() == 1 && (REMOVE_DUPLICATES.equals(callee) || DISTINCT.equals(callee)
                || IS_DISTINCT.equals(callee))) {
            // each element whose equal() value is new: a keyed class's keys, a keyless class's identity
            return isMany(n.args().get(0)) && classInstanceFqn(n.args().get(0).info().type()) != null;
        }
        if (n.args().size() != 2) {
            return false;
        }
        return switch (callee) {
            // equal over collections: the same size, each pair equal(), in order
            case EQUAL -> instanceFqn(n.args().get(0)) != null && instanceFqn(n.args().get(1)) != null
                    || (isMany(n.args().get(0)) || isMany(n.args().get(1)))
                            && classInstanceFqn(n.args().get(0).info().type()) != null
                            && classInstanceFqn(n.args().get(1).info().type()) != null;
            case "meta::pure::functions::boolean::eq" ->
                    instanceFqn(n.args().get(0)) != null
                            && instanceFqn(n.args().get(1)) != null;
            case INDEX_OF -> isMany(n.args().get(0)) && instanceFqn(n.args().get(1)) != null
                    && classInstanceFqn(n.args().get(0).info().type()) != null;
            case "meta::pure::functions::collection::contains" ->
                    instanceFqn(n.args().get(1)) != null
                            && classInstanceFqn(
                                    n.args().get(0).info().type()) != null;
            case "meta::pure::functions::collection::in" ->
                    instanceFqn(n.args().get(0)) != null
                            && classInstanceFqn(
                                    n.args().get(1).info().type()) != null;
            default -> false;
        };
    }

    /** The claimed lowering, or null for an unclaimable shape. */
    static @com.legend.base.Nullable SqlExpr lower(TypedNativeCall n,
            Function<Type, com.legend.compiler.element
                    .@com.legend.base.Nullable EqualityKeys> keysOfModel,
            Function<Type, SqlType> sqlTypeOf,
            Function<TypedSpec, SqlExpr> scalar,
            Supplier<String> freshVar) {
        // a key declared Variant: comparing two such objects compares their Variants (register S401), refused by name
        Function<Type, com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys> keysOf = t -> {
            com.legend.compiler.element.EqualityKeys k = keysOfModel.apply(t);
            com.legend.compiler.spec.typed.VariantEquality.refuseVariantKeys(k);
            return k;
        };
        String callee = com.legend.builtin.Comparisons.name(n.callee().qualifiedName());
        if (EQUAL.equals(callee) && (instanceFqn(n.args().get(0)) == null || instanceFqn(n.args().get(1)) == null)) {
            return collectionsEqual(n, keysOf, sqlTypeOf, scalar, freshVar);
        }
        return switch (callee) {
            case REMOVE_DUPLICATES, DISTINCT -> removeDuplicates(n, keysOf, sqlTypeOf, scalar, freshVar);
            case IS_DISTINCT -> isDistinct(n, keysOf, sqlTypeOf, scalar, freshVar);
            case INDEX_OF -> indexOf(n, keysOf, sqlTypeOf, scalar, freshVar);
            case "meta::pure::functions::boolean::eq",
                    EQUAL ->
                    equality(n, "meta::pure::functions::boolean::eq"
                            .equals(callee), keysOf, sqlTypeOf, scalar);
            default -> contains(n,
                    "meta::pure::functions::collection::contains"
                            .equals(callee),
                    keysOf, sqlTypeOf, scalar, freshVar);
        };
    }

    private static @com.legend.base.Nullable SqlExpr equality(TypedNativeCall n,
            boolean isEq,
            Function<Type, com.legend.compiler.element
                    .@com.legend.base.Nullable EqualityKeys> keysOf,
            Function<Type, SqlType> sqlTypeOf,
            Function<TypedSpec, SqlExpr> scalar) {
        TypedSpec l = n.args().get(0);
        TypedSpec r = n.args().get(1);
        String lf = Objects.requireNonNull(instanceFqn(l));
        String rf = Objects.requireNonNull(instanceFqn(r));
        SqlType lt = sqlTypeOf.apply(l.info().type());
        SqlType rt = sqlTypeOf.apply(r.info().type());
        if (isEq) {
            // eq = INSTANCE IDENTITY — needs the minted __id, which
            // rides only the verdict/identity lane; the value lane's
            // plain layouts stay on the generic rule (named residue,
            // census §5)
            if (!hasIdentityField(lt) || !hasIdentityField(rt)) {
                return null;
            }
            return SqlExpr.Call.of(SqlFn.EQUAL,
                    CanonicalRenderSql.trackedId(scalar.apply(l)),
                    CanonicalRenderSql.trackedId(scalar.apply(r)));
        }
        if (!lf.equals(rf)) {
            // the engine's exact-classifier FALSE fold — witnessed
            // static-exact on the identity lane only; on the value
            // lane a supertype-stamped alias could still be the same
            // runtime class, so the shape stays unclaimed there
            return hasIdentityField(lt) && hasIdentityField(rt)
                    ? new SqlExpr.BoolLit(false) : null;
        }
        EqualityKeys keys = keysOf.apply(l.info().type());
        if (keys == null
                && (!hasIdentityField(lt) || !hasIdentityField(rt))) {
            // keyless equal = identity (needs __id) — value-lane
            // keyless shapes keep the generic rule (D91 residue)
            return null;
        }
        SqlExpr la = scalar.apply(l);
        SqlExpr ra = scalar.apply(r);
        if (lt instanceof SqlType.Struct ls && rt instanceof SqlType.Struct rs) {
            // by their typed leaves, as a comparison of two whole sides reads them: the class each actually is, then
            // its keys by value or its identity (the edition program's step 6); a leaf with no typed reading (a
            // to-many key) keeps the text of the keys below
            SqlExpr typed = SideEqualities.sameInstance(la, ls, ra, rs, keys);
            if (typed != null) {
                return typed;
            }
        }
        SqlExpr ca = CanonicalRenderSql.instanceEqualityCanon(
                la, keys, lf, lt);
        SqlExpr cb = CanonicalRenderSql.instanceEqualityCanon(
                ra, keys, rf, rt);
        if (ca == null || cb == null) {
            return null;
        }
        return SqlExpr.Call.of(SqlFn.EQUAL,
                new SqlExpr.Cast(ca, SqlType.Scalar.VARCHAR, SqlExpr.Reason.OPERATOR),
                new SqlExpr.Cast(cb, SqlType.Scalar.VARCHAR, SqlExpr.Reason.OPERATOR));
    }

    private static @com.legend.base.Nullable SqlExpr contains(TypedNativeCall n,
            boolean isContains,
            Function<Type, com.legend.compiler.element
                    .@com.legend.base.Nullable EqualityKeys> keysOf,
            Function<Type, SqlType> sqlTypeOf,
            Function<TypedSpec, SqlExpr> scalar,
            Supplier<String> freshVar) {
        TypedSpec coll = n.args().get(isContains ? 0 : 1);
        TypedSpec needle = n.args().get(isContains ? 1 : 0);
        String cf = Objects.requireNonNull(
                classInstanceFqn(coll.info().type()));
        String nf = Objects.requireNonNull(instanceFqn(needle));
        SqlType lt = sqlTypeOf.apply(needle.info().type());
        if (!cf.equals(nf)) {
            // engine equal(): classifiers must match — statically FALSE
            // where the shapes are witnessed static-exact (identity
            // lane); unclaimed on the value lane (D91 — see equality())
            return hasIdentityField(lt)
                    ? new SqlExpr.BoolLit(false) : null;
        }
        EqualityKeys keys = keysOf.apply(needle.info().type());
        if (keys == null && !hasIdentityField(lt)) {
            // keyless membership = per-element identity — needs __id
            return null;
        }
        String elemVar = freshVar.get();
        // the element typed as the collection's (a dialect carrying a struct as JSON reads its fields by their types)
        SqlType et = sqlTypeOf.apply(coll.info().type());
        SqlExpr elemCanon = CanonicalRenderSql.instanceEqualityCanon(
                SqlExpr.Column.of(null, elemVar, et, true, com.legend.sql.OutputCol.Origin.DERIVED), keys, cf, et);
        SqlExpr needleCanon = CanonicalRenderSql.instanceEqualityCanon(
                scalar.apply(needle), keys, cf, lt);
        if (elemCanon == null || needleCanon == null) {
            return null;
        }
        SqlExpr collE = PureSql.asList(scalar.apply(coll), isMany(coll));
        SqlExpr mapped = SqlExpr.Call.of(SqlFn.LIST_TRANSFORM, collE,
                new SqlExpr.Lambda(List.of(elemVar),
                        new SqlExpr.Cast(elemCanon, SqlType.Scalar.VARCHAR, SqlExpr.Reason.OPERATOR)));
        return SqlExpr.Call.of(SqlFn.COALESCE,
                new SqlExpr.Membership(
                        new SqlExpr.Cast(needleCanon, SqlType.Scalar.VARCHAR, SqlExpr.Reason.OPERATOR),
                        mapped),
                new SqlExpr.BoolLit(false));
    }

    /** An object's equal() value, as text: a keyed class's key canon, a keyless class's {@code __id}; null where the
     *  struct carries no identity field (a lane whose objects carry none keeps the generic rule). */
    private static @com.legend.base.Nullable Function<SqlExpr, SqlExpr> equalValue(String cf, Type t, SqlType et,
            Function<Type, com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys> keysOf,
            String operation) {
        if (!hasIdentityField(et)) {
            return null;
        }
        EqualityKeys keys = keysOf.apply(t);
        return ref -> {
            if (keys == null) {
                return CanonicalRenderSql.trackedId(ref);
            }
            SqlExpr canon = CanonicalRenderSql.instanceEqualityCanon(ref, keys, cf, et);
            if (canon == null) {
                throw new com.legend.error.NotImplementedException(operation + " over " + cf
                        + ": its key has no canonical form here");
            }
            return new SqlExpr.Cast(canon, SqlType.Scalar.VARCHAR, SqlExpr.Reason.OPERATOR);
        };
    }

    /** The collection's elements' equal() values, in order (a date-time's is its instant: {@code Equalities}' lists
     *  of date-times read through here, step 6B's slice 3, 2026-11-28). */
    static SqlExpr equalValues(SqlExpr xs, SqlType et, Function<SqlExpr, SqlExpr> valueOf,
            Supplier<String> freshVar) {
        String y = freshVar.get();
        return SqlExpr.Call.of(SqlFn.LIST_TRANSFORM, xs, new SqlExpr.Lambda(List.of(y),
                valueOf.apply(SqlExpr.Column.of(null, y, et, true, com.legend.sql.OutputCol.Origin.DERIVED))));
    }

    /** {@code removeDuplicates} (and {@code distinct}, the engine's synonym) over objects: an element is kept where the
     *  first element with its equal() value is itself ({@code removeDuplicatesBy}'s form). */
    private static @com.legend.base.Nullable SqlExpr removeDuplicates(TypedNativeCall n,
            Function<Type, com.legend.compiler.element
                    .@com.legend.base.Nullable EqualityKeys> keysOf,
            Function<Type, SqlType> sqlTypeOf,
            Function<TypedSpec, SqlExpr> scalar,
            Supplier<String> freshVar) {
        TypedSpec coll = n.args().get(0);
        String cf = Objects.requireNonNull(classInstanceFqn(coll.info().type()));
        SqlType et = sqlTypeOf.apply(coll.info().type());
        Function<SqlExpr, SqlExpr> valueOf = equalValue(cf, coll.info().type(), et, keysOf, "removeDuplicates");
        if (valueOf == null) {
            return null;
        }
        String x = freshVar.get();
        String i = freshVar.get();
        SqlExpr xs = PureSql.asList(scalar.apply(coll), true);
        SqlExpr values = equalValues(xs, et, valueOf, freshVar);
        return SqlExpr.Call.of(SqlFn.LIST_FILTER, xs, new SqlExpr.Lambda(List.of(x, i),
                SqlExpr.Call.of(SqlFn.EQUAL, SqlExpr.Call.of(SqlFn.LIST_POSITION, values,
                        valueOf.apply(SqlExpr.Column.of(null, x, et, true, com.legend.sql.OutputCol.Origin.DERIVED))),
                        SqlExpr.Column.derived(null, i))));
    }

    /** {@code isDistinct} over objects: no two elements equal() (the engine's: removeDuplicates' size is the size). */
    private static @com.legend.base.Nullable SqlExpr isDistinct(TypedNativeCall n,
            Function<Type, com.legend.compiler.element
                    .@com.legend.base.Nullable EqualityKeys> keysOf,
            Function<Type, SqlType> sqlTypeOf,
            Function<TypedSpec, SqlExpr> scalar,
            Supplier<String> freshVar) {
        TypedSpec coll = n.args().get(0);
        String cf = Objects.requireNonNull(classInstanceFqn(coll.info().type()));
        SqlType et = sqlTypeOf.apply(coll.info().type());
        Function<SqlExpr, SqlExpr> valueOf = equalValue(cf, coll.info().type(), et, keysOf, "isDistinct");
        if (valueOf == null) {
            return null;
        }
        return SqlExpr.Call.of(SqlFn.ALL_DISTINCT,
                equalValues(PureSql.asList(scalar.apply(coll), true), et, valueOf, freshVar));
    }

    /** {@code indexOf} over objects: the 0-based place of the first element equal() to the value, -1 where none is. */
    private static @com.legend.base.Nullable SqlExpr indexOf(TypedNativeCall n,
            Function<Type, com.legend.compiler.element
                    .@com.legend.base.Nullable EqualityKeys> keysOf,
            Function<Type, SqlType> sqlTypeOf,
            Function<TypedSpec, SqlExpr> scalar,
            Supplier<String> freshVar) {
        TypedSpec coll = n.args().get(0);
        TypedSpec value = n.args().get(1);
        String cf = Objects.requireNonNull(classInstanceFqn(coll.info().type()));
        String vf = Objects.requireNonNull(instanceFqn(value));
        SqlType et = sqlTypeOf.apply(coll.info().type());
        SqlType vt = sqlTypeOf.apply(value.info().type());
        Function<SqlExpr, SqlExpr> valueOf = equalValue(cf, coll.info().type(), et, keysOf, "indexOf");
        Function<SqlExpr, SqlExpr> needleOf = equalValue(vf, value.info().type(), vt, keysOf, "indexOf");
        if (valueOf == null || needleOf == null) {
            return null;
        }
        if (!cf.equals(vf)) {
            // equal(): classifiers must match, so no element is the value
            return new SqlExpr.IntLit(-1);
        }
        return SqlExpr.Call.of(SqlFn.MINUS, SqlExpr.Call.of(SqlFn.COALESCE,
                SqlExpr.Call.of(SqlFn.LIST_POSITION,
                        equalValues(PureSql.asList(scalar.apply(coll), true), et, valueOf, freshVar),
                        needleOf.apply(scalar.apply(value))),
                new SqlExpr.IntLit(0)), new SqlExpr.IntLit(1));
    }

    /** {@code equal} over collections of objects: the same size and each pair equal(), in order (a null operand the
     *  empty collection). */
    private static @com.legend.base.Nullable SqlExpr collectionsEqual(TypedNativeCall n,
            Function<Type, com.legend.compiler.element
                    .@com.legend.base.Nullable EqualityKeys> keysOf,
            Function<Type, SqlType> sqlTypeOf,
            Function<TypedSpec, SqlExpr> scalar,
            Supplier<String> freshVar) {
        TypedSpec l = n.args().get(0);
        TypedSpec r = n.args().get(1);
        String lf = Objects.requireNonNull(classInstanceFqn(l.info().type()));
        String rf = Objects.requireNonNull(classInstanceFqn(r.info().type()));
        SqlType lt = sqlTypeOf.apply(l.info().type());
        SqlType rt = sqlTypeOf.apply(r.info().type());
        Function<SqlExpr, SqlExpr> lv = equalValue(lf, l.info().type(), lt, keysOf, "equal");
        Function<SqlExpr, SqlExpr> rv = equalValue(rf, r.info().type(), rt, keysOf, "equal");
        if (lv != null && rv != null && !lf.equals(rf)) {
            // two classes with the same keys (a child under its parent's type against a parent): each element by the
            // class it IS, then the keys read by ONE class's, so two elements are the same only where their run-time
            // classes and their keys are (EqFunctions.byItsClass; the clean equality, 2026-11-28)
            EqualityKeys lk = keysOf.apply(l.info().type());
            EqualityKeys rk = keysOf.apply(r.info().type());
            if (lk == null || rk == null || !lk.keys().equals(rk.keys())) {
                return null;
            }
            lv = ref -> EqFunctions.byItsClass(ref, CanonicalRenderSql.instanceEqualityCanon(ref, lk, lf, lt));
            rv = ref -> EqFunctions.byItsClass(ref, CanonicalRenderSql.instanceEqualityCanon(ref, lk, lf, rt));
        }
        if (lv == null || rv == null) {
            return null;
        }
        SqlExpr empty = new SqlExpr.Cast(CanonicalRenderSql.emptyArray(), new SqlType.Array(SqlType.Scalar.VARCHAR), SqlExpr.Reason.OPERATOR);
        return SqlExpr.Call.of(SqlFn.EQUAL,
                SqlExpr.Call.of(SqlFn.COALESCE, equalValues(PureSql.asList(scalar.apply(l), isMany(l)), lt, lv,
                        freshVar), empty),
                SqlExpr.Call.of(SqlFn.COALESCE, equalValues(PureSql.asList(scalar.apply(r), isMany(r)), rt, rv,
                        freshVar), empty));
    }

    private static boolean hasIdentityField(SqlType t) {
        return t instanceof SqlType.Struct st && st.fields().stream()
                .anyMatch(f -> ClassLayouts.SYNTHETIC_ID.equals(f.name()));
    }

    private static boolean isMany(TypedSpec s) {
        return s.info().multiplicity() instanceof Multiplicity.Bounded b
                ? b.isMany()
                : true;
    }

    /** The MODEL-class fqn of a [1]-multiplicity instance operand, or
     * null (platform carriers, Any/variant/Nil, collections). */
    private static @com.legend.base.Nullable String instanceFqn(TypedSpec s) {
        if (!(s.info().multiplicity() instanceof Multiplicity.Bounded b)
                || b.lower() != 1 || b.upper() == null || b.upper() != 1) {
            return null;
        }
        return classInstanceFqn(s.info().type());
    }

    /** The MODEL-class fqn of an instance TYPE (any multiplicity), or
     * null (platform carriers, relations and TDSs, Any/variant/Nil, and a
     * type value: a model element, which travels as its path and compares
     * by it, docs/PLAN_PATH_PROGRAM_2026_10_17.md §9). */
    private static @com.legend.base.Nullable String classInstanceFqn(Type t) {
        String fqn = EqualityKeys.fqnOf(t);
        if (fqn != null && PlatformTypes.isTypeClassifier(fqn)) {
            return null;
        }
        if (PlatformTypes.isPairCarrier(t) || PlatformTypes.isListCarrier(t)
                || PlatformTypes.isMapCarrier(t) || PlatformTypes.isTdsShaped(t)
                || (t instanceof Type.ClassType ct
                        && (PlatformTypes.isVariant(ct)
                                || PlatformTypes.isAny(ct)
                                || PlatformTypes.isNil(ct)))) {
            return null;
        }
        return EqualityKeys.fqnOf(t);
    }

    /**
     * Equality that is STATICALLY disjoint — real pure's type-aware
     * equality folds FALSE at compile time. Moved from {@code Lowerer}
     * (AT its 3500-line cap) into the equality owner; the
     * class-vs-primitive arm joined when leg 7b R0 let the
     * primitive-extension rows reach it (witness eq.pure:
     * {@code assertFalse(eq(^SideClass(...), 1->cast(@ExtendedInteger)))}).
     * ENUM rules: two DIFFERENT enums, or enum vs a non-string kind —
     * enum values lower as name strings (plangen parity), so
     * enum-vs-STRING equality IS the corpus's deliberate name-comparison
     * convention and stays allowed. CLASS rule: a USER class instance
     * against a primitive is disjoint by kind; platform carriers
     * (List/Pair/Map/TDSNull) and Any/Nil keep their own
     * comparison lanes (TDSNull rides NullSemantics; an Any operand may
     * hold anything at run time — UNDECIDED, never static FALSE). VARIANT
     * rule (register S401): a Variant against values of other types alone
     * ({@code VariantEquality.between}). The answer is
     * {@link #disjointAnswer}'s.
     */
    static boolean staticallyDisjoint(List<TypedSpec> args) {
        if (args.size() != 2) {
            return false;
        }
        Type a = args.get(0).info().type();
        Type b = args.get(1).info().type();
        // a Variant is never equal to a value of another type, as in Pure (register S401, ruled by the user
        // 2026-11-23), read through casts and collection literals; where only identity decides, refused by name
        if (com.legend.compiler.spec.typed.VariantEquality.between(args.get(0), args.get(1))
                == com.legend.compiler.spec.typed.VariantEquality.Verdict.DISJOINT) {
            return true;
        }
        boolean ae = a instanceof Type.EnumType;
        boolean be = b instanceof Type.EnumType;
        if (ae && be) {
            return !((Type.EnumType) a).fqn().equals(((Type.EnumType) b).fqn());
        }
        if (ae != be) {
            Type other = ae ? b : a;
            if (PlatformTypes.isAny(other)
                    || PlatformTypes.isNil(other)) {
                return false;
            }
            return !(other instanceof Type.Primitive prim
                    && prim == Type.Primitive.STRING);
        }
        boolean ac = instanceLiteral(args.get(0));
        boolean bc = instanceLiteral(args.get(1));
        return ac != bc && (ac ? b : a) instanceof Type.Primitive;
    }

    /** A statically disjoint equality's answer: false, unless both sides may be empty -- then whether both are, as
     *  Pure's {@code [] == []} is true (the audit of 581a93cb and 386db8fe, 2026-11-23: an absent Variant path
     *  against an empty Integer folded false). */
    static SqlExpr disjointAnswer(List<TypedSpec> args, Function<TypedSpec, SqlExpr> lower) {
        if (!com.legend.compiler.spec.typed.VariantEquality.mayBeEmpty(args.get(0))
                || !com.legend.compiler.spec.typed.VariantEquality.mayBeEmpty(args.get(1))) {
            return new SqlExpr.BoolLit(false);
        }
        return Scalars.bothEmpty(args.get(0), lower.apply(args.get(0)), args.get(1), lower.apply(args.get(1)));
    }

    /** The CLASS side must be an instance-construction LITERAL (the
     * witnessed eq.pure shape), never a class-TYPED expression: the
     * resolver SYNTHESIZES eq nodes as cross-store join conditions
     * whose operands are class-typed navigation placeholders, and a
     * type-based fold silently emptied every XStore qualifier join
     * (the G4 corpus regression, 2026-08-27 — 11 graphFetch rows). */
    private static boolean instanceLiteral(TypedSpec s) {
        return (s instanceof com.legend.compiler.spec.typed.TypedNewInstance
                || s instanceof com.legend.compiler.spec.typed.TypedCopyInstance)
                && userClass(s.info().type());
    }

    /** A user-model class value (the struct lane) — every platform
     * carrier and the undecided tops are excluded above/here. Package
     * visible: the toString default-instance arm keys on the same
     * classification (ONE owner of "is this the struct lane"). */
    static boolean userClass(Type t) {
        return (t instanceof Type.ClassType || t instanceof Type.GenericType)
                && !PlatformTypes.isAny(t) && !PlatformTypes.isNil(t)
                && !PlatformTypes.isVariant(t)
                && !PlatformTypes.isListCarrier(t)
                && !PlatformTypes.isPairCarrier(t)
                && !PlatformTypes.isMapCarrier(t)
                && !(t instanceof Type.ClassType c
                        && c.fqn().equals(PlatformTypes.TDS_NULL_FQN))
                // a TYPE value (Type, Class, PrimitiveType, DataType, Enumeration) travels as its path, never as an
                // instance struct: no __id is read off it (D3, 2026-11-13)
                && !(t instanceof Type.ClassType tc && PlatformTypes.isTypeClassifier(tc.fqn()))
                && !(t instanceof Type.GenericType g && PlatformTypes.isTypeClassifier(g.rawFqn()));
    }
}
