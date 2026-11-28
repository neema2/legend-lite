package com.legend.lowering;

import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedCBoolean;
import com.legend.compiler.spec.typed.TypedCDate;
import com.legend.compiler.spec.typed.TypedCInteger;
import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedCast;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.error.LegendCompileException;
import com.legend.error.ModelException;
import com.legend.compiler.element.type.PlatformTypes;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import com.legend.sql.SqlSelect;
import com.legend.sql.SqlType;

import java.util.ArrayList;
import java.util.List;

/**
 * The one primitive-cast policy (extracted from the Lowerer, shared by
 * the scalar cast arm and the reduce/value channels): a CONVERTING
 * primitive cast emits SQL; widening/same-type/non-primitive is the
 * assertion no-op.
 */
final class CastPolicy {

    private CastPolicy() {
    }

    // T4 LEG 1 — THREE REFEREE VERDICTS (2026-08-24, recorded in
    // TYPED_SQL_IR.md): the mapping-read conformance (concrete
    // Float/String contracts convert IN SQL — the user ruling stands)
    // was applied at the PROJECTION boundary by OUTPUT-NAME lookup and
    // rejected three ways: (1) the flat class form pins the engine's
    // WIRE-typed plan metadata (a lane fact the product no longer
    // carries: TypedProject.wireForm was deleted, train 17, 2026-11-18); (2) deep-join schemas collide output names — an
    // Integer column conformed to String off a same-named column;
    // (3) a conform cast on ONE union branch breaks branch-projection
    // identity and reorders the merge. The SOUND seam is the
    // PROPERTY-READ PAIRING (property meets its mapped column uniquely,
    // no name lookup) — the next attempt builds THERE. The Cast.conform
    // provenance + wire-cast elision + rebuild transports stay: they
    // are the correct plumbing for that seam.

    /** The cast policy over an ALREADY-LOWERED source (scalar or window channel). */
    static SqlExpr lower(TypedCast c, SqlExpr value, boolean isMany, EditionTable edition) {
        // a mapping's WIRE coercion is written as any cast is (DuckDB does not wire-convert, audit 19 F7); the two-form
        // LoweringForms#wireCast, identical in both forms, went with the edition program's dead choices, 2026-11-25
        return written(c, value, isMany, edition);
    }

    /** The cast as the product writes it. */
    private static SqlExpr written(TypedCast c, SqlExpr value, boolean isMany, EditionTable edition) {
        boolean variantSource = c.source().info().type()
                instanceof Type.ClassType ct && PlatformTypes.isVariant(ct);
        if (!variantSource) {
            // burn lane (audit §4): impossible cross-kind casts raise
            // pure's Cast exception (CastPolicy.crossKindRaise — the
            // conversion contract and WIRE coercions are exempt there).
            if (!c.wire() && crossKindRaise(
                    c.source().info().type(), c.target())
                    instanceof SqlExpr raise) {
                return impossible(raise, value, edition);
            }
            // A CONVERTING primitive cast (String->@Integer) must reach
            // SQL (bare return left VARCHAR arithmetic); a WIDENING cast
            // is a type ASSERTION — converting corrupts (42 -> 42.0).
            // DELIBERATE divergence: pure's cast never converts; the
            // corpus contract (engine-lite lineage) is SQL-style
            // conversion, so a NARROWING cast converts here.
            Type src = c.source().info().type();
            if (isSqlPrimitive(c.target()) && isSqlPrimitive(src)
                    && !isWidening(src, c.target())
                    && !PureSql.type(src).equals(PureSql.type(c.target()))) {
                // A converting cast over a COLLECTION is ELEMENT-WISE — the
                // scalar channel carries collections as LISTs and DuckDB has
                // no LIST->scalar cast (calendar DateRange family: row-var
                // .values is an ArrayLit even at bounded-1 multiplicity).
                if (value instanceof SqlExpr.ArrayLit lit) {
                    return new SqlExpr.ArrayLit(lit.elements().stream()
                            .map(e -> (SqlExpr) new SqlExpr.Cast(
                                    e, PureSql.type(c.target()), SqlExpr.Reason.USER))
                            .toList());
                }
                return isMany
                        ? SqlExpr.Call.of(SqlFn.LIST_TRANSFORM, value,
                                new SqlExpr.Lambda(List.of("x"),
                                        new SqlExpr.Cast(
                                                SqlExpr.Column.derived(null, "x"),
                                                PureSql.type(c.target()), SqlExpr.Reason.USER)))
                        : new SqlExpr.Cast(value, PureSql.type(c.target()), SqlExpr.Reason.USER);
            }
            // the []-born Nil cast to a Variant is the TYPED null: the cast is what types the empty (as the
            // typer reads it, Variant[0..0]), and Postgres's jsonb operators refuse an untyped NULL (2026-10-17,
            // the Cypher island's arm of a class lacking a property typed two ways, the study's §12.62)
            if ((value instanceof SqlExpr.NullLit || src instanceof Type.ClassType sn && PlatformTypes.isNil(sn))
                    && c.target() instanceof Type.ClassType tv && PlatformTypes.isVariant(tv)) {
                return new SqlExpr.Cast(value, SqlType.Scalar.JSON, SqlExpr.Reason.USER);
            }
            return value;
        }
        boolean many = isMany;
        // meta::json KIND casts (->cast(@JSONObject) over an element, over
        // a list of elements): the value IS the JSON value already —
        // identity in every multiplicity (the kind is a type assertion).
        if (c.source().info().type() instanceof Type.ClassType js
                && PlatformTypes.isJsonElement(js)
                && c.target() instanceof Type.ClassType jt
                && PlatformTypes.isVariant(jt)) {
            return value;
        }
        if (many) {
            boolean variantTarget = c.target() instanceof Type.ClassType t
                    && PlatformTypes.isVariant(t);
            return variantTarget
                    ? SqlExpr.Call.of(SqlFn.VARIANT_ELEMENTS, value)
                    // A to-many cast targets an ARRAY of the element type —
                    // expressed in the TYPE (SqlType.Array). JSON null stays
                    // SQL NULL (real relation-land pins toVariant(NULL) =
                    // 'null' vs toVariant([]) = '[]'); the list CONSUMERS
                    // (contains/isEmpty/joinStrings) are null-safe instead.
                    : new SqlExpr.Cast(value,
                            new SqlType.Array(PureSql.type(c.target())), SqlExpr.Reason.USER);
        }
        if (c.target() instanceof Type.ClassType tc
                && !PlatformTypes.isVariant(tc)
                && !PlatformTypes.isAny(tc)) {
            // to(@ModelClass) MATERIALIZED as a value: the real relation
            // runtime rejects class-typed columns — message verbatim
            // (property reads through the cast never come here; the
            // extraction arm in scalar() fields them).
            throw new ModelException(
                    LegendCompileException.Phase.LOWER,
                    com.legend.error.CompileKind.TYPE_NOT_SUPPORTED_YET, java.util.List.of(tc.fqn()));
        }
        // A Variant to STRING is its TEXT: fromJson('"Hello"')->to(@String)
        // is 'Hello' (variant/convert/to.pure testToString), never the JSON
        // spelling '"Hello"'. A get(...) access already extracts text when
        // rendered (the dialect's ->> idiom below); any OTHER Variant value
        // — a list lambda's element, a whole Variant column — had no access
        // to key on and cast its JSON text, quotes included, so
        // toMany(@Variant)->map(t|$t->to(@String))->contains('gift') was
        // false for every row. Extract the root value ('$'), the same shape
        // PureSql.elementText gives toString. Numbers and booleans cast
        // from JSON correctly already, so only STRING routes here.
        if (c.target() == Type.Primitive.STRING
                && !(value instanceof SqlExpr.Call vg
                        && vg.fn() == SqlFn.VARIANT_GET)) {
            return new SqlExpr.Cast(
                    SqlExpr.Call.of(SqlFn.VARIANT_GET, value,
                            new SqlExpr.StringLit("$")),
                    PureSql.type(c.target()), SqlExpr.Reason.USER);
        }
        // The dialect may render this cast through its text-extraction idiom
        // (DuckDB ->>) — that is RENDERING knowledge; the IR keeps the access.
        // KIND/SCALE PRESERVATION (X-audit): engine cast-to-Decimal keeps
        // the VALUE's own scale — an INTEGER source is a scale-0 Decimal,
        // never the blanket (38,18) fabrication
        if ((c.target() == Type.Primitive.DECIMAL)
                && c.source().info().type() == Type.Primitive.INTEGER) {
            return new SqlExpr.Cast(value,
                    new com.legend.sql.SqlType.Decimal(38, 0), SqlExpr.Reason.USER);
        }
        return new SqlExpr.Cast(value, PureSql.type(c.target()), SqlExpr.Reason.USER);
    }

    static SqlExpr castByPolicy(SqlExpr e, Type src, Type target) {
        return castByPolicy(e, src, target, false, LiteEditionTable.INSTANCE);
    }

    /** A cast that can never succeed: the product's raise, or, where the door's table writes no check for
     *  CAST_IMPOSSIBLE ({@link EditionTable#checks}; B7, 2026-11-17), legend-engine's: its {@code processCast} of a
     *  scalar is a no-op, the value itself (pureToSQLQuery.pure:3160-3183 at legend-engine 230c1591). A cast is its
     *  own node, no call: it carries no stamp. */
    private static SqlExpr impossible(SqlExpr raise, SqlExpr value, EditionTable edition) {
        com.legend.compiler.spec.typed.S7Probe.count("CHECK\t" + Lowerer.s7door(edition) + "\tCAST_IMPOSSIBLE\t(no call)\t-\t-\t-\t-\t" + (edition.checks(com.legend.sql.RaiseKind.CAST_IMPOSSIBLE, null) ? "checked" : "PLAIN"));
        return edition.checks(com.legend.sql.RaiseKind.CAST_IMPOSSIBLE, null) ? raise : value;
    }

    /** {@code wire}: a mapping WIRE coercion — the engine converts on
     * the wire (string columns feeding Integer properties), so the
     * cross-kind raise never applies to it. */
    static SqlExpr castByPolicy(SqlExpr e, Type src, Type target,
            boolean wire, EditionTable edition) {
        if (!wire && crossKindRaise(src, target) instanceof SqlExpr raise) {
            return impossible(raise, e, edition);
        }
        if (isSqlPrimitive(target) && isSqlPrimitive(src)
                && !isWidening(src, target)
                && !PureSql.type(src).equals(PureSql.type(target))) {
            return new SqlExpr.Cast(e, PureSql.type(target), SqlExpr.Reason.USER);
        }
        return e;
    }

    /** Pure's runtime raise for a cast that can NEVER succeed: both
     * sides concrete primitives of DIFFERENT kind families (the
     * existing {@link Type.Primitive.Family} lattice). The reference
     * raises "Cast exception: X cannot be cast to Y" (Cast.java:135) —
     * the audit's confirmed silent-wrong-answers were 1->cast(@String)
     * typed STRING and 1->cast(@Boolean) -> true. WITHIN-family
     * conversions keep the standing corpus-contract conversion arm
     * (per-lane adjudication territory, not this burn); null = not a
     * concrete primitive (Any/class casts flow). */
    static @com.legend.base.Nullable SqlExpr crossKindRaise(Type src, Type target) {
        Type.Primitive.Family sf = familyOf(src);
        Type.Primitive.Family tf = familyOf(target);
        if (sf == null || tf == null || sf == tf) {
            return null;
        }
        // STRING interconverts with NUMERIC and TEMPORAL — the standing
        // PRODUCT conversion contract, referee-pinned
        // (TypeConversionCheckerTest$StringToInteger IS the
        // String->Integer pin; the view family pins Integer->String;
        // temporal strings are the wire carrier). The remaining cross
        // pairs (boolean<->anything, temporal<->numeric) can never
        // succeed in any lane and raise pure's Cast exception.
        boolean contract = sf == Type.Primitive.Family.TEXT
                        && (tf == Type.Primitive.Family.NUMERIC
                                || tf == Type.Primitive.Family.TEMPORAL)
                || tf == Type.Primitive.Family.TEXT
                        && (sf == Type.Primitive.Family.NUMERIC
                                || sf == Type.Primitive.Family.TEMPORAL);
        if (contract) {
            return null;
        }
        // the two types' names, the edge's sentence's operands (D1.1), and the product's where: planning text (the D
        // part 1 audit's S4, 2026-11-15)
        return SqlExpr.Call.of(com.legend.sql.SqlFn.ERROR, new SqlExpr.RaiseText(
                com.legend.sql.RaiseKind.CAST_IMPOSSIBLE, java.util.List.of(new SqlExpr.StringLit(src.typeName()),
                        new SqlExpr.StringLit(target.typeName()))));
    }

    private static Type.Primitive.@com.legend.base.Nullable Family familyOf(Type t) {
        if (t instanceof Type.PrecisionDecimal) {
            return Type.Primitive.Family.NUMERIC;
        }
        return t instanceof Type.Primitive p ? p.family() : null;
    }

    /** Whether {@code tgt} is {@code src}'s primitive-lattice supertype (cast-as-assertion). */
    static boolean isWidening(Type src, Type tgt) {
        if (tgt == Type.Primitive.NUMBER) {
            return src == Type.Primitive.INTEGER || src == Type.Primitive.FLOAT
                    || src == Type.Primitive.DECIMAL || src instanceof Type.PrecisionDecimal;
        }
        if (tgt == Type.Primitive.DATE) {
            return src == Type.Primitive.STRICT_DATE || src == Type.Primitive.DATE_TIME;
        }
        // a Decimal to a Decimal of another shape (a literal's own scale, Numeric(p, s), a column's DECIMAL(p, s)) is
        // a type ASSERTION as Pure's cast is: the value as it is (2026-11-05, the user: "do the cast as part of this
        // PR" -- 1.25D->cast(@Numeric(10, 2)) answered 1.250000000000000000 through a DECIMAL(38,18) cast; register S140)
        return decimalKind(src) && decimalKind(tgt);
    }

    private static boolean decimalKind(Type t) {
        return t == Type.Primitive.DECIMAL || t instanceof Type.PrecisionDecimal;
    }

    static boolean isSqlPrimitive(Type t) {
        return (t instanceof Type.Primitive p
                        && p != Type.Primitive.BYTE && p != Type.Primitive.LATEST_DATE)
                || t instanceof Type.PrecisionDecimal;
    }

    /** In a comparison against a LITERAL side, a WIRE cast unwraps when
     * the literal speaks the cast SOURCE's type — engine predicates
     * compare the RAW mapped expression (testInWithDynaFunction golden:
     * case-string IN string-list, bare ID = 4); a literal matching the
     * cast TARGET keeps the cast ($i.active == true passes cast). */
    static SqlExpr comparisonWireOperand(TypedSpec typed,
            SqlExpr lowered, TypedSpec other) {
        TypedSpec t = typed;
        while (t instanceof TypedNativeCall nc && !nc.args().isEmpty()
                && com.legend.builtin.Pure.isToOneCall(nc.callee().qualifiedName())) {
            t = nc.args().get(0);
        }
        if (t instanceof TypedCast tc && tc.wire()
                && lowered instanceof SqlExpr.Cast sc
                && literalish(other)
                && other.info().type().equals(tc.source().info().type())
                && !other.info().type().equals(tc.target())) {
            return sc.value();
        }
        return lowered;
    }


    static boolean literalish(TypedSpec v) {
        return switch (v) {
            case TypedCString ignored -> true;
            case TypedCInteger ignored -> true;
            case TypedCBoolean ignored -> true;
            case TypedCDate ignored -> true;
            case com.legend.compiler.spec.typed.TypedCTime ignored -> true;
            case com.legend.compiler.spec.typed.TypedCollection c ->
                    c.elements().stream().allMatch(CastPolicy::literalish);
            default -> false;
        };
    }

    static TypedSpec cellRootUnwrapWire(TypedSpec b) {
        if (b instanceof TypedCast tc && tc.wire()
                && tc.target() == Type.Primitive.STRING) {
            return cellRootUnwrapWire(tc.source());
        }
        if (b instanceof TypedNativeCall nc
                && com.legend.builtin.Pure.isToOneCall(nc.callee().qualifiedName())
                && !nc.args().isEmpty()) {
            TypedSpec inner = cellRootUnwrapWire(nc.args().get(0));
            if (inner != nc.args().get(0)) {
                List<TypedSpec> na = new ArrayList<>(nc.args());
                na.set(0, inner);
                return nc.withChildren(na);
            }
        }
        return b;
    }
}
