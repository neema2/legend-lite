package com.legend.lowering;

import com.legend.builtin.Comparisons;
import com.legend.builtin.Pure;
import com.legend.compiler.element.type.Multiplicity;
import com.legend.compiler.element.type.PlatformTypes;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedCBoolean;
import com.legend.compiler.spec.typed.TypedCDate;
import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedCInteger;
import com.legend.compiler.spec.typed.TypedCollection;
import com.legend.platform.Feature;
import com.legend.compiler.spec.typed.TypedEnumValue;
import com.legend.compiler.spec.typed.TypedLambda;
import com.legend.compiler.spec.typed.TypedCast;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedVariable;
import com.legend.error.LegendCompileException;
import com.legend.error.ModelException;
import com.legend.error.NotImplementedException;
import com.legend.sql.DatePart;
import com.legend.sql.SqlAgg;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import com.legend.sql.SqlSelect;
import com.legend.sql.SqlSource;
import com.legend.sql.SqlType;
import com.legend.values.PureDateLiteral;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.BinaryOperator;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
/**
 * Scalar native dispatch, keyed by the RESOLVED overload's identity &mdash; the
 * {@link Pure} catalog constant Phase G chose ({@code TypedFunction.definition()}).
 * Dispatch never touches name strings; registration is catalog-driven: a
 * {@code family} maps EVERY overload of a Pure function to one semantic name
 * (all {@code lessThan} overloads mean {@code <}), and specific-overload
 * overrides land where the overload IS the decision &mdash; {@code plus} on
 * Strings is {@code ||}, on Numbers {@code +}; the type checker already chose.
 * An unregistered overload is a loud error naming the signature.
 */
final class Scalars {


    /** A rule receives the ALREADY-LOWERED argument expressions. */
    interface Rule extends BiFunction<TypedNativeCall, List<SqlExpr>, SqlExpr> {
        /** The rule under the plan style's text facets (a plain rule reads none). */
        default SqlExpr apply(TypedNativeCall call, List<SqlExpr> args, Styled styled) {
            return apply(call, args);
        }
    }

    /** A rule that reads the plan style's text facets ({@link Styled}): reached only through {@link #lower}. */
    interface StyledRule extends Rule {
        SqlExpr styled(TypedNativeCall call, List<SqlExpr> args, Styled styled);

        @Override
        default SqlExpr apply(TypedNativeCall call, List<SqlExpr> args, Styled styled) {
            return styled(call, args, styled);
        }

        @Override
        default SqlExpr apply(TypedNativeCall call, List<SqlExpr> args) {
            throw new IllegalStateException(call.callee().qualifiedName()
                    + "'s rule reads the plan style's text facets: it is lowered through Scalars.lower alone");
        }
    }

    private static final com.legend.base.Sealed.SealedMap<com.legend.model.FunctionId, Rule> RULES =
            com.legend.base.Sealed.map(new HashMap<>());

    private Scalars() {
    }

    /** The signature keys this registry lowers — a CLAIM per key
     *  ({@link com.legend.builtin.Claims}, kind SCALAR_RULE). */
    static Set<com.legend.model.FunctionId> ruleKeys() {
        return java.util.Collections.unmodifiableSet(RULES.keySet());
    }

    /** Register every declaration in {@code groups} (the catalog's generated
     *  overload groups) under one semantic entry — by identity, never by a
     *  bare name (execution plan step 2, 2026-09-26). */
    private static void family(SqlFn semantic, List<com.legend.model.FunctionId> ids) {
        if (ids.isEmpty()) {
            throw new IllegalStateException("empty overload group for " + semantic);
        }
        for (var f : ids) {
            RULES.put(f, (n, args) -> new SqlExpr.Call(semantic, args));
        }
    }

    static {
        // equal and eq: the product's equality has one owner (Equalities, slice 6.4a of the edition program's step 6)
        {
            for (com.legend.model.FunctionId f : com.legend.model.FunctionId.all(Pure.AT_BOOLEAN_EQUAL, Pure.AT_BOOLEAN_EQ)) {
                RULES.put(f, Equalities::equal);
            }
        }
        // Ordering comparisons PAD partial-date literals to their instant
        // (dateArg) — the string carrier must never meet a DATE operand
        // (audit: '2014' < DATE '…' is a conversion error).
        // the Any-typed Lite ordering shims (DynaFunc conditions, ledger
        // cluster 18) ride the same rule as upstream's overloads
        for (var cmp : Map.of(
                com.legend.model.FunctionId.all(Pure.AT_BOOLEAN_LESS_THAN, Pure.AT_LEGEND_LITE_LESS_THAN), SqlFn.LESS,
                com.legend.model.FunctionId.all(Pure.AT_BOOLEAN_LESS_THAN_EQUAL, Pure.AT_LEGEND_LITE_LESS_THAN_EQUAL), SqlFn.LESS_EQUAL,
                com.legend.model.FunctionId.all(Pure.AT_BOOLEAN_GREATER_THAN, Pure.AT_LEGEND_LITE_GREATER_THAN), SqlFn.GREATER,
                com.legend.model.FunctionId.all(Pure.AT_BOOLEAN_GREATER_THAN_EQUAL, Pure.AT_LEGEND_LITE_GREATER_THAN_EQUAL), SqlFn.GREATER_EQUAL)
                .entrySet()) {
            for (com.legend.model.FunctionId f : cmp.getKey()) {
                RULES.put(f, (n, args) -> {
                    List<SqlExpr> padded = new ArrayList<>(args.size());
                    for (int i = 0; i < args.size(); i++) {
                        padded.add(dateArg(n.args().get(i), args.get(i)));
                    }
                    // pure [0..1] overload bodies inline HERE (audit 20a H2)
                    return NullSemantics.optionalOperandGuards(n, padded,
                            new SqlExpr.Call(cmp.getValue(), padded));
                });
            }
        }
        // and(Boolean[*]) / or(Boolean[*]) are the COLLECTION reductions
        // (real pure) — the infix renderer would emit the lone list bare.
        // The EMPTY collection takes each reduction's IDENTITY (and([]) is
        // true, or([]) is false — list_aggregate over [] is NULL; audit).
        for (com.legend.model.FunctionId f : com.legend.model.FunctionId.all(Pure.AT_BOOLEAN_AND, Pure.AT_COLLECTION_AND)) {
            // DELETION LEG (invariant live): the ArrayLit escape was a
            // shape sniff — a to-one BOOLEAN operand cannot carry a
            // designed ArrayLit (List/instance/relation carriers never
            // type Boolean), and any other list would have THROWN at
            // the funnel. The stamp alone decides.
            // EMPTY-IDENTITY FORK FIX (audit §4, slice 4): the old
            // identity arm gated on upper==1, so a runtime-empty [0..1]
            // returned NULL where pure defines and([]) = true. Split:
            // exactlyOne = identity; [0..1] = coalesce to the identity.
            RULES.put(f, (n, args) -> args.size() == 1
                    ? (Stamps.exactlyOne(n.args().get(0))
                            ? args.get(0)
                            : isToOne(n.args().get(0))
                            ? SqlExpr.Call.of(SqlFn.COALESCE, args.get(0),
                                    new SqlExpr.BoolLit(true))
                            : SqlExpr.Call.of(SqlFn.COALESCE,
                                    new SqlExpr.Call(SqlFn.LIST_BOOL_AND, args),
                                    new SqlExpr.BoolLit(true)))
                    : Fold.mergeAnd(args.toArray(new SqlExpr[0])));
        }
        for (com.legend.model.FunctionId f : com.legend.model.FunctionId.all(Pure.AT_BOOLEAN_OR, Pure.AT_COLLECTION_OR)) {
            RULES.put(f, (n, args) -> args.size() == 1
                    ? (Stamps.exactlyOne(n.args().get(0))
                            ? args.get(0)
                            : isToOne(n.args().get(0))
                            ? SqlExpr.Call.of(SqlFn.COALESCE, args.get(0),
                                    new SqlExpr.BoolLit(false))
                            : SqlExpr.Call.of(SqlFn.COALESCE,
                                    new SqlExpr.Call(SqlFn.LIST_BOOL_OR, args),
                                    new SqlExpr.BoolLit(false)))
                    : new SqlExpr.Call(SqlFn.OR, args));
        }
        // elementToPath: a REFERENCE is its path literal (rows: resolver)
        for (com.legend.model.FunctionId f : Pure.AT_META_ELEMENT_TO_PATH) {
            RULES.put(f, (n, args) -> {
                if (n.args().get(0) instanceof
                        com.legend.compiler.spec.typed.TypedPackageableRef pr) {
                    return new SqlExpr.StringLit(pr.fullPath());
                }
                throw new NotImplementedException("elementToPath over a "
                        + n.args().get(0).getClass().getSimpleName());
            });
        }
        // fail([message]) RAISES; in a VALUE position (Substitution.raise
        // types the call as the position) it casts to that carrier
        for (com.legend.model.FunctionId f : Pure.AT_ASSERTS_FAIL) {
            RULES.put(f, (n, args) -> {
                // USER_FAIL: the user's own message, the one operand the product writes (D1.1); fail() with none is
                // legend-pure's assert(false) (fail.pure), its condition's failure (item 3's S6, the user's Q-S6c)
                SqlExpr raised = PureSql.raise(args.isEmpty()
                        ? new SqlExpr.RaiseText(com.legend.sql.RaiseKind.ASSERT_TRUE, List.of())
                        : new SqlExpr.RaiseText(com.legend.sql.RaiseKind.USER_FAIL, List.of(args.get(0))), n.pos());
                return n.info().type() instanceof Type.Primitive p
                        && p != Type.Primitive.BOOLEAN
                        ? new SqlExpr.Cast(raised, PureSql.type(p), SqlExpr.Reason.RAISE)
                        : raised;
            });
        }
        // not(equal)/not(in) carry the engine's NULL ARMS (dbExtension.pure
        // processNotEqual/processNotIn): pure `x != v` MATCHES null x (eq
        // over empty is false) — bare SQL <> silently drops null rows
        // (testConsistencyWithNulls, task #62). See notEqualNullArms.
        for (com.legend.model.FunctionId f : Pure.AT_BOOLEAN_NOT) {
            RULES.put(f, (n, args) -> {
                SqlExpr negated = NullSemantics.negate(args.get(0),
                        NullSemantics.enumInvolved(n.args().get(0)));
                if (negated != null) {
                    return negated;
                }
                // everything else is BARE not (engine processNot default):
                // null tolerance for optional operands lives at the
                // COMPARISON SITE (NullSemantics.optionalOperandGuards —
                // audit 20a H2 removed the wrong-layer COALESCE wrap here)
                return new SqlExpr.Call(SqlFn.NOT, args);
            });
        }
        // plus / times / minus are upstream's VARIADIC natives only
        // (plus(Number[*]) & co. — batch 5 leg 5): infix a + b + c arrives as
        // the parser's n-ary carrier plus([a,b,c]) and a literal run folds to
        // the binary SQL chain (Numerics.scalarChain); a runtime list is the
        // collection SUM / PRODUCT / left-fold. UNARY plus/minus (the parser's
        // -x => minus(x)): a 1-arg minus NEGATES — the operator renderer would
        // silently DROP the sign of a lone operand (audit: [-5, -3] ran as [5, 3]).
        for (com.legend.model.FunctionId f : com.legend.model.FunctionId.all(Pure.AT_MATH_PLUS, Pure.AT_STRING_PLUS)) {
            RULES.put(f, (n, rawArgs) -> {
                var args = decimalJoin(rawArgs);
                if (isToOne(n.args().get(0))) {
                    return args.get(0);   // unary +x (stamp decides)
                }
                // A NUMBER-LUB mixed literal rides the variant carrier:
                // numList unwraps it for the aggregate (sum(JSON) is a
                // Binder error; grammar witness testPlusNumber).
                SqlExpr chain = Numerics.scalarChain(n.args().get(0),
                        args.get(0), SqlFn.PLUS, Scalars::hugeWiden);
                if (chain != null) {
                    return chain;
                }
                return emptyAs(SqlFn.LIST_SUM, Numerics.numList(args.get(0)), n, 0);
            });
        }
        for (com.legend.model.FunctionId f : Pure.AT_MATH_TIMES) {
            RULES.put(f, (n, rawArgs) -> {
                var args = decimalJoin(rawArgs);
                if (isToOne(n.args().get(0))) {
                    return args.get(0);
                }
                // numList unwraps the mixed carrier (same defect class as
                // plus — the aggregate needs raw numerics).
                SqlExpr chain = Numerics.scalarChain(n.args().get(0),
                        args.get(0), SqlFn.TIMES, Scalars::hugeWiden);
                if (chain != null) {
                    return chain;
                }
                // an Integer list's product is an Integer: folded exactly, as minus folds (every dialect's
                // LIST_PRODUCT is a DOUBLE product by its own definition, which put a Float under an Integer root:
                // the plan's typed decode refused it, 2026-10-27, the result boundary program's phase 5)
                if (n.info().type() == Type.Primitive.INTEGER) {
                    return integerProduct(Numerics.numList(args.get(0)));
                }
                return emptyAs(SqlFn.LIST_PRODUCT, Numerics.numList(args.get(0)), n, 1);
            });
        }
        for (com.legend.model.FunctionId f : Pure.AT_MATH_TIMES) {
            // DECIMAL-bearing LITERAL product: DuckDB's LIST_PRODUCT
            // degrades to DOUBLE (probed 2026-08-20: [19.905,17774] ->
            // 353791.47000000003) while BINARY decimal arithmetic is
            // exact (353791.470, witness testDecimalTimes) — fold the
            // literal list to a times chain BEFORE the aggregate.
            var base = java.util.Objects.requireNonNull(RULES.get(f),
                    "times rule registered above");
            RULES.put(f, (n, rawArgs) -> {
                var args = decimalJoin(rawArgs);
                SqlExpr chain = Numerics.decimalChain(Numerics.numList(args.get(0)),
                        SqlFn.TIMES, Scalars::hugeWiden);
                if (chain != null) {
                    return chain;
                }
                return base.apply(n, rawArgs);
            });
        }
        for (com.legend.model.FunctionId f : Pure.AT_MATH_MINUS) {
            RULES.put(f, (n, rawArgs) -> {
                var args = decimalJoin(rawArgs);
                // minus<T>(values:T[*]) LEFT-FOLDS subtraction (real pure:
                // [10,3,2] -> 5); the seed is the first element. A SINGLETON
                // LIST LITERAL is a list (the reduction of [x] is x, via the
                // fold), not a unary negate (audit).
                if (!isToOne(n.args().get(0))) {
                    // a LITERAL run (the infix carrier a - b - c) IS the
                    // left-fold operator chain
                    SqlExpr run = Numerics.scalarChain(n.args().get(0),
                            args.get(0), SqlFn.MINUS, Scalars::hugeWiden);
                    if (run != null) {
                        return run;
                    }
                    // numList: the mixed-number VARIANT carrier unwraps
                    // for the reduction (-(JSON, JSON) does not bind;
                    // witness testDecimalMinus); a DECIMAL-bearing
                    // literal list folds to the exact BINARY chain
                    // (LIST_REDUCE, like the aggregates, runs DOUBLE)
                    SqlExpr list = Numerics.numList(args.get(0));
                    SqlExpr chain = Numerics.decimalChain(list, SqlFn.MINUS, Scalars::hugeWiden);
                    if (chain != null) {
                        return chain;
                    }
                    // RUNTIME size-1 NEGATES (real pure: interpreted
                    // Minus.java case-1 seeds 0, compiled delegates to
                    // unary — the first-element-seed fold returned +x
                    // for [x]; residue recorded at the C1 landing, fixed
                    // at the deletion-leg rebuild).
                    return new SqlExpr.Case(
                            List.of(new SqlExpr.Case.When(
                                    SqlExpr.Call.of(SqlFn.EQUAL,
                                            SqlExpr.Call.of(SqlFn.LIST_LENGTH, list),
                                            new SqlExpr.IntLit(1)),
                                    SqlExpr.Call.of(SqlFn.MINUS,
                                            new SqlExpr.IntLit(0),
                                            SqlExpr.Call.of(SqlFn.LIST_GET, list,
                                                    new SqlExpr.IntLit(1))))),
                            SqlExpr.Call.of(SqlFn.LIST_REDUCE, list,
                                    // params stamp as the list's element
                                    // (§4bZ-U leg 2 — the binding door;
                                    // the running difference stays in the
                                    // element's promoted domain)
                                    new SqlExpr.Lambda(List.of("_ma", "_mb"),
                                            SqlExpr.Call.of(SqlFn.MINUS,
                                                    SqlExpr.Column.param("_ma", list),
                                                    SqlExpr.Column.param("_mb", list)))), SqlExpr.Reason.OPERATOR);
                }
                return switch (args.get(0)) {
                    // the least long's negation is no long: exact, as a decimal (it wrapped to itself: 2026-10-17,
                    // the #SQL{} island's regression-suite corpus, -('-9223372036854775808'::int8))
                    case SqlExpr.IntLit i when i.value() == Long.MIN_VALUE ->
                            new SqlExpr.DecimalLit(java.math.BigDecimal.valueOf(i.value()).negate());
                    case SqlExpr.IntLit i -> new SqlExpr.IntLit(-i.value());
                    case SqlExpr.FloatLit fl -> fl.negated();
                    case SqlExpr.DecimalLit d -> new SqlExpr.DecimalLit(d.value().negate());
                    case SqlExpr e -> new SqlExpr.Call(SqlFn.MINUS,
                            List.of(new SqlExpr.IntLit(0), e));
                };
            });
        }
        // times registers ABOVE (collection-product overload needs its own rule).
        // Bit shifts: value casts to BIGINT (bare literals are INT32);
        // pure bounds the shift at 62 — beyond is a LOUD error.
        for (var shift : Map.of(Pure.AT_MATH_BIT_SHIFT_LEFT, SqlFn.BIT_SHIFT_LEFT,
                Pure.AT_MATH_BIT_SHIFT_RIGHT, SqlFn.BIT_SHIFT_RIGHT).entrySet()) {
            SqlFn fn = shift.getValue();
            for (com.legend.model.FunctionId f : shift.getKey()) {
                RULES.put(f, (StyledRule) (n, args, styled) -> {
                    SqlExpr shifted = SqlExpr.Call.of(fn,
                            new SqlExpr.Cast(args.get(0), SqlType.Scalar.BIGINT, SqlExpr.Reason.OPERATOR),
                            args.get(1));
                    // the product's bound, or the database's own shift where the door's table writes no check for it
                    // (EditionTable.checks; B7)
                    if (!styled.edition().checks(com.legend.sql.RaiseKind.SHIFT_OUT_OF_RANGE, n)) {
                        return shifted;
                    }
                    SqlExpr boundError = SqlExpr.Call.of(SqlFn.ERROR,
                            new SqlExpr.RaiseText(com.legend.sql.RaiseKind.SHIFT_OUT_OF_RANGE, List.of()));
                    if (args.get(1) instanceof SqlExpr.IntLit sh) {
                        return sh.value() < 0 || sh.value() > 62 ? boundError : shifted;
                    }
                    // non-literal shift: bound guards AT RUNTIME in SQL
                    // (deep-audit H4 — the laundering pct remap is deleted)
                    return new SqlExpr.Case(List.of(new SqlExpr.Case.When(
                            SqlExpr.Call.of(SqlFn.AND,
                                    SqlExpr.Call.of(SqlFn.GREATER_EQUAL, args.get(1), new SqlExpr.IntLit(0)),
                                    SqlExpr.Call.of(SqlFn.LESS_EQUAL, args.get(1), new SqlExpr.IntLit(62))),
                            shifted)), boundError, SqlExpr.Reason.OPERATOR);
                });
            }
        }
        // divide: the 3-arg overload carries a SCALE — BigDecimal HALF_UP
        // (SQL ROUND, half away from zero); plain division otherwise.
        // Integer arithmetic near the INT64 edge computes in HUGEINT
        // (2 * maxLong is a real PCT value).
        for (com.legend.model.FunctionId f : Pure.AT_MATH_DIVIDE) {
            // Decimal kind preservation lives in DecimalKindRules
            // (X-audit); the integer÷integer zero guard lives there too
            // (Part-1 fix — pure's BigDecimal lane raises)
            RULES.put(f, (StyledRule) DecimalKindRules::divide);
        }
        family(SqlFn.MOD, Pure.AT_MATH_MOD);
        // rem(a, 0): real pure raises 'Cannot divide 5 by zero'
        for (com.legend.model.FunctionId f : Pure.AT_MATH_REM) {
            RULES.put(f, (StyledRule) (n, rawArgs, styled) -> {
                var args = decimalJoin(rawArgs);
                if (args.get(1) instanceof SqlExpr.IntLit lit && lit.value() != 0) {
                    // a literal divisor that is not zero: no guard to raise (the Cypher island's x % 2 inside a
                    // lambda, 2026-10-17: the guard's raise envelope types as text where Postgres wants the
                    // remainder's integer)
                    return new SqlExpr.Call(SqlFn.REM, args);
                }
                // a zero divisor raises DIVIDE_BY_ZERO, the dividend its operand (legend-pure's sentence, 'Cannot
                // divide 5 by zero', the edge's: D1.1)
                return guarded(n,
                        SqlExpr.Call.of(SqlFn.EQUAL, args.get(1), new SqlExpr.IntLit(0)),
                        new SqlExpr.RaiseText(com.legend.sql.RaiseKind.DIVIDE_BY_ZERO, List.of(args.get(0))),
                        new SqlExpr.Call(SqlFn.REM, args), styled);
            });
        }
        family(SqlFn.ABS, Pure.AT_MATH_ABS);
        // isEmpty/isNotEmpty are TYPE-aware: a to-MANY argument is a SQL
        // LIST value (toMany(@T) et al.) — emptiness is length, not
        // NULL-ness (isEmpty([]) = true; IS NULL said false). Scalar
        // ([0..1]) stays the null test.
        Pure.AT_BOOLEAN_IS_TRUE.forEach(f -> RULES.put(f, (n, args) -> SqlExpr.Call.of(SqlFn.COALESCE, args.get(0), new SqlExpr.BoolLit(false))));   // empty is false
        Pure.AT_COLLECTION_DEFAULT_IF_EMPTY.forEach(f -> RULES.put(f, (n, args) -> listValued(n.args().get(0))   // col unless empty
                ? new SqlExpr.Case(List.of(new SqlExpr.Case.When(new SqlExpr.Call(SqlFn.EQUAL, List.of(SqlExpr.Call.of(SqlFn.COALESCE,
                        SqlExpr.Call.of(SqlFn.LIST_LENGTH, args.get(0)), new SqlExpr.IntLit(0)), new SqlExpr.IntLit(0))), args.get(1))), args.get(0), SqlExpr.Reason.OPERATOR) : SqlExpr.Call.of(SqlFn.COALESCE, args.get(0), args.get(1))));
        // read(row, ~[a, b]) (2026-11-02): the row's values in several columns. It is no SQL list: isEmpty and
        // isNotEmpty over it read the cells themselves (the Lowerer hands them over, Lowerer.overCells), no column
        // with a value / some column with one, which every database spells; any other use is refused by name
        RULES.put(com.legend.model.FunctionId.of(Pure.READ__T_1__COL_SPEC_ARRAY_1), (n, args) -> {
            throw new com.legend.error.NotImplementedException("read over several columns, " + n.args().size()
                    + " of them, is read by isEmpty or isNotEmpty over a row's cells (a filter's or an extend's row);"
                    + " read each column with read(row, ~name) for any other use");
        });
        for (com.legend.model.FunctionId f : Pure.AT_COLLECTION_IS_EMPTY) {
            RULES.put(f, (n, args) -> overCells(n)
                    ? args.stream().<SqlExpr>map(c -> SqlExpr.Call.of(SqlFn.IS_NULL, c))
                            .reduce((a, b) -> SqlExpr.Call.of(SqlFn.AND, a, b)).orElseThrow()
                    : emptiness(n.args().get(0), args.get(0)));
        }
        for (com.legend.model.FunctionId f : Pure.AT_COLLECTION_IS_NOT_EMPTY) {
            RULES.put(f, (n, args) -> overCells(n)
                    ? args.stream().<SqlExpr>map(c -> SqlExpr.Call.of(SqlFn.IS_NOT_NULL, c))
                            .reduce((a, b) -> SqlExpr.Call.of(SqlFn.OR, a, b)).orElseThrow()
                    : args.get(0) instanceof SqlExpr.TaggedList tl
                    ? SqlExpr.Call.of(SqlFn.GREATER, TaggedLists.size(tl), new SqlExpr.IntLit(0))   // track L
                    : listValued(n.args().get(0))
                    ? new SqlExpr.Call(SqlFn.GREATER, List.of(
                            SqlExpr.Call.of(SqlFn.COALESCE,
                                    SqlExpr.Call.of(SqlFn.LIST_LENGTH, args.get(0)),
                                    new SqlExpr.IntLit(0)),
                            new SqlExpr.IntLit(0)))
                    : new SqlExpr.Call(SqlFn.IS_NOT_NULL, args));
        }
        family(SqlFn.LENGTH, Pure.AT_STRING_LENGTH);
        family(SqlFn.UPPER, Pure.AT_STRING_TO_UPPER);
        family(SqlFn.LOWER, Pure.AT_STRING_TO_LOWER);

        // toOne/trustOne/toOneMany — the multiplicity-coercion family
        // (moved to Coercions at the shape limit; the seam split)
        Coercions.register(RULES);

        // evaluateAndDeactivate erases too (real pure: reflection-level
        // deactivation of expression wrappers — values here are already
        // values, so identity; evaluateAndDeactivate.pure:17).
        for (com.legend.model.FunctionId f : Pure.AT_META_EVALUATE_AND_DEACTIVATE) {
            RULES.put(f, (n, args) -> args.get(0));
        }

        // exists/forAll over collections: SEMANTIC vocabulary entries whose
        // CONTRACT includes Pure's empty-collection semantics (exists([]) =
        // false, forAll([]) = true) — every dialect's expansion must honor
        // them (DuckDB: coalesce over list_bool_* lambdas).
        // c1-literal COLLECTION params box (DEEP_AUDIT §3: [7] bare)
        // (exact package: relation::exists(rel, f) is RelationPredicates' — the
        // quantification family, NativeFn.RelationQuantifier)
        for (var fx : List.of(Map.entry(SqlFn.LIST_EXISTS, Pure.AT_COLLECTION_EXISTS),
                Map.entry(SqlFn.LIST_FOR_ALL, Pure.AT_COLLECTION_FOR_ALL))) {
            for (var f : fx.getValue()) {
                RULES.put(f, (n, args) -> {
                    if (args.get(0) instanceof SqlExpr.TaggedList tl && args.get(1) instanceof SqlExpr.Lambda lam) {
                        // a mixed list (track L): the predicate over the element at each position
                        return fx.getKey() == SqlFn.LIST_EXISTS ? TaggedLists.exists(tl, lam)
                                : TaggedLists.forAll(tl, lam);
                    }
                    return new SqlExpr.Call(fx.getKey(),
                            List.of(PureSql.asList(args.get(0),
                                    !CollectionLanes.c1Literal(n.args().get(0))),
                                    args.get(1)));
                });
            }
        }

        // ---- the registration grind (corpus-driven; MUST-honor templates) ----
        // Math (ROUND is banker's per the semantics contract).
        for (var e : Map.ofEntries(
                Map.entry(Pure.AT_MATH_CBRT, SqlFn.CBRT),
                Map.entry(Pure.AT_MATH_EXP, SqlFn.EXP), Map.entry(Pure.AT_MATH_LOG, SqlFn.LN),
                Map.entry(Pure.AT_MATH_LOG10, SqlFn.LOG10), Map.entry(Pure.AT_MATH_POW, SqlFn.POW),
                Map.entry(Pure.AT_MATH_PI, SqlFn.PI),
                Map.entry(Pure.AT_MATH_SIN, SqlFn.SIN), Map.entry(Pure.AT_MATH_COS, SqlFn.COS),
                Map.entry(Pure.AT_MATH_TAN, SqlFn.TAN),
                // (acos and asin: their domain guard's rule, with sqrt's below)
                Map.entry(Pure.AT_MATH_ATAN, SqlFn.ATAN),
                Map.entry(Pure.AT_MATH_ATAN2, SqlFn.ATAN2), Map.entry(Pure.AT_MATH_SINH, SqlFn.SINH),
                Map.entry(Pure.AT_MATH_COSH, SqlFn.COSH), Map.entry(Pure.AT_MATH_TANH, SqlFn.TANH),
                Map.entry(Pure.AT_MATH_CEILING, SqlFn.CEILING), Map.entry(Pure.AT_MATH_FLOOR, SqlFn.FLOOR),
                Map.entry(Pure.AT_MATH_SIGN, SqlFn.SIGN),
                Map.entry(Pure.AT_BOOLEAN_XOR, SqlFn.XOR),
                Map.entry(Pure.AT_MATH_BIT_AND, SqlFn.BIT_AND), Map.entry(Pure.AT_MATH_BIT_OR, SqlFn.BIT_OR),
                Map.entry(Pure.AT_MATH_BIT_XOR, SqlFn.BIT_XOR),

                // Strings — plain families first; index-shifted below.
                // (startsWith/endsWith re-register with [0..1]-operand
                // guards right after this table — audit 20a H2)
                Map.entry(Pure.AT_STRING_STARTS_WITH, SqlFn.STARTS_WITH),
                Map.entry(Pure.AT_STRING_ENDS_WITH, SqlFn.ENDS_WITH),
                Map.entry(Pure.AT_STRING_MATCHES, SqlFn.REGEXP_FULL_MATCH),
                Map.entry(Pure.AT_STRING_LEFT, SqlFn.LEFT), Map.entry(Pure.AT_STRING_RIGHT, SqlFn.RIGHT),

                Map.entry(Pure.AT_STRING_TRIM, SqlFn.TRIM), Map.entry(Pure.AT_STRING_LTRIM, SqlFn.LTRIM),
                Map.entry(Pure.AT_STRING_RTRIM, SqlFn.RTRIM), Map.entry(Pure.AT_STRING_REPLACE, SqlFn.REPLACE),
                Map.entry(Pure.AT_STRING_SPLIT, SqlFn.SPLIT),
                Map.entry(Pure.AT_STRING_REVERSE_STRING, SqlFn.REVERSE_STRING),
                Map.entry(Pure.AT_STRING_ASCII, SqlFn.ASCII_CODE), Map.entry(Pure.AT_STRING_CHAR, SqlFn.CHR),
                Map.entry(Pure.AT_STRING_TO_UPPER_FIRST_CHARACTER, SqlFn.UC_FIRST),
                Map.entry(Pure.AT_STRING_TO_LOWER_FIRST_CHARACTER, SqlFn.LC_FIRST),
                Map.entry(Pure.AT_STRING_ENCODE_BASE64, SqlFn.ENCODE_BASE64),
                Map.entry(Pure.AT_STRING_LEVENSHTEIN_DISTANCE, SqlFn.LEVENSHTEIN),
                Map.entry(Pure.AT_STRING_GENERATION_GENERATE_GUID, SqlFn.GUID),
                Map.entry(Pure.AT_HASH_HASH, SqlFn.HASH), Map.entry(Pure.AT_HASH_HASH_CODE, SqlFn.HASH),
                Map.entry(Pure.AT_FLOW_COALESCE, SqlFn.COALESCE),
                // Temporal
                Map.entry(Pure.AT_DATE_TODAY, SqlFn.TODAY), Map.entry(Pure.AT_DATE_NOW, SqlFn.NOW),
                Map.entry(Pure.AT_MATH_RANDOM, SqlFn.RANDOM),

                // Lists / collections

                Map.entry(Pure.AT_MATH_MEDIAN, SqlFn.LIST_MEDIAN),

                Map.entry(Pure.AT_VARIANT_CONVERT_TO_VARIANT, SqlFn.TO_VARIANT)).entrySet()) {
            family(e.getValue(), e.getKey());
        }
        // a MIXED list's hash (track L, 2026-10-29): the hash of its elements' hashes, each element hashed in its
        // own kind -- never of a spelling
        for (com.legend.model.FunctionId f : com.legend.model.FunctionId.all(Pure.AT_HASH_HASH, Pure.AT_HASH_HASH_CODE)) {
            Rule plain = java.util.Objects.requireNonNull(RULES.get(f));
            RULES.put(f, (n, args) -> args.get(0) instanceof SqlExpr.TaggedList tl
                    ? TaggedLists.hash(tl) : plain.apply(n, args));
        }
        // toVariant of an object is its declared properties: its identity and its class are the lowering's own
        // (docs/OBJECT_IDENTITY_2026_10_20.md §3.4). Its Variant[1] of an EMPTY value is JSON's null, never SQL's
        // (S116, 2026-10-29, upstream-exact: legend-engine's DuckDB spelling of toVariant is
        // ifnull(to_json(x), 'null'::json), and the PCT pins toVariant([])->toString() = 'null'; until then lite's
        // to_json(x) alone left an empty cell under a [1] type, the DataCube's frame row with no quantity)
        for (com.legend.model.FunctionId f : Pure.AT_VARIANT_CONVERT_TO_VARIANT) {
            RULES.put(f, (n, args) -> new SqlExpr.Call(SqlFn.COALESCE, List.of(
                    new SqlExpr.Call(SqlFn.TO_VARIANT, List.of(MixedEncoding.declaredOnly(args.get(0)))),
                    new SqlExpr.Cast(new SqlExpr.StringLit("null"), SqlType.Scalar.JSON, SqlExpr.Reason.CARRIER))));
        }
        // startsWith/endsWith carry the pure [0..1]-overload guards
        // (stringExtension.pure: $source->isNotEmpty() && ...) — the
        // COMPARISON-SITE null tolerance (audit 20a H2), overriding the
        // plain-family registration above.
        for (var e : Map.of(Pure.AT_STRING_STARTS_WITH, SqlFn.STARTS_WITH,
                Pure.AT_STRING_ENDS_WITH, SqlFn.ENDS_WITH).entrySet()) {
            for (com.legend.model.FunctionId f : e.getKey()) {
                RULES.put(f, (n, args) -> NullSemantics.optionalOperandGuards(
                        n, args, new SqlExpr.Call(e.getValue(), args)));
            }
        }
        // ---- Date family (H-audit registrations bucket) ----
        // Numeric extractions ride EXTRACT with a part literal.
        for (var e : Map.of(Pure.AT_DATE_DAY_OF_YEAR, DatePart.DAY_OF_YEAR, Pure.AT_DATE_WEEK_OF_YEAR, DatePart.WEEK,
                Pure.AT_DATE_DAY_OF_WEEK_NUMBER, DatePart.ISO_DAY_OF_WEEK,
                Pure.AT_DATE_QUARTER_NUMBER, DatePart.QUARTER).entrySet()) {
            for (com.legend.model.FunctionId f : e.getKey()) {
                RULES.put(f, (n, args) -> new SqlExpr.Call(SqlFn.EXTRACT, List.of(
                        new SqlExpr.DatePartLit(e.getValue()),
                        dateArg(n.args().get(0), args.get(0)))));
            }
        }
        DateShifts.registerDayOfWeekNumber2(RULES);
        // Calendar-enum extractions: names match the Pure enum values
        // (Monday…, January… — the corpus's enum-by-name convention).
        // dayOfWeek()/month(): real pure returns calendar ENUMS (Monday…,
        // January…); the engine surface is NUMERIC (DuckDB dow: Sunday=0;
        // month 1-12) — the corpus reads both as Numbers.
        for (com.legend.model.FunctionId f : Pure.AT_DATE_DAY_OF_WEEK) {
            // real dayOfWeek():DayOfWeek — the value surface is the ENUM
            // NAME ('Saturday'), the enum-by-name convention every other
            // enum position uses (was DuckDB dow numbers, an engine-lite
            // relic the corpus no longer pins).
            RULES.put(f, (n, args) -> SqlExpr.Call.of(SqlFn.STRFTIME,
                    dateArg(n.args().get(0), args.get(0)),
                    new SqlExpr.FormatLit(java.util.List.of(com.legend.sql.DateFmt.Part.WEEKDAY_NAME))));
        }
        // month(): real pure returns the Month ENUM — the NAME ('January'),
        // same enum-by-name convention as dayOfWeek above (the engine's H2
        // emission is formatdatetime 'MMMM', the full month name; monthNumber
        // is the numeric surface and keeps EXTRACT below).
        for (com.legend.model.FunctionId f : Pure.AT_DATE_MONTH) {
            RULES.put(f, (n, args) -> SqlExpr.Call.of(SqlFn.STRFTIME,
                    dateArg(n.args().get(0), args.get(0)),
                    new SqlExpr.FormatLit(java.util.List.of(com.legend.sql.DateFmt.Part.MONTH_NAME))));
        }
        // quarter(): real pure returns the Quarter ENUM (Q1..Q4, with an
        // upstream TODO to make them numbers); the engine surface is the
        // bare integer — the corpus reads it as a Number.
        for (com.legend.model.FunctionId f : Pure.AT_DATE_QUARTER) {
            RULES.put(f, (n, args) -> new SqlExpr.Call(SqlFn.EXTRACT, List.of(
                    new SqlExpr.DatePartLit(DatePart.QUARTER),
                    dateArg(n.args().get(0), args.get(0)))));
        }
        // Truncations moved to DateShifts (the 3500-line split
        // seam) — day-grained heads carry the Date-cast carrier
        // fix there.
        DateShifts.registerTruncationRules(RULES);
        // adjust(d, n, unit) / timeBucket(d, n, unit): the DurationUnit enum
        // literal selects DuckDB's interval-constructor function.
        // typeAsDeclared: type-only assertion — the VALUE passes through
        // (the mapping's declared-type coercion emits no SQL, engine
        // parity) AND the read takes the ENGINE-COMPAT provenance tag
        // (charter §4bZ): typeAsDeclared is emitted ONLY at a declared
        // property/column kind mismatch, so this rule IS the mapping
        // seam's tag door — reconciliation tolerates the label/wire
        // disagreement for tagged reads only.
        for (com.legend.model.FunctionId f : Pure.AT_LEGEND_LITE_TYPE_AS_DECLARED) {
            RULES.put(f, (n, args) -> args.get(0));
        }
        // castAsDeclared never reaches here — the Typer types it as a
        // WIRE-flagged TypedCast (the Lowerer's cast() reads the flag)

        // id() over an ENUM VALUE is its name — exactly the stored string
        // in relation-land. Any other instance's identifier is an engine
        // runtime concept with no SQL story: loud.
        for (com.legend.model.FunctionId f : Pure.AT_META_ID) {
            RULES.put(f, (n, args) -> {
                if (n.args().get(0).info().type()
                        instanceof com.legend.compiler.element.type.Type.EnumType) {
                    return new SqlExpr.Cast(args.get(0), SqlType.Scalar.VARCHAR, SqlExpr.Reason.OPERATOR);
                }
                throw new com.legend.error.NotImplementedException(
                        "id() over a non-enum instance has no relation-land"
                                + " lowering");
            });
        }

        for (var sh : Map.of(Pure.AT_DATE_MOST_RECENT_DAY_OF_WEEK, false,
                Pure.AT_DATE_PREVIOUS_DAY_OF_WEEK, true).entrySet()) {
            for (com.legend.model.FunctionId f : sh.getKey()) {
                RULES.put(f, (n, args) -> DateShifts.dayOfWeekShift(n, args,
                        enumName(n.args().get(n.args().size() == 1 ? 0 : 1)),
                        n.args().size() == 2
                                ? dateArg(n.args().get(0), args.get(0)) : null,
                        sh.getValue()));
            }
        }
        // (the old duplicate firstDayOfWeek registration is GONE — the
        // truncation table above owns it, WITH the Date cast)
        // adjust + its TEMPORAL channel twin live with the date-shift
        // machinery (DateShifts) — the 3500-line split seam.
        DateShifts.registerAdjustRules(RULES);
        CollectionLanes.registerFirstNotNull(RULES);
        // datePart of a PARTIAL literal is the IDENTITY (a year has no finer
        // date part); full-precision values truncate to the day.
        for (com.legend.model.FunctionId f : Pure.AT_DATE_DATE_PART) {
            RULES.put(f, (n, args) -> partialPrecision(n.args().get(0)) != null
                    ? args.get(0)
                    : new SqlExpr.Call(SqlFn.DATE_TRUNC_DAY, args));
        }
        for (com.legend.model.FunctionId f : Pure.AT_DATE_TIME_BUCKET) {
            RULES.put(f, (n, args) -> {
                boolean strict = n.args().get(0).info().type()
                        == Type.Primitive.STRICT_DATE;
                // real timeBucket REJECTS sub-day units on StrictDate —
                // message verbatim (strictDate assertError family)
                if (strict) {
                    switch (enumName(n.args().get(2))) {
                        case "HOURS", "MINUTES", "SECONDS", "MILLISECONDS",
                                "MICROSECONDS", "NANOSECONDS" ->
                            throw new ModelException(
                                    LegendCompileException.Phase.LOWER,
                                    com.legend.error.CompileKind.STRICT_DATE_BUCKET_UNIT, List.of());
                        default -> { }
                    }
                }
                SqlExpr bucketed = new SqlExpr.Call(SqlFn.TIME_BUCKET, List.of(
                        new SqlExpr.DatePartLit(DateShifts.durationPart(enumName(n.args().get(2)))),
                        args.get(1), dateArg(n.args().get(0), args.get(0))));
                if (strict) {
                    return new SqlExpr.Cast(bucketed, SqlType.Scalar.DATE, SqlExpr.Reason.OPERATOR);
                }
                // The result keeps the INPUT LITERAL's print precision: a
                // 9-digit-subsecond input buckets to a 9-digit-zero result
                // (real pure preserves subsecond DIGIT COUNT; bucketed
                // subseconds are always zero). Emitted as the precision-
                // faithful STRING — the wire's date convention.
                if (n.args().get(0) instanceof TypedCDate cd
                        && cd.value() instanceof
                                PureDateLiteral.DateWithSubsecond sub) {
                    return new SqlExpr.Cast(SqlExpr.Call.of(SqlFn.CONCAT,
                            SqlExpr.Call.of(SqlFn.STRFTIME, bucketed,
                                    new SqlExpr.FormatLit(com.legend.sql.DateFmt.ISO_LOCAL)),
                            new SqlExpr.StringLit(
                                    "." + "0".repeat(sub.subsecond().length()))),
                            SqlType.Scalar.TEMPORAL_TEXT, SqlExpr.Reason.PRINT);
                }
                return bucketed;
            });
        }
        // dateDiff(d1, d2, unit): Pure semantics per unit (PCT-pinned) —
        // see dateDiffExpr.
        for (com.legend.model.FunctionId f : Pure.AT_DATE_DATE_DIFF) {
            RULES.put(f, (n, args) -> dateDiffExpr(diffPart(n.args().get(2)),
                    dateArg(n.args().get(0), args.get(0)),
                    dateArg(n.args().get(1), args.get(1))));
        }
        // Epoch conversions: toEpochValue(d, unit) IS dateDiff(epoch, d,
        // unit) for EVERY DurationUnit (real pure dateExtension); the bare
        // form is SECONDS. (The audit: non-MILLISECONDS units were silently
        // epoch seconds.)
        for (com.legend.model.FunctionId f : Pure.AT_DATE_TO_EPOCH_VALUE) {
            RULES.put(f, (n, args) -> dateDiffExpr(
                    n.args().size() > 1 ? diffPart(n.args().get(1)) : DatePart.SECOND,
                    new SqlExpr.TimestampLit("1970-01-01 00:00:00"),
                    dateArg(n.args().get(0), args.get(0))));
        }
        // fromEpochValue(n, unit) = epoch + n unit-intervals.
        for (com.legend.model.FunctionId f : Pure.AT_DATE_FROM_EPOCH_VALUE) {
            RULES.put(f, (n, args) -> new SqlExpr.Call(SqlFn.ADD_INTERVAL, List.of(
                    new SqlExpr.DatePartLit(n.args().size() > 1
                            ? DateShifts.durationPart(enumName(n.args().get(1))) : DatePart.SECOND),
                    args.get(0),
                    new SqlExpr.TimestampLit("1970-01-01 00:00:00"))));
        }
        // Day-granularity comparisons (isOnDay/isAfterDay/isOnOrAfterDay)
        // live with the date-shift machinery — the 3500-line split seam.
        DateShifts.registerDayComparisons(RULES);
        // Precision predicates: a LITERAL answers from its own written
        // precision; a column answers from its Pure type (StrictDate =
        // day precision, DateTime = SQL TIMESTAMP = full precision).
        for (var e : Map.of(
                Pure.AT_DATE_HAS_MONTH, PureDateLiteral.Precision.MONTH,
                Pure.AT_DATE_HAS_DAY, PureDateLiteral.Precision.DAY,
                Pure.AT_DATE_HAS_HOUR, PureDateLiteral.Precision.HOUR,
                Pure.AT_DATE_HAS_MINUTE, PureDateLiteral.Precision.MINUTE,
                Pure.AT_DATE_HAS_SECOND, PureDateLiteral.Precision.SECOND,
                Pure.AT_DATE_HAS_SUBSECOND, PureDateLiteral.Precision.SUBSECOND).entrySet()) {
            for (com.legend.model.FunctionId f : e.getKey()) {
                RULES.put(f, (n, args) -> {
                    // leg 7 D2 (A24/D92 retired): the answer is computed
                    // from the STAMP (datePrecision — ask the plan, never
                    // the cell) and the declared type is Boolean[1] — the
                    // carrier is Boolean UNCONDITIONALLY. The old
                    // TypedCDate fork emitted IntLit(1) for non-literal
                    // receivers under the Boolean stamp (HIR type dispatch
                    // + a silent kind default at the wire); its "engine's
                    // integer surface" justification was ungrounded — the
                    // reference has NO SQL surface for has* at all (six
                    // "No SQL translation exists" manifest rows).
                    boolean has = datePrecision(n.args().get(0)).atLeast(e.getValue());
                    return new SqlExpr.BoolLit(has);
                });
            }
        }
        for (com.legend.model.FunctionId f : Pure.AT_DATE_HAS_SUBSECOND_WITH_AT_LEAST_PRECISION) {
            RULES.put(f, (n, args) -> {
                if (!(n.args().get(1)
                        instanceof TypedCInteger i)) {
                    throw new IllegalStateException("hasSubsecondWithAtLeastPrecision"
                            + " needs a literal precision");
                }
                long p2 = i.value().longValue();
                // A LITERAL answers from its WRITTEN digit count (PCT); a
                // TIMESTAMP column is microsecond-precision.
                if (n.args().get(0) instanceof TypedCDate d
                        && d.value() instanceof PureDateLiteral.DateWithSubsecond ds) {
                    return new SqlExpr.BoolLit(ds.subsecond().length() >= p2);
                }
                return new SqlExpr.BoolLit(datePrecision(n.args().get(0))
                        .atLeast(PureDateLiteral.Precision.SUBSECOND) && p2 <= 6);
            });
        }
        // ---- Misc (registrations bucket) ----
        for (com.legend.model.FunctionId f : Pure.AT_BOOLEAN_BETWEEN) {
            // between IS the two guarded comparisons composed — every
            // operand is [0..1] and an EMPTY operand yields false, never
            // SQL NULL (C1.5a; same optionalOperandGuards the standalone
            // >=/<= rules apply). Partial-date literals pad like the
            // comparison family (dateArg).
            RULES.put(f, (n, args) -> {
                List<SqlExpr> padded = new ArrayList<>(args.size());
                for (int i = 0; i < args.size(); i++) {
                    padded.add(dateArg(n.args().get(i), args.get(i)));
                }
                return NullSemantics.optionalOperandGuards(n, padded,
                        new SqlExpr.Group(SqlExpr.Call.of(SqlFn.AND,
                                SqlExpr.Call.of(SqlFn.GREATER_EQUAL,
                                        padded.get(0), padded.get(1)),
                                SqlExpr.Call.of(SqlFn.LESS_EQUAL,
                                        padded.get(0), padded.get(2)))));
            });
        }
        for (com.legend.model.FunctionId f : Pure.AT_LANG_COMPARE) {
            RULES.put(f, (n, args) -> {
                // CROSS-KIND compare is a CONSTANT: real Compare.java orders
                // Numbers < Dates < Booleans < Strings and never coerces —
                // SQL's coercion made compare(5, '5') zero.
                int k0 = Numerics.compareKind(n.args().get(0).info().type());
                int k1 = Numerics.compareKind(n.args().get(1).info().type());
                if (k0 >= 0 && k1 >= 0 && k0 != k1) {
                    return new SqlExpr.IntLit(Integer.compare(k0, k1));
                }
                // DATE operands compare CHRONOLOGICALLY on their padded
                // TIMESTAMP comparables — the partial-date STRING carrier
                // orders '2001' > '10999' lexically. Value work is SQL
                // (strptime pads; the compiler only names the format).
                // two dates without a time compare on their day numbers, in any year (a timestamp has a range)
                SqlExpr ld = MixedEncoding.dayNumberOrNull(n.args().get(0), args.get(0));
                SqlExpr rd = MixedEncoding.dayNumberOrNull(n.args().get(1), args.get(1));
                SqlExpr lhs = ld != null && rd != null ? ld
                        : MixedEncoding.dateComparableOrSelf(n.args().get(0), args.get(0));
                SqlExpr rhs = ld != null && rd != null ? rd
                        : MixedEncoding.dateComparableOrSelf(n.args().get(1), args.get(1));
                return new SqlExpr.Case(List.of(
                        new SqlExpr.Case.When(SqlExpr.Call.of(SqlFn.LESS,
                                lhs, rhs), new SqlExpr.IntLit(-1)),
                        new SqlExpr.Case.When(SqlExpr.Call.of(SqlFn.GREATER,
                                lhs, rhs), new SqlExpr.IntLit(1))),
                        new SqlExpr.IntLit(0), SqlExpr.Reason.OPERATOR);
            });
        }
        for (com.legend.model.FunctionId f : Pure.AT_RELATIONAL_FUNCTIONS_SQL_QUERY_TO_STRING_SQL_TRUE) {
            RULES.put(f, (n, args) -> new SqlExpr.BoolLit(true));
        }
        for (com.legend.model.FunctionId f : Pure.AT_RELATIONAL_FUNCTIONS_SQL_QUERY_TO_STRING_SQL_FALSE) {
            RULES.put(f, (n, args) -> new SqlExpr.BoolLit(false));
        }
        family(SqlFn.CURRENT_USER_FN, com.legend.model.FunctionId.all(Pure.AT_RUNTIME_CURRENT_USER_ID, Pure.AT_CORE_RUNTIME_CURRENT_USER_ID));
        family(SqlFn.COT, Pure.AT_MATH_COT);
        family(SqlFn.RADIANS, Pure.AT_MATH_TO_RADIANS);
        family(SqlFn.DEGREES, Pure.AT_MATH_TO_DEGREES);
        // repeatString(s, n): an EMPTY/untyped first arg VARCHAR-casts —
        // DuckDB's binder otherwise picks the BLOB overload for a bare
        // NULL (wire BLOB under the String contract; §4bZ-V C
        // adjudication: fix-emitter, value identical)
        for (com.legend.model.FunctionId f : Pure.AT_STRING_REPEAT_STRING) {
            RULES.put(f, (n, args) -> {
                SqlExpr s0 = args.get(0);
                if (!(s0.type() instanceof com.legend.sql.TypeFact.Typed)) {
                    s0 = new SqlExpr.Cast(s0, SqlType.Scalar.VARCHAR, SqlExpr.Reason.OPERATOR);
                }
                return SqlExpr.Call.of(SqlFn.REPEAT_STR, s0, args.get(1));
            });
        }
        family(SqlFn.JARO_WINKLER, Pure.AT_STRING_JARO_WINKLER_SIMILARITY);
        // decodeBase64 accepts UNPADDED input (real pure; SQL from_base64
        // demands padding) — restore the '=' tail: literal-folded, or
        // s || repeat('=', (4 - length(s) % 4) % 4) at runtime.
        for (com.legend.model.FunctionId f : Pure.AT_STRING_DECODE_BASE64) {
            RULES.put(f, (n, args) -> {
                SqlExpr in = args.get(0);
                if (in instanceof SqlExpr.StringLit lit) {
                    String v = lit.value();
                    in = new SqlExpr.StringLit(v + "=".repeat((4 - v.length() % 4) % 4));
                } else {
                    SqlExpr pad = SqlExpr.Call.of(SqlFn.MOD,
                            SqlExpr.Call.of(SqlFn.MINUS, new SqlExpr.IntLit(4),
                                    SqlExpr.Call.of(SqlFn.MOD,
                                            SqlExpr.Call.of(SqlFn.LENGTH, in),
                                            new SqlExpr.IntLit(4))),
                            new SqlExpr.IntLit(4));
                    in = SqlExpr.Call.of(SqlFn.CONCAT, in,
                            SqlExpr.Call.of(SqlFn.REPEAT_STR,
                                    new SqlExpr.StringLit("="), pad));
                }
                return SqlExpr.Call.of(SqlFn.DECODE_BASE64, in);
            });
        }
        AsorReaders.register(RULES);
        // size(NULL list) is pure's EMPTY collection: 0, never NULL.
        // count stays OUT of these rules DELIBERATELY: the projection
        // sub-aggregation machinery owns it (the engine's group-by
        // subselect form) and dispatches via the absence — registering
        // it here hijacked testSubAggregationWithDeepAndOverlap
        // (measured 2026-08-21: 7 rows became 13).
        for (com.legend.model.FunctionId f : com.legend.model.FunctionId.all(Pure.AT_RELATION_SIZE, Pure.AT_COLLECTION_SIZE)) {
            RULES.put(f, (n, args) -> {
                // a TO-ONE value is a 0/1-element collection: 'abc'->size()
                // is 1, never len('abc') (C1.5d — the same gate its 13
                // family siblings carry; the list encoding would
                // CHAR-INDEX a lone string)
                // deletion leg: stamp decides (a designed to-one
                // ArrayLit — a List OBJECT / struct instance — counts 1
                // in pure: size of one value).
                if (isToOne(n.args().get(0))) {
                    return new SqlExpr.Case(List.of(new SqlExpr.Case.When(
                            SqlExpr.Call.of(SqlFn.IS_NULL, args.get(0)),
                            new SqlExpr.IntLit(0))), new SqlExpr.IntLit(1), SqlExpr.Reason.OPERATOR);
                }
                SqlExpr.TaggedList mixed = asTaggedList(n.args().get(0), args.get(0));   // track L
                if (mixed != null) {
                    return TaggedLists.size(mixed);
                }
                // §5 at the counting consumer (R1 instrument catch:
                // size()=2 vs at(0)='a' over [[]->first(),'a'])
                return SqlExpr.Call.of(SqlFn.COALESCE,
                        SqlExpr.Call.of(SqlFn.LIST_LENGTH,
                                CollectionLanes.compactIfValueLane(
                                        n.args().get(0), args.get(0))),
                        new SqlExpr.IntLit(0));
            });
        }
        // makeString: the Any[*] joiner. Elements stringify; an empty element
        // is skipped (the user's ruling of 2026-11-10; phase D's D1.3,
        // 2026-11-15: CELL_TEXT), legend-engine's 'TDSNull' cell the
        // compatibility edge's.
        for (com.legend.model.FunctionId f : Pure.AT_STRING_MAKE_STRING) {
            RULES.put(f, (StyledRule) (n, args, styled) -> {
                SqlExpr sep = args.size() == 2 ? args.get(1)
                        : args.size() == 4 ? args.get(2) : new SqlExpr.StringLit("");
                // LIST position, WRAP-BY-STAMP (burn-to-zero): stamps
                // are enforced-true; the h2 side is carried by the
                // CarrierStrategies list encodings (the 320 floor is
                // the referee).
                // audit §4: an HONEST [0..1] source that is empty at
                // runtime makeStrings to '' — pure's identity; the
                // 'TDSNull' spelling is the TDS CELL convention and
                // belongs to [1..1]-stamped (trust-wrapped) cell reads
                // and the many-element arm ONLY. The leak of the
                // sentinel as user data dies here.
                boolean optionalScalar = !Stamps.exactlyOne(n.args().get(0))
                        && isToOne(n.args().get(0));
                SqlExpr strs;
                SqlExpr.TaggedList mixed = asTaggedList(n.args().get(0), args.get(0));
                if (mixed != null) {
                    // a mixed list (track L): each element printed as its kind
                    strs = SqlExpr.Call.of(SqlFn.LIST_TRANSFORM, mixed.positions(),
                            new SqlExpr.Lambda(List.of("_tlp"), pureToString(styled, Type.Primitive.STRING,
                                    mixed.element(SqlExpr.Column.derived(null, "_tlp")))));
                } else {
                    SqlExpr coll = PureSql.asList(args.get(0),
                            !isToOne(n.args().get(0)));
                    SqlExpr text = PureSql.elementText(n.args().get(0), coll,
                            SqlExpr.Column.param("x", coll));
                    // an empty element: skipped by the product's join (CELL_TEXT, D1.3 2026-11-15; legend-engine's
                    // TDSNull is the edge's), '' from an honest [0..1] source
                    strs = SqlExpr.Call.of(SqlFn.LIST_TRANSFORM, coll,
                            new SqlExpr.Lambda(List.of("x"), optionalScalar
                                    ? SqlExpr.Call.of(SqlFn.COALESCE, text, new SqlExpr.StringLit(""))
                                    : SqlExpr.Call.of(SqlFn.CELL_TEXT, text)));
                }
                SqlExpr joined = SqlExpr.Call.of(SqlFn.COALESCE,
                        new SqlExpr.ReduceCollection(SqlAgg.Fn.STRING_AGG, strs,
                                List.of(sep)),
                        new SqlExpr.StringLit(""));
                if (args.size() == 4) {
                    return SqlExpr.Call.of(SqlFn.CONCAT, args.get(1),
                            SqlExpr.Call.of(SqlFn.CONCAT, joined, args.get(3)));
                }
                return joined;
            });
        }
        // joinStrings over a LIST value: (list), (list, sep), or
        // (list, prefix, sep, suffix).
        for (com.legend.model.FunctionId f : com.legend.model.FunctionId.all(Pure.AT_STRING_JOIN_STRINGS, Pure.AT_RELATION_JOIN_STRINGS)) {
            RULES.put(f, (n, args) -> {
                // VALUE position over a literal element list: the engine
                // INTERLEAVES the separator (CONCAT_JOIN; the TDS channel
                // keeps the append-form STRING_AGG below)
                if (args.size() <= 2
                        && n.args().get(0) instanceof com.legend.compiler
                                .spec.typed.TypedCollection tcol
                        && !tcol.elements().isEmpty() && args.get(0) instanceof SqlExpr.ArrayLit jal
                        // a subquery element cannot ride the list literal
                        && (tcol.elements().stream().allMatch(el ->
                                el instanceof TypedNativeCall enc
                                && com.legend.builtin.Pure.isToOneCall(enc.callee().qualifiedName()))
                            || jal.elements().stream().anyMatch(SqlProbes::containsSubquery))) {
                    List<SqlExpr> parts = new ArrayList<>();
                    for (SqlExpr el : jal.elements()) {
                        if (!parts.isEmpty() && args.size() == 2) {
                            parts.add(args.get(1));
                        }
                        parts.add(el);
                    }
                    return new SqlExpr.Call(SqlFn.CONCAT_JOIN, parts);
                }
                // a TO-ONE source IS the joined string; an EMPTY list
                // joins to '' (list_aggregate over NULL/[] is NULL).
                SqlExpr joined;
                if (Stamps.exactlyOne(n.args().get(0))) {
                    joined = args.get(0);   // stamp decides (String args)
                } else if (isToOne(n.args().get(0))) {
                    // audit §4: a runtime-empty [0..1] joins to '' —
                    // pure's empty identity, not NULL
                    joined = SqlExpr.Call.of(SqlFn.COALESCE, args.get(0),
                            new SqlExpr.StringLit(""));
                } else {
                    SqlExpr sep = args.size() == 2 ? args.get(1)
                            : args.size() == 4 ? args.get(2) : new SqlExpr.StringLit("");
                    joined = SqlExpr.Call.of(SqlFn.COALESCE,
                            new SqlExpr.ReduceCollection(SqlAgg.Fn.STRING_AGG,
                                    // empty/NULL lists conform to the
                                    // pure element's array (§4bZ-U leg 2
                                    // — the typedList door)
                                    PureSql.typedList(args.get(0),
                                            n.args().get(0).info().type()),
                                    List.of(sep)),
                            new SqlExpr.StringLit(""));
                }
                if (args.size() == 4) {
                    return SqlExpr.Call.of(SqlFn.CONCAT,
                            SqlExpr.Call.of(SqlFn.CONCAT, args.get(1), joined),
                            args.get(3));
                }
                return joined;
            });
        }
        // percentile family over LIST values; the 4-arg overload's
        // ascending/continuous flags choose the quantile flavor, and a
        // DESCENDING percentile is the 1-p quantile.
        for (com.legend.model.FunctionId f : Pure.AT_MATH_PERCENTILE) {
            RULES.put(f, (n, args) -> {
                boolean asc = true;
                boolean cont = true;
                if (n.args().size() == 4) {
                    asc = boolLiteral(n.args().get(2), "percentile ascending");
                    cont = boolLiteral(n.args().get(3), "percentile continuous");
                }
                if (cont) {
                    SqlExpr p2 = asc ? args.get(1)
                            : SqlExpr.Call.of(SqlFn.MINUS,
                                    new SqlExpr.IntLit(1), args.get(1));
                    return new SqlExpr.ReduceCollection(SqlAgg.Fn.QUANTILE_CONT,
                            args.get(0), List.of(p2));
                }
                return pureDiscretePercentile(args.get(0), args.get(1), asc);
            });
        }
        // collection sort: bare list_sort; a COMPARATOR must be a bare
        // compare over the two parameters (its argument order IS the
        // direction); a KEY function sorts {k, i, v} structs by key —
        // index second, so equal keys stay stable — then unwraps.
        for (com.legend.model.FunctionId f : com.legend.model.FunctionId.all(Pure.AT_RELATION_SORT, Pure.AT_TDS_SORT, Pure.AT_COLLECTION_SORT)) {
            RULES.put(f, (n, args) -> {
                // STAMP-READ identity: sort over <=1 values IS the
                // operand ([0..0] included: sort([]) is []) -- never a
                // relation's cells ($t.rows.values->sort()), whose [1] is the
                // relation value's multiplicity, not its cell count
                // (2026-11-03, the corpus's strictdate::testProject)
                if (Stamps.atMostOne(n.args().get(0))
                        && !(com.legend.compiler.element.type.Type.schemaView(n.args().get(0).info().type())
                                instanceof com.legend.compiler.element.type.Type.RelationType)) {
                    return args.get(0);
                }
                if (n.args().size() == 1) {
                    TypedSpec sortOperand = n.args().get(0);
                    SqlExpr sortLowered = args.get(0);
                    // a MIXED list (a tagged list, or a Number-LUB literal mix read as one): its positions ordered
                    // by its comparable (track L, 2026-10-29)
                    SqlExpr.TaggedList mixed = asTaggedList(sortOperand, sortLowered);
                    if (mixed != null) {
                        return TaggedLists.sort(mixed, "_tls");
                    }
                    // STAMP-read (pair-#4 eliminated): only many-
                    // stamped operands reach here, and a many-stamped
                    // value's SQL is a list (the invariant's contract).
                    return new SqlExpr.Call(SqlFn.LIST_SORT,
                            List.of(args.get(0)));
                }
                Boolean asc = Comparators.direction(
                        n.args().get(n.args().size() - 1));
                if (asc == null) {
                    throw new com.legend.error.NotImplementedException(
                            "sort comparators beyond a bare compare over the"
                            + " two parameters are not modeled");
                }
                if (n.args().size() == 2) {
                    return new SqlExpr.Call(
                            asc ? SqlFn.LIST_SORT : SqlFn.LIST_SORT_DESC,
                            List.of(args.get(0)));
                }
                if (!(args.get(1) instanceof SqlExpr.Lambda key)
                        || key.params().size() != 1) {
                    throw new IllegalStateException(
                            "sort expects (values, key-function, comparator)");
                }
                SqlExpr range = SqlExpr.Call.of(SqlFn.RANGE_FN,
                        new SqlExpr.IntLit(1),
                        plusOne(SqlExpr.Call.of(SqlFn.LIST_LENGTH,
                                args.get(0))));
                SqlExpr i = SqlExpr.Column.param("_st_i", range);
                SqlExpr valAt = SqlExpr.Call.of(SqlFn.LIST_GET, args.get(0), i);
                SqlExpr keyExpr = substituteRef(key.body(), key.params().get(0), valAt);
                SqlExpr idxField = asc ? i
                        : SqlExpr.Call.of(SqlFn.MINUS, new SqlExpr.IntLit(0), i);
                SqlExpr pairs = SqlExpr.Call.of(SqlFn.LIST_TRANSFORM, range,
                        new SqlExpr.Lambda(List.of("_st_i"),
                                new SqlExpr.StructLit(List.of(
                                        new SqlExpr.StructLit.Field("k", keyExpr),
                                        new SqlExpr.StructLit.Field("i", idxField),
                                        new SqlExpr.StructLit.Field("v", valAt)))));
                SqlExpr sorted = new SqlExpr.Call(
                        asc ? SqlFn.LIST_SORT : SqlFn.LIST_SORT_DESC, List.of(pairs));
                return SqlExpr.Call.of(SqlFn.LIST_TRANSFORM, sorted,
                        new SqlExpr.Lambda(List.of("_st_e"),
                                new SqlExpr.StructGet(
                                        SqlExpr.Column.param("_st_e", sorted),
                                        "v")));
            });
        }
        for (com.legend.model.FunctionId f : Pure.AT_DATE_IS_BEFORE_DAY) {
            RULES.put(f, (n, args) -> SqlExpr.Call.of(SqlFn.LESS,
                    new SqlExpr.Call(SqlFn.DATE_TRUNC_DAY,
                            List.of(dateArg(n.args().get(0), args.get(0)))),
                    new SqlExpr.Call(SqlFn.DATE_TRUNC_DAY,
                            List.of(dateArg(n.args().get(1), args.get(1))))));
        }
        for (com.legend.model.FunctionId f : Pure.AT_DATE_IS_ON_OR_BEFORE_DAY) {
            RULES.put(f, (n, args) -> SqlExpr.Call.of(SqlFn.LESS_EQUAL,
                    new SqlExpr.Call(SqlFn.DATE_TRUNC_DAY,
                            List.of(dateArg(n.args().get(0), args.get(0)))),
                    new SqlExpr.Call(SqlFn.DATE_TRUNC_DAY,
                            List.of(dateArg(n.args().get(1), args.get(1))))));
        }
        for (com.legend.model.FunctionId f : Pure.AT_MATH_TO_DECIMAL) {
            // literal folds + input-stamp-driven scale (DecimalKindRules)
            RULES.put(f, DecimalKindRules::toDecimal);
        }
        for (com.legend.model.FunctionId f : Pure.AT_LEGEND_LITE_DIVIDE_ROUND) {
            RULES.put(f, DecimalKindRules::divideRound);
        }
        for (com.legend.model.FunctionId f : Pure.AT_LEGEND_LITE_NOT_EQUAL_ANSI) {
            RULES.put(f, (n, args) -> SqlExpr.Call.of(SqlFn.NOT_EQUAL,
                    args.get(0), args.get(1)));
        }
        for (com.legend.model.FunctionId f : Pure.AT_LEGEND_LITE_TUPLE) {   // the row of a tree's leaves
            RULES.put(f, (n, args) -> TupleValue.of(args));
        }

        // Temporal EXTRACT parts: one SqlFn entry, part-name literal first.
        for (var e : Map.of(
                Pure.AT_DATE_YEAR, DatePart.YEAR, Pure.AT_DATE_MONTH_NUMBER, DatePart.MONTH,
                Pure.AT_DATE_DAY_OF_MONTH, DatePart.DAY, Pure.AT_DATE_HOUR, DatePart.HOUR,
                Pure.AT_DATE_MINUTE, DatePart.MINUTE, Pure.AT_DATE_SECOND, DatePart.SECOND).entrySet()) {
            // a PARTIAL date lacking the component RAISES real pure's
            // message ('Cannot get day of month for 2017') — statically
            // decidable from the precision; the message composes in SQL
            PureDateLiteral.Precision needed = switch (e.getValue()) {
                case MONTH -> PureDateLiteral.Precision.MONTH;
                case DAY -> PureDateLiteral.Precision.DAY;
                case HOUR -> PureDateLiteral.Precision.HOUR;
                case MINUTE -> PureDateLiteral.Precision.MINUTE;
                case SECOND -> PureDateLiteral.Precision.SECOND;
                default -> PureDateLiteral.Precision.YEAR;
            };
            String label = switch (e.getValue()) {
                case DAY -> "day of month";
                default -> e.getValue().name().toLowerCase(java.util.Locale.ROOT);
            };
            for (com.legend.model.FunctionId f : e.getKey()) {
                RULES.put(f, (n, args) -> {
                    PureDateLiteral.Precision prec =
                            datePrecisionOrUnknown(n.args().get(0));
                    if (prec != null && !prec.atLeast(needed)) {
                        // the part's label and the date, the edge's sentence's operands (D1.1): a date LITERAL its text
                        // as written (the typed node the precision was read from, as toString's rule reads it), so
                        // the site's record carries the literal; any other date the value lowered (stage B's B1, H13 §11)
                        SqlExpr literal = dateLiteralText(n.args().get(0));
                        return PureSql.raise(new SqlExpr.RaiseText(com.legend.sql.RaiseKind.DATE_PART_ABSENT,
                                List.of(new SqlExpr.StringLit(label), literal != null ? literal : args.get(0))),
                                n.pos());
                    }
                    // A PARTIAL date that HAS the component carries as its
                    // print-form string ('2015-04') — the component is a
                    // split_part read, in SQL (date_part can't bind VARCHAR).
                    Integer pp = partialPrecision(n.args().get(0));
                    if (pp != null) {
                        int field = e.getValue() == DatePart.YEAR ? 1 : 2;
                        return new SqlExpr.Cast(
                                SqlExpr.Call.of(SqlFn.SPLIT_PART, args.get(0),
                                        new SqlExpr.StringLit("-"),
                                        new SqlExpr.IntLit(field)),
                                SqlType.Scalar.BIGINT, SqlExpr.Reason.OPERATOR);
                    }
                    List<SqlExpr> withPart = new ArrayList<>();
                    withPart.add(new SqlExpr.DatePartLit(e.getValue()));
                    withPart.addAll(args);
                    return new SqlExpr.Call(SqlFn.EXTRACT, withPart);
                });
            }
        }
        // Collection min/max/sum: 1-arg = over a LIST; 2-arg = least/greatest.
        // A TO-ONE argument (sum(7), average of one value) is the IDENTITY —
        // the list encodings choke on scalars.
        for (com.legend.model.FunctionId f : com.legend.model.FunctionId.all(Pure.AT_DATE_MIN, Pure.AT_MATH_MIN, Pure.AT_COLLECTION_MIN)) {
            RULES.put(f, (n, args) -> leastOf(n, args, false));
        }
        for (com.legend.model.FunctionId f : com.legend.model.FunctionId.all(Pure.AT_DATE_MAX, Pure.AT_MATH_MAX, Pure.AT_COLLECTION_MAX)) {
            RULES.put(f, (n, args) -> greatestOf(n, args, false));
        }
        // THE SINGLETON-LIST-LITERAL RULE (burn slice 2 closed the CLASS,
        // not the instance): a TO-ONE argument is its own reduction, but a
        // SINGLETON LIST LITERAL is a LIST — the reduction of [x] is x,
        // via the list op (the minus rule's convention; witnesses
        // testAverage_Integers, testLeast_Single). DELETION LEG: the
        // ArrayLit guards are gone — the invariant makes non-designed
        // lists under to-one stamps impossible, and for the designed
        // List-OBJECT carrier the identity arm IS pure semantics
        // (first(aList) is the List, not its inner first).
        for (com.legend.model.FunctionId f : Pure.AT_MATH_SUM) {
            RULES.put(f, (n, args) -> isToOne(n.args().get(0))
                    ? args.get(0)
                    : emptyAs(SqlFn.LIST_SUM, Numerics.numList(args.get(0)), n, 0));
        }
        // round(Number[1]) RETURNS Integer (real pure) — banker's round,
        // then the integral cast the signature promises; round(x, scale)
        // keeps its operand's type.
        for (com.legend.model.FunctionId f : Pure.AT_MATH_ROUND) {
            RULES.put(f, DecimalKindRules::round);
        }
        // greatest/least/mode take ONE collection argument (real pure: values:X[*]);
        // like min/max/sum, a to-one argument is the identity and a list reduces
        // with the list encoding — SQL's variadic GREATEST/LEAST never applies.
        for (com.legend.model.FunctionId f : Pure.AT_COLLECTION_GREATEST) {
            RULES.put(f, (n, args) -> greatestElement(n, args, false));
        }
        for (com.legend.model.FunctionId f : Pure.AT_COLLECTION_LEAST) {
            RULES.put(f, (n, args) -> leastElement(n, args, false));
        }
        for (com.legend.model.FunctionId f : Pure.AT_MATH_MODE) {
            RULES.put(f, (n, args) -> {
                MixedEncoding.MixedElems mx = MixedEncoding.mixedElems(n.args().get(0), args.get(0));
                if (mx != null) {
                    // real mode.pure SORTS then folds runs: the representative
                    // is the LAST-ENCOUNTERED equal element (stable sort keeps
                    // encounter order) — the winner's last position in vals
                    SqlExpr winner = SqlExpr.Call.of(SqlFn.LIST_MODE, mx.valList());
                    SqlExpr lastPos = SqlExpr.Call.of(SqlFn.MINUS,
                            SqlExpr.Call.of(SqlFn.PLUS,
                                    SqlExpr.Call.of(SqlFn.LIST_LENGTH, mx.valList()),
                                    new SqlExpr.IntLit(1)),
                            SqlExpr.Call.of(SqlFn.LIST_POSITION,
                                    SqlExpr.Call.of(SqlFn.LIST_REVERSE, mx.valList()),
                                    winner));
                    return mx.taggedAt(lastPos, winner);
                }
                return isToOne(n.args().get(0))
                        ? args.get(0)
                        : new SqlExpr.Call(SqlFn.LIST_MODE, args);
            });
        }
        // zip(a, b) -> Pair<T,U>[*]: index over the SHORTER list (real pure
        // truncates; DuckDB's native list_zip PADS with NULL — wrong
        // semantics), each element a struct with Pair's first/second layout.
        // zip: c1-literal sides box (DEEP_AUDIT §3); ListEncodings.zip
        ListEncodings.registerZip(RULES);   // zip: the encoding's owner
        {
            for (com.legend.model.FunctionId f : com.legend.model.FunctionId.all(Pure.AT_MATH_MEAN, Pure.AT_MATH_AVERAGE)) {
                // a to-one value is its own mean but the KIND is Float
                // (pure average: Float[1]) — the bare identity kept the
                // column's INTEGER, the wrong declared kind on the wire
                // (adjudication ledger cluster 10)
                RULES.put(f, (n, args) -> isToOne(n.args().get(0))
                        ? new SqlExpr.Cast(args.get(0), SqlType.Scalar.DOUBLE, SqlExpr.Reason.OPERATOR)
                        : SqlExpr.Call.of(SqlFn.LIST_AVG, Numerics.numList(args.get(0))));
            }
        }
        // median overrides its plain-family registration: the mixed-Number
        // carrier must unwrap (json ordering is lexicographic — the wrong
        // middle) and a to-one value is its own median.
        for (com.legend.model.FunctionId f : Pure.AT_MATH_MEDIAN) {
            RULES.put(f, (n, args) -> isToOne(n.args().get(0))
                    ? args.get(0)
                    : SqlExpr.Call.of(SqlFn.LIST_MEDIAN, Numerics.numList(args.get(0))));
        }
        ScalarStats.register(RULES);   // stat reductions
        // variance(list, isBiasCorrected): true => sample, false => population.
        for (com.legend.model.FunctionId f : Pure.AT_MATH_VARIANCE) {
            RULES.put(f, (n, args) -> {
                boolean sample = n.args().size() <= 1
                        || boolLiteral(n.args().get(1), "variance isBiasCorrected");
                return new SqlExpr.ReduceCollection(
                        sample ? SqlAgg.Fn.VAR_SAMP : SqlAgg.Fn.VAR_POP,
                        Numerics.numList(args.get(0)), List.of());
            });
        }
        // first/head/last over a TO-ONE value are the IDENTITY — the list
        // encoding CHAR-INDEXES a lone string ('Doe'[1] = 'D', the at()/last()
        // trap; audit made the family uniform).
        for (com.legend.model.FunctionId f : com.legend.model.FunctionId.all(Pure.AT_RELATION_FIRST, Pure.AT_COLLECTION_FIRST, Pure.AT_COLLECTION_HEAD)) {
            RULES.put(f, (n, args) -> {
                if (isToOne(n.args().get(0))) {
                    return args.get(0);
                }
                SqlExpr.TaggedList mixed = asTaggedList(n.args().get(0), args.get(0));   // track L
                return mixed != null ? TaggedLists.first(mixed)
                        : new SqlExpr.Call(SqlFn.LIST_GET, List.of(args.get(0), new SqlExpr.IntLit(1)));
            });
        }
        for (com.legend.model.FunctionId f : com.legend.model.FunctionId.all(Pure.AT_RELATION_LAST, Pure.AT_COLLECTION_LAST)) {
            RULES.put(f, (n, args) -> {
                if (isToOne(n.args().get(0))) {
                    return args.get(0);
                }
                SqlExpr.TaggedList mixed = asTaggedList(n.args().get(0), args.get(0));   // track L
                return mixed != null ? TaggedLists.last(mixed)
                        : new SqlExpr.Call(SqlFn.LIST_GET, List.of(args.get(0), new SqlExpr.IntLit(-1)));
            });
        }
        // (the DuckDB start-clamp stays SubstringClamp, that dialect's own rewrite pass over SqlFn.SUBSTRING)
        // A3 of the compatibility program (piece 2, 2026-11-19; the user's D1, "Pure's way, LOUD, no translator";
        // register S130, S383): substring is PURE's meaning on every road -- 0-based, end-exclusive, raising out of
        // range -- one rule, FeatureRules.PURE_SUBSTRING, with or without CORRECT_SQL_SUBSTRING_INDEXING (the flag
        // selects the same rule) and for substr, its synonym; the islands and the ###Relational dynaFunctions say SQL's
        // SUBSTRING by name (sqlSubstring, below), and the legend-engine door marks or refuses a store-routed call
        for (com.legend.model.FunctionId f : Pure.AT_STRING_SUBSTRING) {
            RULES.put(f, FeatureRules.PURE_SUBSTRING);
        }
        // SQL's SUBSTRING and POSITION BY NAME (A3 of the compatibility program, PR1, 2026-11-19): the islands and the
        // ###Relational dynaFunctions write the database's meaning through these two lite-internal natives, each the
        // database's function verbatim -- the same calls the plain substring and String indexOf rules emit today, so
        // no SQL moves; Pure's own substring and indexOf are then free to take Pure's meaning (A3's PR2)
        for (com.legend.model.FunctionId f : Pure.AT_LEGEND_LITE_SQL_SUBSTRING) {
            RULES.put(f, (n, args) -> new SqlExpr.Call(SqlFn.SUBSTRING, args));
        }
        for (com.legend.model.FunctionId f : Pure.AT_LEGEND_LITE_SQL_POSITION) {
            RULES.put(f, (n, args) -> new SqlExpr.Call(SqlFn.STRPOS, args));
        }
        // substr (legend-pure 5.94.0+): in Pure a synonym of substring — the
        // engine's RELATIONAL lowering registers it separately and ALWAYS
        // corrects it (processSubstr, "needs no flag"); the platform keeps it
        // a native, never the prelude's body (which would inline to substring
        // and lose the name before lowering), with substring's one rule: Pure's
        // meaning, raising out of range (S383; the A3 review's P2-M1, 2026-11-20)
        for (com.legend.model.FunctionId f : Pure.AT_STRING_SUBSTR) {
            RULES.put(f, FeatureRules.PURE_SUBSTRING);
        }
        for (com.legend.model.FunctionId f : com.legend.model.FunctionId.all(Pure.AT_STRING_INDEX_OF, Pure.AT_COLLECTION_INDEX_OF)) {
            RULES.put(f, indexOfRule(Equalities::member));
        }
        for (com.legend.model.FunctionId f : Pure.AT_COLLECTION_AT) {
            // at(x, 0) over a TO-ONE value is the IDENTITY — the list encoding
            // would CHAR-INDEX a lone string ('Doe'[1] = 'D' in DuckDB).
            RULES.put(f, (n, args) -> {
                if (isToOne(n.args().get(0))
                        && args.get(1) instanceof SqlExpr.IntLit i && i.value() == 0) {
                    return args.get(0);
                }
                // a MIXED list (track L, 2026-10-29): the element at the position, out of bounds raising the
                // same message
                SqlExpr.TaggedList mixedAt = asTaggedList(n.args().get(0), args.get(0));
                if (mixedAt != null) {
                    return TaggedLists.at(mixedAt, args.get(1), n.args().get(0), n.pos());
                }
                // OUT-OF-BOUNDS raises pure's message in the database;
                // §5: the positional read consumes the COMPACTED carrier
                SqlExpr op = CollectionLanes.compactIfValueLane(
                        n.args().get(0), args.get(0));
                SqlExpr size = SqlExpr.Call.of(SqlFn.LIST_LENGTH, op);
                SqlExpr oob = SqlExpr.Call.of(SqlFn.OR,
                        SqlExpr.Call.of(SqlFn.GREATER_EQUAL, args.get(1), size),
                        SqlExpr.Call.of(SqlFn.LESS, args.get(1), new SqlExpr.IntLit(0)));
                // the offset and the size, the edge's sentence's operands (D1.1)
                return guarded(oob,
                        new SqlExpr.RaiseText(com.legend.sql.RaiseKind.INDEX_OUT_OF_BOUNDS,
                                List.of(args.get(1), statedSize(n.args().get(0), size))),
                        new SqlExpr.Call(SqlFn.LIST_GET,
                                List.of(op, plusOne(args.get(1)))),
                        n.pos());
            });
        }
        // list(items): the List<T> CARRIER — at SQL level the list value
        // itself (a to-one item wraps as a singleton).
        for (com.legend.model.FunctionId f : Pure.AT_COLLECTION_LIST) {
            RULES.put(f, (n, args) -> isToOne(n.args().get(0))
                    ? new SqlExpr.ArrayLit(List.of(args.get(0)))
                    : args.get(0));
        }
        // add(set, val) appends; add(set, index, val) INSERTS at the 0-based
        // index: prefix || [val] || suffix.
        for (com.legend.model.FunctionId f : CollectionLanes.collectionAddKeys()) {
            RULES.put(f, (n, args) -> {
                if (args.size() == 2) {
                    // audit §4: a to-one first operand carriers as its
                    // one-element list (list_append(VARCHAR, x) is a
                    // binder error — the missing asList wrap)
                    return new SqlExpr.Call(SqlFn.LIST_APPEND, List.of(
                            PureSql.asList(args.get(0),
                                    !isToOne(n.args().get(0))),
                            args.get(1)));
                }
                SqlExpr l = args.get(0);
                SqlExpr idx = args.get(1);
                SqlExpr inserted = SqlExpr.Call.of(SqlFn.LIST_CONCAT,
                        SqlExpr.Call.of(SqlFn.LIST_CONCAT,
                                SqlExpr.Call.of(SqlFn.LIST_SLICE, l,
                                        new SqlExpr.IntLit(1), idx),
                                new SqlExpr.ArrayLit(List.of(args.get(2)))),
                        SqlExpr.Call.of(SqlFn.LIST_SLICE, l, plusOne(idx),
                                SqlExpr.Call.of(SqlFn.LIST_LENGTH, l)));
                // An out-of-range index ERRORS (real pure) — the slice
                // recipe would silently clamp to an append (audit).
                return new SqlExpr.Case(List.of(new SqlExpr.Case.When(
                        SqlExpr.Call.of(SqlFn.GREATER, idx,
                                SqlExpr.Call.of(SqlFn.LIST_LENGTH, l)),
                        SqlExpr.Call.of(SqlFn.ERROR, new SqlExpr.RaiseText(
                                com.legend.sql.RaiseKind.INSERT_OUT_OF_BOUNDS, List.of())))),
                        inserted, SqlExpr.Reason.RAISE);
            });
        }
        // removeDuplicates: bare distinct for the plain / equality-comparator
        // forms; a CUSTOM comparator (or key + comparator) folds real pure's
        // accumulate-then-compare-against-KEPT semantics — a list_reduce over
        // singleton-wrapped elements (the accumulator IS the kept list), the
        // candidate dropped when any KEPT element satisfies eq(kept, candidate).
        for (com.legend.model.FunctionId f : Pure.AT_COLLECTION_REMOVE_DUPLICATES) {
            RULES.put(f, removeDuplicatesRule(KindFamilies.EXACT_TOGETHER));
        }
        // lite's isKind(variant, 'kind'): the database's JSON kind test, the kind a literal named as Cypher
        // names them (a kind of no such name, or not a literal, is the translator's bug: loud)
        RULES.put(com.legend.model.FunctionId.of(Pure.IS_KIND__VARIANT_0_1__STRING_1), (n, args) -> {
            if (!(args.get(1) instanceof SqlExpr.StringLit lit)) {
                throw new IllegalStateException("isKind: the kind must be a string literal, was " + args.get(1));
            }
            SqlExpr type = SqlExpr.Call.of(SqlFn.JSON_TYPE, args.get(0));
            java.util.function.Function<com.legend.sql.JsonKind, SqlExpr> is = k -> SqlExpr.Call.of(SqlFn.EQUAL,
                    type, new SqlExpr.JsonKindLit(k));
            return switch (lit.value()) {
                case "string" -> is.apply(com.legend.sql.JsonKind.STRING);
                case "boolean" -> is.apply(com.legend.sql.JsonKind.BOOLEAN);
                case "list" -> is.apply(com.legend.sql.JsonKind.ARRAY);
                case "map" -> is.apply(com.legend.sql.JsonKind.OBJECT);
                case "null" -> is.apply(com.legend.sql.JsonKind.NULL);
                case "number" -> SqlExpr.Call.of(SqlFn.OR, SqlExpr.Call.of(SqlFn.OR,
                        is.apply(com.legend.sql.JsonKind.INTEGER), is.apply(com.legend.sql.JsonKind.UNSIGNED_INTEGER)),
                        is.apply(com.legend.sql.JsonKind.FLOAT));
                default -> throw new IllegalStateException("isKind: no JSON kind named " + lit.value());
            };
        });
        // collection::distinct = removeDuplicates (real distinct.pure) —
        // registered by the EXACT collection overload key.
        RULES.put(com.legend.model.FunctionId.of(Pure.DISTINCT__T_MANY),
                // audit §4: the same to-one guard its synonym
                // removeDuplicates always had (a [0..1] value hit the
                // list-lambda binder)
                (n, args) -> {
                    if (isToOne(n.args().get(0))) {
                        return new SqlExpr.ArrayLit(List.of(args.get(0)));
                    }
                    // Variants deduplicated by equality (union too, desugared to it): only identity decides
                    // (register S401), refused by name
                    com.legend.compiler.spec.typed.VariantEquality.refuseAmong(n.args().get(0));
                    return ListEncodings.orderedDedup(args.get(0));
                });
        // print/println inside an expression (map(r|println(...))): the
        // NO-OP doctrine (BodyDriver's print arm) — the value is
        // the Nil[0] cell, NULL; the argument is pure SQL computation and
        // drops with it (effectful args cannot type into scalar position)
        for (com.legend.model.FunctionId f : Pure.AT_IO_PRINT) {
            RULES.put(f, (n, args) -> new SqlExpr.NullLit());
        }
        for (com.legend.model.FunctionId f : Pure.AT_IO_PRINTLN) {
            RULES.put(f, (n, args) -> new SqlExpr.NullLit());
        }
        // regexp family (real regex/*.pure): DuckDB regexp_* with the
        // RegexpParameter enums translated to RE2 option chars —
        // CASE_SENSITIVE 'c', CASE_INSENSITIVE 'i', MULTILINE 'm',
        // NON_NEWLINE_SENSITIVE 's' (POSIX '.' matches newline).
        // toRepresentation (Phase 4 platform native; host owner
        // PureAsserts.repr, THIS is the SQL owner): the pure-source
        // spelling — strings quote+escape, dates take the % form,
        // Decimal the D suffix, numbers/booleans their text. Statically
        // typed args emit exactly; an Any-typed arg takes the carrier's
        // best-effort text (message-position cosmetics only — pass/fail
        // never rides this).
        for (com.legend.model.FunctionId f : Pure.AT_STRING_TO_REPRESENTATION) {
            // a USER's toRepresentation: legend-pure's text, the edge's (the user's ruling of 2026-11-16, §10 item 8:
            // "refuse in product but not in compatibility"); the style's facet asked with the product's refusal (B8 (i))
            RULES.put(f, (StyledRule) (n, args, styled) -> {
                PureOnlyTexts texts = styled.pureOnly().apply(TextRefusals::representation);
                // legend-pure's representation, the edge's (C5's step A, 2026-11-17: moved from lowering.Repr)
                return texts.representation(texts.representationOf(styled, n.args().get(0).info().type(), args.get(0)));
            });
        }
        // chunk(s, n): fixed-size chunking IS the regex '.{1,n}' swept
        // globally (chunk.pure spec: 'abcdefghijklmnop'->chunk(5) =
        // abcde|fghij|klmno|p; a short string is one chunk) — the
        // pattern composes in SQL so a computed n works too. A WRITTEN size is a
        // constant, so its pattern is one too (the edition program's step 1,
        // 2026-11-26, the user's ruling of 2026-11-25 on the Pure-mode gaps: a
        // database whose regular-expression functions take a literal pattern
        // alone, SQLite's, then runs chunk(1); leaner SQL everywhere)
        for (com.legend.model.FunctionId f : Pure.AT_STRING_CHUNK) {
            RULES.put(f, (n, args) -> SqlExpr.Call.of(
                    SqlFn.REGEXP_EXTRACT_ALL, args.get(0),
                    // from 1 to 1000 alone: below 1 Pure raises and above 1000 a regular-expression engine may
                    // refuse the bound, so those sizes keep the composed form they always had (the independent
                    // audit of 2026-11-26)
                    args.get(1) instanceof SqlExpr.IntLit size && size.value() >= 1 && size.value() <= 1000
                            ? new SqlExpr.StringLit(".{1," + size.value() + "}")
                            : SqlExpr.Call.of(SqlFn.CONCAT,
                                    new SqlExpr.StringLit(".{1,"),
                                    new SqlExpr.Cast(args.get(1),
                                            com.legend.sql.SqlType.Scalar.VARCHAR, SqlExpr.Reason.OPERATOR),
                                    new SqlExpr.StringLit("}"))));
        }
        for (com.legend.model.FunctionId f : Pure.AT_STRING_REGEXP_LIKE) {
            RULES.put(f, (n, args) -> new SqlExpr.Call(SqlFn.MATCHES, List.of(
                    args.get(0),
                    n.args().size() > 2
                            ? RegexpRules.inlineFlags(args.get(1), RegexpRules.regexpFlags(n.args().get(2)))
                            : args.get(1))));
        }
        for (com.legend.model.FunctionId f : Pure.AT_STRING_REGEXP_COUNT) {
            RULES.put(f, (n, args) -> SqlExpr.Call.of(SqlFn.LIST_LENGTH,
                    RegexpRules.regexpAll(n, args, 2)));
        }
        for (com.legend.model.FunctionId f : Pure.AT_STRING_REGEXP_EXTRACT) {
            RULES.put(f, (n, args) -> {
                if (!(args.get(2) instanceof SqlExpr.BoolLit all)) {
                    throw new IllegalStateException("regexpExtract extractAll must be literal");
                }
                SqlExpr allMatches = RegexpRules.regexpAll(n, args, 3);
                // extract-one stays LIST-shaped — String[*] unnests it
                return all.value() ? allMatches
                        : SqlExpr.Call.of(SqlFn.LIST_SLICE, allMatches,
                                new SqlExpr.IntLit(1), new SqlExpr.IntLit(1));
            });
        }
        // regexpIndexOf is 0-based Matcher.start(group); no match -> -1.
        // POSITIONAL, never lexical (the audit unwound a strpos-of-match-text
        // shape that mislocated anchored/repeated matches): the position is
        // the length of the LAZY ANCHORED PREFIX group '^(.*?)P' — measured
        // by the regex engine itself, in SQL. For a group argument the
        // (static, literal) pattern splits at that group's capturing paren:
        // '^(.*?  P-before-group )( P-from-group ...' — our prefix group is
        // always #1 (the first paren), later renumbering is irrelevant.
        for (com.legend.model.FunctionId f : Pure.AT_STRING_REGEXP_INDEX_OF) {
            RULES.put(f, (n, args) -> {
                int group = 0;
                String flags = "";
                for (int i = 2; i < n.args().size(); i++) {
                    if (args.get(i) instanceof SqlExpr.IntLit g) {
                        group = (int) g.value();
                    } else {
                        flags = RegexpRules.regexpFlags(n.args().get(i));
                    }
                }
                if (!(args.get(1) instanceof SqlExpr.StringLit pat)) {
                    if (group > 0) {
                        throw new IllegalStateException("regexpIndexOf with a group"
                                + " needs a literal pattern (the pattern splits at"
                                + " the group's paren statically)");
                    }
                }
                String p = args.get(1) instanceof SqlExpr.StringLit lit ? lit.value() : null;
                String before = "", from = null;
                if (group > 0) {
                    // gate-found NPE: a NON-LITERAL pattern with group > 0
                    // reached capturingParen(null, ...) — the paren split
                    // needs the literal text; wall instead of NPE
                    if (p == null) {
                        throw new com.legend.error.NotImplementedException(
                                "regexp group extraction over a non-literal"
                                + " pattern is not supported");
                    }
                    int idx = RegexpRules.capturingParen(p, group);
                    before = p.substring(0, idx);
                    from = p.substring(idx);
                }
                SqlExpr prefixPattern = p != null
                        ? new SqlExpr.StringLit("(?s)^((?:.*?)" + before + ")"
                                + (from != null ? from : "(?:" + p + ")"))
                        : cat(new SqlExpr.StringLit("(?s)^((?:.*?))(?:"),
                                args.get(1), new SqlExpr.StringLit(")"));
                SqlExpr prefix = new SqlExpr.Call(SqlFn.REGEXP_EXTRACT, List.of(
                        args.get(0), RegexpRules.inlineFlags(prefixPattern, flags),
                        new SqlExpr.IntLit(1)));
                // a match where the GROUP did not participate is -1 in real
                // pure (Matcher.start(group)); regexp_extract yields '' there
                SqlExpr matched = SqlExpr.Call.of(SqlFn.LIST_GET,
                        RegexpRules.regexpAll(n, args, 2), new SqlExpr.IntLit(1));
                return new SqlExpr.Case(
                        List.of(new SqlExpr.Case.When(
                                SqlExpr.Call.of(SqlFn.OR,
                                        SqlExpr.Call.of(SqlFn.IS_NULL, matched),
                                        SqlExpr.Call.of(SqlFn.IS_NULL, prefix)),
                                new SqlExpr.IntLit(-1))),
                        SqlExpr.Call.of(SqlFn.LENGTH, prefix), SqlExpr.Reason.OPERATOR);
            });
        }
        for (com.legend.model.FunctionId f : Pure.AT_STRING_REGEXP_REPLACE) {
            RULES.put(f, (n, args) -> {
                if (!(args.get(3) instanceof SqlExpr.BoolLit all)) {
                    throw new IllegalStateException("regexpReplace replaceAll must be literal");
                }
                String flags = n.args().size() > 4 ? RegexpRules.regexpFlags(n.args().get(4)) : "";
                SqlExpr pattern = RegexpRules.inlineFlags(args.get(1), flags);
                // 'g' (global) is a true OPTION, not an inline flag
                return new SqlExpr.Call(SqlFn.REGEXP_REPLACE, List.of(
                        args.get(0), pattern, args.get(2),
                        new SqlExpr.StringLit(all.value() ? "g" : "")));
            });
        }
        // lpad/rpad: an EMPTY pad char returns the subject unchanged (real
        // testLpadEmptyChar) — DuckDB raises 'Insufficient padding' instead.
        for (var pad : Map.of(Pure.AT_STRING_LPAD, SqlFn.LPAD,
                Pure.AT_STRING_RPAD, SqlFn.RPAD).entrySet()) {
            SqlFn padFn = pad.getValue();
            for (com.legend.model.FunctionId f : pad.getKey()) {
                RULES.put(f, (n, args) ->
                        args.size() == 3 && args.get(2) instanceof SqlExpr.StringLit lit
                                && lit.value().isEmpty()
                        ? args.get(0)
                        : new SqlExpr.Call(padFn, args));
            }
        }
        // ---- Map<U,V>: the DuckDB MAP carrier ----
        // pair(a,b) travels as STRUCT(first, second) — map_from_entries
        // takes exactly that shape.
        RULES.put(com.legend.model.FunctionId.of(Pure.PAIR__U_1__V_1), (n, args) -> MixedEncoding.pairStruct(n.info().type(),
                args.get(0), n.args().get(0).info().type(), args.get(1), n.args().get(1).info().type()));
        for (com.legend.model.FunctionId f : Pure.AT_COLLECTION_NEW_MAP) {
            RULES.put(f, (n, args) -> mapFromPairs(n, args.get(0)));
        }
        for (com.legend.model.FunctionId f : Pure.AT_COLLECTION_PUT) {
            // both operands cast to the RESOLVED map type — DuckDB's
            // map_concat rejects INTEGER-vs-BIGINT value mismatches
            RULES.put(f, (n, args) -> SqlExpr.Call.of(SqlFn.MAP_CONCAT,
                    castToMapType(n, args.get(0)),
                    castToMapType(n, SqlExpr.Call.of(SqlFn.MAP_FROM_LISTS,
                            new SqlExpr.ArrayLit(List.of(args.get(1))),
                            new SqlExpr.ArrayLit(List.of(args.get(2)))))));
        }
        for (com.legend.model.FunctionId f : Pure.AT_COLLECTION_PUT_ALL) {
            RULES.put(f, (n, args) -> {
                boolean mapArg = PlatformTypes
                        .isMapCarrier(n.args().get(1).info().type());
                SqlExpr other = mapArg ? args.get(1) : mapFromPairs(n, args.get(1));
                return SqlExpr.Call.of(SqlFn.MAP_CONCAT,
                        castToMapType(n, args.get(0)), castToMapType(n, other));
            });
        }
        for (com.legend.model.FunctionId f : Pure.AT_COLLECTION_KEYS) {
            RULES.put(f, (n, args) -> SqlExpr.Call.of(SqlFn.MAP_KEYS, args.get(0)));
        }
        for (com.legend.model.FunctionId f : Pure.AT_COLLECTION_VALUES) {
            RULES.put(f, (n, args) -> SqlExpr.Call.of(SqlFn.MAP_VALUES, args.get(0)));
        }
        // get: the MAP overload only — the bare-name set is shared with
        // variant get(v, key), whose rule is registered separately above.
        RULES.put(com.legend.model.FunctionId.of(Pure.MAP_GET__MAP_1__U_1), (n, args) ->
                SqlExpr.Call.of(SqlFn.LIST_GET,
                        SqlExpr.Call.of(SqlFn.MAP_EXTRACT, args.get(0), args.get(1)),
                        new SqlExpr.IntLit(1)));
        ListRules.register(RULES);
        // DOMAIN guards RAISED IN SQL with real pure's messages (error()
        // runs in the database — literal AND runtime values alike).
        for (com.legend.model.FunctionId f : Pure.AT_MATH_SQRT) {
            RULES.put(f, (StyledRule) (n, args, styled) -> {
                SqlExpr x = new SqlExpr.Cast(args.get(0), SqlType.Scalar.DOUBLE, SqlExpr.Reason.OPERATOR);
                return guarded(n,
                        SqlExpr.Call.of(SqlFn.LESS, x, new SqlExpr.IntLit(0)),
                        // the value, the edge's sentence's operand, printed there as Pure prints a Float (D1.1)
                        new SqlExpr.RaiseText(com.legend.sql.RaiseKind.SQRT_OF_NEGATIVE, List.of(args.get(0))),
                        SqlExpr.Call.of(SqlFn.SQRT, args.get(0)), styled);
            });
        }
        // acos and asin outside [-1, 1] RAISE, as legend-pure does ("Unable to compute acos of 2.0"; the user's ruling
        // of 2026-11-25, register S119 reopened for these two: until then the database's NaN, or its own refusal where
        // it holds none). The condition is the database's, over the row's value. A door whose table does not write
        // the check (legend-engine's, inside a store query: its SQL is the bare function, extensionDefaults.pure
        // 'acos(%s)') keeps the function alone, whose dialect arm answers NaN as legend-engine's H2 does, or refuses
        // where the database holds none (register S138); outside a store query its own Java raises as Pure does, and
        // the check is written (the planner's stamp).
        for (var trig : List.of(Map.entry(Pure.AT_MATH_ACOS, SqlFn.ACOS), Map.entry(Pure.AT_MATH_ASIN, SqlFn.ASIN))) {
            SqlFn fn = trig.getValue();
            SqlFn inDomain = fn == SqlFn.ACOS ? SqlFn.ACOS_IN_DOMAIN : SqlFn.ASIN_IN_DOMAIN;
            String label = fn == SqlFn.ACOS ? "acos" : "asin";
            for (com.legend.model.FunctionId f : trig.getKey()) {
                RULES.put(f, (StyledRule) (n, args, styled) -> {
                    // the argument as it is: abs and the comparison with 1 read an Integer, a Decimal and a Float alike,
                    // so no cast is written (the local gate's cast census, 2026-11-26: a cast to DOUBLE here was eight
                    // more operator casts on every database, for the same answer)
                    SqlExpr x = args.get(0);
                    SqlExpr.RaiseText words = new SqlExpr.RaiseText(com.legend.sql.RaiseKind.INVERSE_TRIG_OUT_OF_DOMAIN,
                            List.of(new SqlExpr.StringLit(label), args.get(0)));
                    // checked, the function alone (its argument is within the domain); plain, the function with its
                    // dialect's own answer outside the domain
                    return styled.edition().checks(words.kind(), n)
                            ? guarded(SqlExpr.Call.of(SqlFn.GREATER, SqlExpr.Call.of(SqlFn.ABS, x),
                                    new SqlExpr.IntLit(1)), words, SqlExpr.Call.of(inDomain, args.get(0)))
                            : SqlExpr.Call.of(fn, args.get(0));
                });
            }
        }
        family(SqlFn.BIT_NOT, Pure.AT_MATH_BIT_NOT);
        // formatDate(date, Strict/DateTimeFormat): the two real ISO forms.
        for (com.legend.model.FunctionId f : Pure.AT_DATE_FORMAT_DATE) {
            RULES.put(f, (n, args) -> switch (enumName(n.args().get(1))) {
                case "ISO8601" -> SqlExpr.Call.of(SqlFn.STRFTIME, args.get(0),
                        new SqlExpr.FormatLit(com.legend.sql.DateFmt.DATE));
                // 9-digit nanos. A LITERAL prints its own WRITTEN subsecond
                // digits right-padded to 9 (static text — digits beyond the
                // TIMESTAMP carrier's 6 exist only in literals). A runtime
                // value holds at most 6 subsecond digits, so %f + '000' is
                // EXACT for everything the carrier can represent (audit:
                // the pad is faithful, not fabricated — but only because
                // the literal path takes the written digits first).
                case "ISO8601_NanoSecondPrecision" -> {
                    if (n.args().get(0) instanceof TypedCDate cd
                            && cd.value() instanceof
                                    PureDateLiteral.DateWithSubsecond sub
                            && sub.subsecond().length() > 6) {
                        String nanos = (sub.subsecond() + "000000000").substring(0, 9);
                        yield SqlExpr.Call.of(SqlFn.CONCAT,
                                SqlExpr.Call.of(SqlFn.STRFTIME, args.get(0),
                                        new SqlExpr.FormatLit(com.legend.sql.DateFmt.ISO_DOT)),
                                new SqlExpr.StringLit(nanos));
                    }
                    yield SqlExpr.Call.of(SqlFn.CONCAT,
                            SqlExpr.Call.of(SqlFn.STRFTIME, args.get(0),
                                    new SqlExpr.FormatLit(com.legend.sql.DateFmt.ISO_MICRO)),
                            new SqlExpr.StringLit("000"));
                }
                default -> throw new IllegalStateException(
                        "unsupported date format " + enumName(n.args().get(1)));
            });
        }
        JsonLane.register(RULES);   // fromJson + meta::json: the variant lane
        ListEncodings.registerConcatenate(RULES);
        // tail/init of a TO-ONE value = EMPTY (all-but-first/-last of 1).
        for (com.legend.model.FunctionId f : Pure.AT_COLLECTION_TAIL) {
            RULES.put(f, (n, args) -> args.get(0) instanceof SqlExpr.NullLit
                    || (isToOne(n.args().get(0)))
                    ? new SqlExpr.NullLit()
                    : new SqlExpr.Call(SqlFn.LIST_TAIL, args));
        }
        for (com.legend.model.FunctionId f : Pure.AT_COLLECTION_INIT) {
            RULES.put(f, (n, args) -> args.get(0) instanceof SqlExpr.NullLit
                    || (isToOne(n.args().get(0)))
                    ? new SqlExpr.NullLit()
                    : new SqlExpr.Call(SqlFn.LIST_INIT, args));
        }
        // reverse(T[*]): the list reversed; a to-one value is its own reverse.
        for (com.legend.model.FunctionId f : Pure.AT_COLLECTION_REVERSE) {
            // <=1 values reverse to themselves ([0..0] included).
            RULES.put(f, (n, args) -> Stamps.atMostOne(n.args().get(0))
                    ? args.get(0)
                    : args.get(0) instanceof SqlExpr.TaggedList tl ? TaggedLists.reverse(tl)   // track L
                    : new SqlExpr.Call(SqlFn.LIST_REVERSE, args));
        }
        // type(x): real pure returns THE Type instance ('Integer', not
        // DuckDB's 'INTEGER'). A CONCRETE static type is the runtime type —
        // emit its pure name; the wire resolves it to the canonical Type
        // instance (assertIs checks identity). Abstract statics (Number,
        // Date, Any) fall back to DuckDB's typeof — honest, still a name.
        for (com.legend.model.FunctionId f : Pure.AT_META_TYPE) {
            RULES.put(f, (n, args) -> {
                Type t = n.args().get(0).info().type();
                String name = switch (t) {
                    case Type.Primitive p when p != Type.Primitive.NUMBER
                            && p != Type.Primitive.DATE ->
                            p.qualifiedName().substring(p.qualifiedName().lastIndexOf(':') + 1);
                    case Type.PrecisionDecimal ignored -> "Decimal";
                    // Any's path is the static type, never the value's (S341, 2026-11-13: [1, 'a']->map(x|$x->type())
                    // answered Any's path for each element)
                    case Type.ClassType ct when PlatformTypes.isAny(ct) -> null;
                    case Type.ClassType ct -> ct.fqn();
                    case Type.EnumType et -> et.fqn();
                    case Type.GenericType g -> g.rawFqn();
                    default -> null;
                };
                // a value whose kind is decided at run time (statically Any, Number or Date): no form yet -- refused
                // by name (S341, awaiting the user's ruling; legend-engine refuses type() at planning in every form).
                // Until then the database's TYPEOF answered its own type name (DuckDB 'JSON' for a mixed element)
                if (name == null) {
                    throw new NotImplementedException("type() of a value whose kind is decided at run time (statically "
                            + t.typeName() + ") has no form yet (S341)");
                }
                return new SqlExpr.StringLit(name);
            });
        }
        // minBy/maxBy(values, keys[, count]): sort {k,v} structs by key (list
        // sort over structs orders by the FIRST field), take the head or the
        // top count, then unwrap the values.
        for (var by : Map.of(Pure.AT_MATH_MIN_BY, true,
                Pure.AT_MATH_MAX_BY, false).entrySet()) {
            boolean asc = by.getValue();
            String name = asc ? "minBy" : "maxBy";
            for (com.legend.model.FunctionId f : by.getKey()) {
                RULES.put(f, (n, args) -> {
                    if (args.size() < 2) {
                        throw new IllegalStateException(name
                                + " expects (values, key-function|keys[, count]) here");
                    }
                    // Pair BY INDEX for both forms so ties resolve to the
                    // FIRST occurrence (real pure): the middle sort field is
                    // the original position — negated under the descending
                    // sort so ties still come out first-occurrence.
                    SqlExpr range = SqlExpr.Call.of(SqlFn.RANGE_FN,
                            new SqlExpr.IntLit(1),
                            plusOne(SqlExpr.Call.of(SqlFn.LIST_LENGTH,
                                    args.get(0))));
                    SqlExpr i = SqlExpr.Column.param("_by_i", range);
                    SqlExpr valAt = SqlExpr.Call.of(SqlFn.LIST_GET, args.get(0), i);
                    // upstream's maxBy/minBy(values, keys[, n]): the keys are a
                    // parallel collection (never a key function — that was ours)
                    SqlExpr keyExpr = SqlExpr.Call.of(SqlFn.LIST_GET, args.get(1), i);
                    SqlExpr idxField = asc ? i
                            : SqlExpr.Call.of(SqlFn.MINUS, new SqlExpr.IntLit(0), i);
                    SqlExpr pairs = SqlExpr.Call.of(SqlFn.LIST_TRANSFORM, range,
                            new SqlExpr.Lambda(List.of("_by_i"),
                                    new SqlExpr.StructLit(List.of(
                                            new SqlExpr.StructLit.Field("k", keyExpr),
                                            new SqlExpr.StructLit.Field("i", idxField),
                                            new SqlExpr.StructLit.Field("v", valAt)))));
                    SqlExpr sorted = new SqlExpr.Call(
                            asc ? SqlFn.LIST_SORT : SqlFn.LIST_SORT_DESC, List.of(pairs));
                    if (args.size() == 3) {
                        String e = "_by_e";
                        SqlExpr sliced = SqlExpr.Call.of(SqlFn.LIST_SLICE,
                                sorted, new SqlExpr.IntLit(1), args.get(2));
                        return SqlExpr.Call.of(SqlFn.LIST_TRANSFORM, sliced,
                                new SqlExpr.Lambda(List.of(e),
                                        new SqlExpr.StructGet(
                                                SqlExpr.Column.param(e, sliced),
                                                "v")));
                    }
                    return new SqlExpr.StructGet(
                            SqlExpr.Call.of(SqlFn.LIST_GET, sorted, new SqlExpr.IntLit(1)), "v");
                });
            }
        }
        // removeDuplicatesBy(values, key): keep each key's FIRST occurrence —
        // an element survives iff the first position of its key is its own.
        for (com.legend.model.FunctionId f : Pure.AT_COLLECTION_REMOVE_DUPLICATES_BY) {
            RULES.put(f, (n, args) -> {
                if (!(args.get(1) instanceof SqlExpr.Lambda key && key.params().size() == 1)) {
                    throw new IllegalStateException(
                            "removeDuplicatesBy expects (values, key-function)");
                }
                if (n.args().get(1) instanceof com.legend.compiler.spec.typed.TypedLambda k && !k.body().isEmpty()) {
                    // Variant keys compared by equality: only identity decides (register S401), refused by name
                    com.legend.compiler.spec.typed.VariantEquality.refuseAmong(k.body().get(k.body().size() - 1));
                }
                SqlExpr.TaggedList mixed = asTaggedList(n.args().get(0), args.get(0));
                if (mixed != null) {
                    return TaggedLists.dedupBy(mixed, key);   // track L: the key over the element at each position
                }
                String x = key.params().get(0);
                SqlExpr keys = SqlExpr.Call.of(SqlFn.LIST_TRANSFORM,
                        args.get(0), SqlExpr.Lambda.bind(key, args.get(0)));
                return SqlExpr.Call.of(SqlFn.LIST_FILTER, args.get(0),
                        new SqlExpr.Lambda(List.of(x, "_rd_i"),
                                SqlExpr.Call.of(SqlFn.EQUAL,
                                        SqlExpr.Call.of(SqlFn.LIST_POSITION, keys, key.body()),
                                        SqlExpr.Column.derived(null, "_rd_i"))));
            });
        }
        // corr/covarPopulation/covarSample over two LISTS: the paired-unnest
        // subquery recipe — (SELECT CORR(a, b) FROM (SELECT unnest(x) AS a,
        // unnest(y) AS b)); DuckDB zips parallel select-list unnests.
        for (var e : Map.of(Pure.AT_MATH_CORR, SqlAgg.Fn.CORR,
                Pure.AT_MATH_COVAR_POPULATION, SqlAgg.Fn.COVAR_POP,
                Pure.AT_MATH_COVAR_SAMPLE, SqlAgg.Fn.COVAR_SAMP).entrySet()) {
            for (com.legend.model.FunctionId f : e.getKey()) {
                RULES.put(f, (n, args) -> {
                    if (args.size() != 2) {
                        throw new IllegalStateException(e.getKey()
                                + " expects two value lists in scalar position");
                    }
                    // An EMPTY side has no pairs: the statistic is empty
                    // (NULL) — and unnest(NULL) can't correlate anyway.
                    if (args.get(0) instanceof SqlExpr.NullLit
                            || args.get(1) instanceof SqlExpr.NullLit) {
                        return new SqlExpr.NullLit();
                    }
                    // A TO-ONE side is the single-element list ([1] fits
                    // Number[*]) — unnest needs the list shape.
                    // deletion leg: the stamp decides the wrap (a
                    // many-stamped scalar or to-one list would have
                    // thrown at the funnel; Number sides carry no
                    // designed ArrayLit).
                    SqlExpr xs = Numerics.numList(n.args().get(0).info().multiplicity().isMany()
                            ? args.get(0) : new SqlExpr.ArrayLit(List.of(args.get(0))));
                    SqlExpr ys = Numerics.numList(n.args().get(1).info().multiplicity().isMany()
                            ? args.get(1) : new SqlExpr.ArrayLit(List.of(args.get(1))));
                    var inner = new SqlSelect(List.of(
                            new SqlSelect.Projection(
                                    SqlExpr.Call.of(SqlFn.UNNEST, xs), "a", null),
                            new SqlSelect.Projection(
                                    SqlExpr.Call.of(SqlFn.UNNEST, ys), "b", null)),
                            false, new com.legend.sql.SqlSource.Dual(), null,
                            List.of(), null, null, List.of(), null, null,
                            List.of());
                    var outer = new SqlSelect(List.of(
                            new SqlSelect.Projection(
                                    // the pair's columns qualified by the subselect's alias: a target that
                                    // keeps a subselect's row under its alias (MongoDb) reads them there
                                    new SqlAgg.Reducer(e.getValue(),
                                            List.of(SqlExpr.Column.derived("_uz", "a"),
                                                    SqlExpr.Column.derived("_uz", "b")), false, java.util.List.of()),
                                    null, null)),
                            false, new SqlSource.Subselect(inner, "_uz", null),
                            null, List.of(), null, null, List.of(), null, null, List.of());
                    // MISMATCHED lengths would zip-pad with NULLs and the
                    // reducer would silently drop the unpaired tail (audit:
                    // corr([1,2,3],[2,4]) said 1.0) — unpaired data is LOUD.
                    // (the guard measures the WRAPPED sides — a to-one side
                    // is a 1-element list, never a bare scalar under len())
                    return new SqlExpr.Case(List.of(new SqlExpr.Case.When(
                            SqlExpr.Call.of(SqlFn.NOT_EQUAL,
                                    SqlExpr.Call.of(SqlFn.LIST_LENGTH, xs),
                                    SqlExpr.Call.of(SqlFn.LIST_LENGTH, ys)),
                            // the native's path, as the catalog names its operand (the BE audit 5's L4, 2026-11-21:
                            // until then its overloads' ids, a Java list's text)
                            SqlExpr.Call.of(SqlFn.ERROR, SqlExpr.RaiseText.placed(
                                    com.legend.sql.RaiseKind.LIST_LENGTHS_DIFFER, n.callee().qualifiedName())))),
                            new SqlExpr.ScalarSubquery(outer), SqlExpr.Reason.RAISE);
                });
            }
        }
        // find(coll, pred): the FIRST satisfying element, [0..1] — filter, then head.
        for (com.legend.model.FunctionId f : Pure.AT_COLLECTION_FIND) {
            RULES.put(f, (n, args) -> new SqlExpr.Call(SqlFn.LIST_GET, List.of(
                    new SqlExpr.Call(SqlFn.LIST_FILTER, args), new SqlExpr.IntLit(1))));
        }
        for (com.legend.model.FunctionId f : Pure.AT_STRING_SPLIT_PART) {
            RULES.put(f, (n, args) -> {
                // An EMPTY delimiter never splits: index 0 IS the whole
                // string (PCT; SQL split_part('', …) returns '' instead).
                if (args.get(1) instanceof SqlExpr.StringLit d && d.value().isEmpty()) {
                    return args.get(2) instanceof SqlExpr.IntLit i && i.value() == 0
                            ? args.get(0) : new SqlExpr.NullLit();
                }
                // Pure's meaning (SqlFn.PURE_SPLIT_PART), not SQL split_part's
                return SqlExpr.Call.of(SqlFn.PURE_SPLIT_PART, args.get(0), args.get(1),
                        plusOne(args.get(2)));
            });
        }
        // contains on a TO-ONE STRING: strpos > 0. A String[*] source is a
        // LIST of strings — list containment, not substring search (the
        // to-one gate; audit: ['x','y']->contains('x') hit strpos).
        for (com.legend.model.FunctionId f : Pure.AT_COLLECTION_UNIQUE_VALUE_ONLY) {
            RULES.put(f, (n, args) -> DateShifts.uniqueValueOnly(args));
        }
        StringPredicates.register(RULES);   // isAlphaNumeric (character-class predicates)
        for (com.legend.model.FunctionId f : com.legend.model.FunctionId.all(Pure.AT_COLLECTION_CONTAINS, Pure.AT_STRING_CONTAINS)) {
            RULES.put(f, containsRule(KindFamilies.EXACT_TOGETHER, Equalities::member));
        }
        // format('%s...', [args]) -> printf(fmt, args...): the array spreads.
        // Two directives printf cannot honor rewrite to %s over a literal
        // format string: %t{javaDatePattern} formats its date argument
        // (strftime, pattern converted), and bare %f is pure's MINIMAL float
        // repr, not printf's fixed six decimals.
        for (com.legend.model.FunctionId f : Pure.AT_STRING_FORMAT) {
            RULES.put(f, (StyledRule) (n, args, styled) -> {
                List<SqlExpr> spread = new ArrayList<>();
                spread.add(args.get(0));
                // typed elements ride along so %s can print CLASS-typed
                // values (Pair -> '<f, s>') by their STATIC type
                List<TypedSpec> typedElems =
                        n.args().get(1) instanceof TypedCollection tc
                                ? tc.elements() : List.of(n.args().get(1));
                SqlExpr argColl = args.get(1);
                if (argColl instanceof SqlExpr.TaggedList tla) {
                    // a MIXED argument list is a tagged list (track L): each argument its own value, in its kind
                    List<SqlExpr.Tagged.Candidate> elements = tla.literalElements();
                    if (elements == null) {
                        throw new com.legend.error.NotImplementedException("format over a computed mixed list:"
                                + " not lowered (its arguments are not literals)");
                    }
                    argColl = new SqlExpr.ArrayLit(elements.stream().map(SqlExpr.Tagged.Candidate::value).toList());
                }
                if (argColl instanceof SqlExpr.ArrayLit arr) {
                    // A MIXED argument list arrives variant-wrapped (its LUB
                    // is Any) — printf wants the raw values back, each
                    // substitution slot carries its own kind already.
                    for (int i = 0; i < arr.elements().size(); i++) {
                        spread.add(MixedEncoding.unwrapVariant(
                                arr.elements().get(i)));
                    }
                } else {
                    spread.add(argColl);
                }
                if (spread.get(0) instanceof SqlExpr.StringLit fmt) {
                    rewriteFormatDirectives(fmt.value(), spread, typedElems, styled);
                }
                return new SqlExpr.Call(SqlFn.FORMAT, spread);
            });
        }
        // REAL pure hash(text, HashType.X): the enum value picks the digest
        // (the relational md5/sha dynafunctions translate here — the lite
        // md5/sha natives are gone).
        for (com.legend.model.FunctionId f : Pure.AT_HASH_HASH) {
            RULES.put(f, (n, args) -> {
                if (!(n.args().get(1) instanceof TypedEnumValue ev)) {
                    throw new IllegalStateException("hash(text, hashType) needs a HashType literal");
                }
                SqlFn digest = switch (ev.value()) {
                    case "MD5" -> SqlFn.MD5;
                    case "SHA1" -> SqlFn.SHA1;
                    case "SHA256" -> SqlFn.SHA256;
                    default -> throw new IllegalStateException(
                            "unknown HashType." + ev.value());
                };
                return new SqlExpr.Call(digest, List.of(args.get(0)));
            });
        }

        // Parses and toString are CASTS (the Type rides the IR).
        // toString of a DATETIME prints Pure's ISO form
        // (2014-01-01T00:00:00.000+0000) — SQL's VARCHAR cast uses a space
        // separator and no offset. Other types keep the plain cast.
        for (com.legend.model.FunctionId f : com.legend.model.FunctionId.all(Pure.AT_RELATION_TO_STRING, Pure.AT_STRING_TO_STRING)) {
            RULES.put(f, (StyledRule) (n, args, styled) -> {
                Type t = n.args().get(0).info().type();
                // A LATE-BOUND grid cell read (Phase 1c) is PHYSICAL —
                // present it as the map-binder scalar cell (the
                // single-cell collapse convention below)
                if (com.legend.compiler.spec.typed.TypedRawSqlRelation
                        .lateBoundCellRead(n.args().get(0)) != null) {
                    t = new Type.RelationType(java.util.List.of(
                            Type.RelationType.trustedColumn(
                                    com.legend.sql.SqlSelect.SYNTH_MAP_COL)));
                }
                // a DateTime's text, the style's two-form text (the audit's K15, 2026-11-17): the product's lite's
                // (D1.2, 2026-11-15: ISO 8601 with Z), the value alone; the edge's legend-pure's print form, a literal at
                // its written precision (%2014-01-01T00:00:00.00 prints '.00' there, which no timestamp carrier retains)
                if (t == Type.Primitive.DATE_TIME) {
                    return dateTimeOf(styled, n.args().get(0), args.get(0));
                }
                // any other date literal's text is fully static: as written
                SqlExpr lit = dateLiteralText(n.args().get(0));
                if (lit != null) {
                    return lit;
                }
                if (t == Type.Primitive.FLOAT) {
                    return floatRepr(args.get(0));
                }
                return pureToString(styled, t, args.get(0));
            });
        }
        // hasSameElements: answered as a query's last statement (planner.RootComparison); its rule here is the refusal
        // every other position gets (the lowering refuses it before its sides are lowered, Lowerer.scalarInner)
        for (com.legend.model.FunctionId f : Pure.AT_LEGEND_LITE_HAS_SAME_ELEMENTS) {
            RULES.put(f, (n, args) -> {
                throw hasSameElementsInsideAnExpression();
            });
        }
        // isDistinctFrom (DEEP_AUDIT §5k) = SQL IS DISTINCT FROM; pure's 1-arg isDistinct
        // = the ALL_DISTINCT semantic node (a blanket family() once routed it here — AIOOBE)
        for (com.legend.model.FunctionId f : Pure.AT_LEGEND_LITE_IS_DISTINCT_FROM) {
            RULES.put(f, (n, args) ->
                    new SqlExpr.Call(SqlFn.IS_DISTINCT_FROM, args));
        }
        for (com.legend.model.FunctionId f : com.legend.model.FunctionId.ofAll(Pure.IS_DISTINCT__T_MANY)) {
            RULES.put(f, (n, args) -> {
                if (isToOne(n.args().get(0))) {
                    return new SqlExpr.BoolLit(true);
                }
                // Variants compared by equality: only identity decides (register S401), refused by name
                com.legend.compiler.spec.typed.VariantEquality.refuseAmong(n.args().get(0));
                return SqlExpr.Call.of(SqlFn.ALL_DISTINCT, PureSql.asList(args.get(0),
                        !CollectionLanes.c1Literal(n.args().get(0))));
            });
        }
        // parseInteger is 64-BIT (PCT pins Long.MIN/MAX round-trips) —
        // the SqlFn.PARSE_INT semantic entry lets each dialect spell it:
        // BIGINT cast in execution, the golden 'integer' in engine style
        // (the per-dynafunction origin tag audit 19 F3 called for).
        for (com.legend.model.FunctionId f : Pure.AT_STRING_PARSE_INTEGER) {
            RULES.put(f, (n, args) ->
                    SqlExpr.Call.of(SqlFn.PARSE_INT, args.get(0)));
        }
        castFamily(Type.Primitive.FLOAT, Pure.AT_STRING_PARSE_FLOAT);
        castFamily(Type.Primitive.FLOAT, Pure.AT_MATH_TO_FLOAT);
        // parseDecimal accepts the 'd'/'D' Pure-literal suffix ('3.14159d');
        // SQL DECIMAL casts do not — strip it (literal-folded or RTRIM).
        // Real pure is new BigDecimal(s): the SCALE comes from the string
        // ('0.0' is 0.0D, never 0.000000000000000000D). A literal's scale is
        // static program text — the cast targets DECIMAL(38, that scale).
        // The 3-arg overload is setScale(scale, HALF_UP) with a precision
        // bound: DuckDB's string→DECIMAL(p,s) cast rounds half away from
        // zero and raises on overflow, both matching.
        for (com.legend.model.FunctionId f : Pure.AT_STRING_PARSE_DECIMAL) {
            RULES.put(f, (StyledRule) (n, args, styled) -> {
                if (args.size() == 3) {
                    if (!(args.get(1) instanceof SqlExpr.IntLit p
                            && args.get(2) instanceof SqlExpr.IntLit s)) {
                        throw new IllegalStateException(
                                "parseDecimal precision/scale must be literal integers");
                    }
                    SqlExpr in = args.get(0) instanceof SqlExpr.StringLit lit
                            ? new SqlExpr.StringLit(lit.value().replaceAll("[dD]$", ""))
                            : SqlExpr.Call.of(SqlFn.RTRIM, args.get(0),
                                    new SqlExpr.StringLit("dD"));
                    return new SqlExpr.Cast(in, new SqlType.Decimal(
                            (int) p.value(), (int) s.value()), SqlExpr.Reason.USER);
                }
                if (args.get(0) instanceof SqlExpr.StringLit lit) {
                    String clean = lit.value().replaceAll("[dD]$", "");
                    return new SqlExpr.Cast(new SqlExpr.StringLit(clean),
                            new SqlType.Decimal(38, literalScale(clean)), SqlExpr.Reason.USER);
                }
                // NON-LITERAL (column) argument: the scale of the string is runtime data SQL cannot carry -- the style's
                // form (the audit's J1, RULED by the user 2026-11-17): the product's an exact decimal at its Decimal's
                // precision, legend-engine's H2 its hardcoded decimal(5, 2) (the edge's)
                return styled.forms().parsedDecimal(
                        SqlExpr.Call.of(SqlFn.RTRIM, args.get(0), new SqlExpr.StringLit("dD")));
            });
        }
        castFamily(Type.Primitive.BOOLEAN, Pure.AT_STRING_PARSE_BOOLEAN);
        // parseDate accepts PARTIAL-time text ('2015-04-15T17') — pad the
        // literal to a full timestamp shape (SQL's cast demands one).
        for (com.legend.model.FunctionId f : Pure.AT_STRING_PARSE_DATE) {
            RULES.put(f, (n, args) -> {
                SqlExpr in = args.get(0);
                if (in instanceof SqlExpr.StringLit lit) {
                    // A ZONE-carrying input keeps its INSTANT, normalized
                    // to naive UTC — the platform's ONE temporal carrier
                    // (PureDateLiteral mirrors the engine: timezones
                    // normalise to GMT at parse, offset discarded; a
                    // TIMESTAMPTZ egress here leaked OffsetDateTime cells
                    // the verdict channel then had to absorb — the
                    // compensation smell, 2026-08-20).
                    if (lit.value().matches(".*([+-]\\d{4}|[+-]\\d{2}:\\d{2}|Z)$")) {
                        return SqlExpr.Call.of(SqlFn.TIMEZONE,
                                new SqlExpr.StringLit("UTC"),
                                new SqlExpr.Cast(in,
                                        SqlType.Scalar.TIMESTAMPTZ, SqlExpr.Reason.USER));
                    }
                    String v = lit.value().replace('T', ' ');
                    if (v.matches("\\d{4}-\\d{2}-\\d{2} \\d{2}")) {
                        v += ":00:00";
                    } else if (v.matches("\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}")) {
                        v += ":00";
                    }
                    in = new SqlExpr.StringLit(v);
                }
                // Conform-by-emission (slice-4 J8a): the Typer refines a
                // bare-date literal to StrictDate (refineParseDate); the
                // emission speaks that SAME fact — SQL DATE, day-precise
                // on the wire. Casting everything to TIMESTAMP delivered a
                // midnight DateTime under a StrictDate stamp, which only
                // the PCT adapter's narrowing arm absorbed (now deleted).
                Type rt = n.info().type();
                return new SqlExpr.Cast(SqlExpr.Call.of(SqlFn.PARSE_DATE, in), PureSql.type(
                        rt == Type.Primitive.STRICT_DATE
                                ? Type.Primitive.STRICT_DATE
                                : Type.Primitive.DATE_TIME), SqlExpr.Reason.USER);
            });
        }
        // date(y,m,d[,h,mi,s]) constructors.
        // date(y[,m[,d[,h[,mi[,s]]]]]): every arity SHORT of seconds is a
        // PARTIAL date — the ISO-prefix string carrier at that precision
        // (real pure prints date(1973,11,13,23) as 1973-11-13T23). Only the
        // full six-part form is a real timestamp; three parts is make_date.
        // FORMAT dynafunctions: strptime with engine tokens translated to
        // C-style (the format must be a LITERAL — mapping expressions always
        // spell it inline; anything else is loud)
        for (com.legend.model.FunctionId f : Pure.AT_LEGEND_LITE_PARSE_DATE_FORMAT) {
            RULES.put(f, (n, args) -> strptimeOf(args, false));
        }
        for (com.legend.model.FunctionId f : Pure.AT_LEGEND_LITE_CONVERT_DATE_TIME_FORMAT) {
            RULES.put(f, (n, args) -> strptimeOf(args, false));
        }
        for (com.legend.model.FunctionId f : Pure.AT_LEGEND_LITE_CONVERT_DATE_FORMAT) {
            RULES.put(f, (n, args) -> strptimeOf(args, true));
        }
        // isNumeric(str): the style's form (census J20, register S370): the product's a real numeric check, the same on
        // every database (SqlFn.IS_NUMERIC); legend-engine's H2 lower(x) = upper(x) (h2Extension2_1_214.pure:230, true
        // for any text with no cased letter: '', '$5', '1.2.3') the edge's, which its corpus goldens were written by
        // the time of day of a date-time (lite's timeOf: a CAST to TIME), and the date-time at a time of a date
        // (lite's atTime: the database's date plus time) — the Cypher island's time-of-day leg, 2026-10-16
        for (com.legend.model.FunctionId f : Pure.AT_LEGEND_LITE_TIME_OF) {
            RULES.put(f, (n, args) -> new SqlExpr.Cast(args.get(0), SqlType.Scalar.TIME, SqlExpr.Reason.OPERATOR));
        }
        for (com.legend.model.FunctionId f : Pure.AT_LEGEND_LITE_AT_TIME) {
            RULES.put(f, (n, args) -> new SqlExpr.Call(SqlFn.DATE_AT_TIME, args));
        }
        // a temporal value in text carriage (lite's dateTimeOfText and timeOfText): the database's ISO text, the
        // TEMPORAL_TEXT label the executor reads it by as the temporal it spells -- the Cypher island's nanosecond
        // values as a date and a time of day, 2026-10-18 (docs/CYPHER_TCK_TO_ZERO_PLAN_2026_10_17.md W13)
        for (com.legend.model.FunctionId f : Pure.AT_LEGEND_LITE_DATE_TIME_OF_TEXT) {
            RULES.put(f, (n, args) -> new SqlExpr.Cast(args.get(0), SqlType.Scalar.TEMPORAL_TEXT, SqlExpr.Reason.OPERATOR));
        }
        for (com.legend.model.FunctionId f : Pure.AT_LEGEND_LITE_TIME_OF_TEXT) {
            RULES.put(f, (n, args) -> new SqlExpr.Cast(args.get(0), SqlType.Scalar.TEMPORAL_TEXT, SqlExpr.Reason.OPERATOR));
        }
        // a named zone, read by the database (the Cypher island's zoned date-time leg, 2026-10-16): the
        // convertTimeZone pair below — timezone(zone, naive) reads a wall time in the zone (its instant), and
        // timezone('UTC', instant) is that instant as the naive UTC date-time the platform carries; the other way
        // round, timezone('UTC', naive) pins the naive value as a UTC instant and timezone(zone, instant) is its
        // wall time in the zone (measured on DuckDB 1.4.4 through the ICU it bundles, Europe/Stockholm in and out
        // of summer time; Postgres's timezone(zone, t) is AT TIME ZONE, the same pair)
        // an integer quotient cut toward zero: the database's integer division (every dialect's INT_DIVIDE
        // truncates; 2026-10-17, the IQ island's scale)
        for (com.legend.model.FunctionId f : Pure.AT_LEGEND_LITE_QUOTIENT) {
            // a zero divisor raises as rem's does (DIVIDE_BY_ZERO, the dividend its operand): DuckDB's // gives NULL
            RULES.put(f, (StyledRule) (n, args, styled) -> guarded(n,
                    SqlExpr.Call.of(SqlFn.EQUAL, args.get(1), new SqlExpr.IntLit(0)),
                    new SqlExpr.RaiseText(com.legend.sql.RaiseKind.DIVIDE_BY_ZERO, List.of(args.get(0))),
                    SqlExpr.Call.of(SqlFn.INT_DIVIDE, args.get(0), args.get(1)), styled));
        }
        for (com.legend.model.FunctionId f : Pure.AT_LEGEND_LITE_INSTANT_IN) {
            RULES.put(f, (n, args) -> new SqlExpr.Call(SqlFn.TIMEZONE, List.of(new SqlExpr.StringLit("UTC"),
                    new SqlExpr.Call(SqlFn.TIMEZONE, List.of(args.get(1), args.get(0))))));
        }
        for (com.legend.model.FunctionId f : Pure.AT_LEGEND_LITE_LOCAL_IN) {
            RULES.put(f, (n, args) -> new SqlExpr.Call(SqlFn.TIMEZONE, List.of(args.get(1),
                    new SqlExpr.Call(SqlFn.TIMEZONE, List.of(new SqlExpr.StringLit("UTC"), args.get(0))))));
        }
        for (com.legend.model.FunctionId f : Pure.AT_LEGEND_LITE_IS_NUMERIC) {
            // a real numeric check, the same on every database (census J20, the user's ruling of 2026-11-17);
            // legend-engine's own form per database is a row of its door's table since 2026-11-26 (EngineTable)
            RULES.put(f, (n, args) -> SqlExpr.Call.of(SqlFn.IS_NUMERIC, args.get(0)));
        }
        // convertTimeZone(dt, tz, fmt): the input is UTC, printed in the
        // target zone (engine H2 UDF: utcTime.withZoneSameInstant(target)).
        // DuckDB's timezone(tz, naive_ts) goes the OTHER way (interprets
        // the naive value as tz-local), so pin the instant first:
        // timezone('UTC', dt) tags the naive value AS UTC, then
        // timezone(tz, ...) renders that instant in the target zone.
        for (com.legend.model.FunctionId f : Pure.AT_LEGEND_LITE_CONVERT_TIME_ZONE_FORMAT) {
            RULES.put(f, (n, args) -> {
                if (!(args.get(2) instanceof SqlExpr.StringLit fmt)) {
                    throw new NotImplementedException(
                            "convertTimeZone needs a LITERAL format string");
                }
                SqlExpr asUtc = new SqlExpr.Call(SqlFn.TIMEZONE,
                        List.of(new SqlExpr.StringLit("UTC"), args.get(0)));
                SqlExpr shifted = new SqlExpr.Call(SqlFn.TIMEZONE,
                        List.of(args.get(1), asUtc));
                return new SqlExpr.Call(SqlFn.STRFTIME, List.of(shifted,
                        new SqlExpr.FormatLit(DateFormats.pureToParts(fmt.value()))));
            });
        }
        // sqlNull() — the relational store's NULL literal dynafunction
        for (com.legend.model.FunctionId f : Pure.AT_RELATIONAL_FUNCTIONS_SQL_QUERY_TO_STRING_SQL_NULL) {
            RULES.put(f, (n, args) -> new SqlExpr.NullLit());
        }
        for (com.legend.model.FunctionId f : Pure.AT_DATE_DATE) {
            // component-validated date/timestamp construction —
            // DateCtorRule owns the spelling (file guardrail split)
            RULES.put(f, DateCtorRule::lower);
        }

        // Overload-specific overrides — the resolved signature IS the decision.
        // string::plus(String[*]) — real pure's string concatenation: the
        // parser's n-ary carrier for 'a' + 'b' (a literal run) is CONCAT of
        // the elements; one string is itself; a runtime list joins with no
        // separator — the joinStrings(list) rule (every joinStrings key
        // registers the same closure).
        var joinStrings = java.util.Objects.requireNonNull(
                RULES.get(com.legend.model.FunctionId.all(Pure.AT_STRING_JOIN_STRINGS, Pure.AT_RELATION_JOIN_STRINGS).iterator().next()),
                "joinStrings rule registered above");
        RULES.put(com.legend.model.FunctionId.of(Pure.STRING_PLUS__STRING_MANY), (n, args) -> {
            if (n.args().get(0) instanceof TypedCollection run
                    && args.get(0) instanceof SqlExpr.ArrayLit lit
                    && lit.elements().size() == run.elements().size()
                    && !lit.elements().isEmpty()) {
                return new SqlExpr.Call(SqlFn.CONCAT, lit.elements());
            }
            if (isToOne(n.args().get(0))) {
                return args.get(0);
            }
            return joinStrings.apply(n, args);
        });
        // real pure declares BOTH in(Any[1], ...) and in(Any[0..1], ...):
        // the optional-needle overload is FALSE for the empty needle
        // (COALESCE — a NULL needle must never say NULL).
        RULES.put(com.legend.model.FunctionId.of(Pure.IN__ANY_0_1__ANY_MANY),
                inOfOptionalRule(inRule(KindFamilies.EXACT_TOGETHER, Equalities::member)));
        RULES.put(com.legend.model.FunctionId.of(Pure.IN__ANY_1__ANY_MANY),
                inRule(KindFamilies.EXACT_TOGETHER, Equalities::member));
        // a compatibility door's comparison is a function of its own with ONE rule (step 6B, slice 7, 2026-11-28;
        // until then both doors' tables named this rule for lite's functions, and the lowering asked the table)
        // (the two memberships over a table's rows have no rule here at any door: the store resolver writes one out,
        // the relation quantifiers' lowering the other -- Comparisons.TDS_CONTAINS, IN_RELATION)
        for (com.legend.model.FunctionId doors : Comparisons.doors()) {
            if (!Comparisons.TDS_CONTAINS.contains(doors) && !Comparisons.IN_RELATION.contains(doors)) {
                RULES.put(doors, Scalars::threeNumberTypesAndWrittenDatePrecision);
            }
        }
    }

    private static void castFamily(Type target, List<com.legend.model.FunctionId> ids) {
        for (com.legend.model.FunctionId f : ids) {
            RULES.put(f, (n, args) -> new SqlExpr.Cast(args.get(0), PureSql.type(target), SqlExpr.Reason.USER));
        }
    }

    private static SqlExpr strptimeOf(List<SqlExpr> args, boolean toDate) {
        if (!(args.get(1) instanceof SqlExpr.StringLit fmt)) {
            throw new NotImplementedException(
                    "format dynafunctions need a LITERAL format string");
        }
        SqlExpr parsed = new SqlExpr.Call(SqlFn.STRPTIME,
                List.of(args.get(0), new SqlExpr.FormatLit(DateFormats.pureToParts(fmt.value()))));
        return toDate
                ? new SqlExpr.Cast(parsed, PureSql.type(
                        Type.Primitive.STRICT_DATE), SqlExpr.Reason.USER)
                : parsed;
    }

    /** {@code i + 1} — constant-folded for literals (the common case). */

    private static SqlExpr plusOne(SqlExpr e) {
        return e instanceof SqlExpr.IntLit i
                ? new SqlExpr.IntLit(i.value() + 1)
                : new SqlExpr.Call(SqlFn.PLUS, List.of(e, new SqlExpr.IntLit(1)));
    }

    /** {@code instanceOf} with a STATICALLY-DECIDED answer folds to a
     * literal (the corpus's loadAndTestExecution tail guards a TDS read
     * with {@code instanceOf(TabularDataSet)} — the frame's static type
     * already decides it). A dynamically-undecidable check stays a loud
     * wall — never a guessed boolean. */
    static SqlExpr instanceOfFold(TypedNativeCall n) {
        // the type argument: @Type annotation (TypedTypeRef) or a bare
        // class reference in value position (TypedPackageableRef)
        String target = switch (n.args().get(1)) {
            case com.legend.compiler.spec.typed.TypedTypeRef tr ->
                    tr.target() instanceof Type.ClassType c ? c.fqn() : null;
            case com.legend.compiler.spec.typed.TypedPackageableRef pr ->
                    pr.fullPath();
            default -> throw new NotImplementedException(
                    "instanceOf with a non-literal type argument ("
                    + n.args().get(1).getClass().getSimpleName() + ")");
        };
        Type actual = n.args().get(0).info().type();
        boolean sure = target != null
                && (actual instanceof Type.ClassType a && a.fqn().equals(target)
                    || com.legend.compiler.element.type.PlatformTypes
                            .TABULAR_DATA_SET.equals(target)
                       && Type.isRelation(actual));
        if (!sure) {
            throw new NotImplementedException(
                    "instanceOf undecidable statically: " + actual
                    + " vs '" + target + "'");
        }
        return new SqlExpr.BoolLit(true);
    }

    /**
     * THE LOWERING'S ONE QUESTION TO THE DOOR ABOUT A CALL (the edition program's step 5: "the lowering's side is one
     * lookup"): the rule the door's table names for {@code call}, or null where it names none and the call is lowered
     * by the product's own rule. One piece of code, asked where a call's rule is picked: {@link #lower}, for every
     * scalar native.
     *
     * <p>A ROW REPLACES THE CALL'S OWN RULE. No row names a comparison (step 6B's slice 7, 2026-11-28): a door's
     * comparison is a function of its own with its own rule ({@link #threeNumberTypesAndWrittenDatePrecision}),
     * which the type-checker calls; what the table still names is no comparison (a substring, a rounding, a cast, a
     * sort's ties, the extremes).
     */
    static @com.legend.base.Nullable NamedRule doorsRule(TypedNativeCall call, Set<Feature> features, Styled styled) {
        return styled.edition().lowersAs(call, features);
    }

    /** The lowering for {@code call}'s resolved overload under the query's
     *  feature flags (a flagged rule, {@link FeatureRules}, wins over the
     *  plain one for its key); loud error when unregistered. */
    static SqlExpr lower(TypedNativeCall call, List<SqlExpr> loweredArgs, Set<Feature> features,
            com.legend.platform.ImplementationTable implementations, Styled styled) {
        com.legend.model.FunctionId key = call.callee().id();
        // the edition's table (EditionTable): a door's row names another rule of the product's that lowers this call
        // (NamedRule), by the call's stamp; the product's table has no row
        NamedRule named = doorsRule(call, features, styled);
        if (named != null) {
            com.legend.builtin.DecisionProbe.pick(call.callee().definition(), "SCALAR");
            return NamedRules.lower(named, call, loweredArgs);
        }
        // the product's own comparison of numbers whose types only their columns give: two families are refused
        // here, where the columns are known (a door's row names its own rule for these calls, above)
        HeldKinds.refuseAcrossKinds(call, loweredArgs);
        Rule rule = FeatureRules.select(key, features);
        if (rule != null) {
            com.legend.builtin.DecisionProbe.pick(call.callee().definition(), "SCALAR-FEATURE");
        } else {
            rule = RULES.get(key);
            if (rule != null) {
                com.legend.builtin.DecisionProbe.pick(call.callee().definition(), "SCALAR");
            }
        }
        if (rule == null) {
            // A REDUCER reaching scalar rules always means WRONG CONTEXT —
            // the aggregation machinery owns it (projection sub-agg
            // synthesis, group-by). Signal the TRIAL boundary
            // (Resolution.attempt) so its fallback claims the column;
            // pre-C1 the trial failed earlier by accident (an
            // UnfoldableRef from the boxed literal), C1's honest
            // singletons let the trial reach the reducer — the contract
            // belongs here, not to the accident (witness
            // testSubAggregationWithDeepAndOverlap).
            if (Aggregates.reducerOrNull(call.callee()) != null) {
                com.legend.builtin.DecisionProbe.pick(call.callee().definition(), "REDUCER-IN-SCALAR");
                throw new Resolvers.UnfoldableRef("aggregate '"
                        + call.callee().qualifiedName()
                        + "' in scalar position (aggregation machinery owns it)");
            }
            // no rule here: the implementation table says why (untangle step 4a)
            throw NoRule.explain(call, implementations);
        }
        // a mixed selection's winner (SqlExpr.Tagged, docs/RESULTS_AND_RENDERERS_2026_10_22.md §5a) compared, made
        // equal or ordered: the comparable channel, as Pure compares the number or the instant; a print reads each
        // candidate (pureToString); any other rule that puts it into SQL is refused where the renderer meets it
        if (ORDERINGS.contains(key) && loweredArgs.stream().anyMatch(a -> a instanceof SqlExpr.Tagged)) {
            loweredArgs = MixedEncoding.comparables(loweredArgs);
        }
        return rule.apply(call, loweredArgs, styled);
    }

    /** The natives that compare or order their arguments: over a tagged value they read its comparable. Equality
     *  ({@code eq}, {@code equal}, {@code ==}) is NOT among them (track L, 2026-10-29, the comparator-convention
     *  gate): Pure equates by kind and value -- {@code 1 == 1.0} is false, {@code '1' == 1} is false -- so the
     *  equality rule reads the tagged value itself ({@link #taggedEquality}), never its comparable, which would
     *  equate a number with its string's rank or 1 with 1.0. */
    private static final Set<com.legend.model.FunctionId> ORDERINGS = java.util.Collections.unmodifiableSet(
            new java.util.LinkedHashSet<>(com.legend.model.FunctionId.all(
                    Pure.AT_BOOLEAN_LESS_THAN, Pure.AT_BOOLEAN_LESS_THAN_EQUAL, Pure.AT_BOOLEAN_GREATER_THAN,
                    Pure.AT_BOOLEAN_GREATER_THAN_EQUAL, Pure.AT_LEGEND_LITE_LESS_THAN,
                    Pure.AT_LEGEND_LITE_LESS_THAN_EQUAL, Pure.AT_LEGEND_LITE_GREATER_THAN,
                    Pure.AT_LEGEND_LITE_GREATER_THAN_EQUAL, Pure.AT_LANG_COMPARE)));


    /**
     * Integer arithmetic NEAR THE INT64 EDGE computes in HUGEINT (real
     * pure's 2 * maxLong PCT value): a literal within a factor of ~2 of
     * overflow widens as it joins the operator chain, and DuckDB
     * propagates. Never a float operand (CAST(2.5 AS HUGEINT) rounds to 3
     * and poisons the product; audit).
     */
    private static SqlExpr hugeWiden(SqlExpr operand) {
        return operand instanceof SqlExpr.IntLit il
                && (il.value() > (Long.MAX_VALUE >> 2) || il.value() < (Long.MIN_VALUE >> 2))
                ? new SqlExpr.Cast(il, SqlType.Scalar.HUGEINT, SqlExpr.Reason.DECLARED) : operand;
    }

    /**
     * Whether a typed argument lowers to a SQL LIST value: an upper bound
     * beyond one. Relation columns are at most [0..1], so to-many here means
     * a collection expression (toMany(@T), literal lists, split, ...).
     */
    /** Whether {@code spec}'s values, lowered as {@code lowered}, are none: a mixed list's size, a list's length (a
     *  NULL list none), a scalar's NULL. */
    static SqlExpr emptiness(TypedSpec spec, SqlExpr lowered) {
        return lowered instanceof SqlExpr.TaggedList tl
                ? SqlExpr.Call.of(SqlFn.EQUAL, TaggedLists.size(tl), new SqlExpr.IntLit(0))   // track L
                : listValued(spec) ? noElements(lowered)
                : new SqlExpr.Call(SqlFn.IS_NULL, List.of(lowered));
    }

    /** Whether the list {@code list} holds no element: its length is zero, a NULL list none. */
    static SqlExpr noElements(SqlExpr list) {
        return new SqlExpr.Call(SqlFn.EQUAL, List.of(SqlExpr.Call.of(SqlFn.COALESCE,
                SqlExpr.Call.of(SqlFn.LIST_LENGTH, list), new SqlExpr.IntLit(0)), new SqlExpr.IntLit(0)));
    }

    /** Whether both sides' values are none ({@link #emptiness} of each). */
    static SqlExpr bothEmpty(TypedSpec a, SqlExpr la, TypedSpec b, SqlExpr lb) {
        return SqlExpr.Call.of(SqlFn.AND, emptiness(a, la), emptiness(b, lb));
    }

    private static boolean listValued(TypedSpec arg) {
        return arg.info().multiplicity().isMany();
    }

    /** Is {@code call} an {@code isEmpty} or {@code isNotEmpty} over a {@code read(row, ~[a, b])}? Its lowered
     *  arguments are then the read's cells, one per column ({@link Lowerer}'s arm for it), not the read. */
    static boolean overCells(TypedNativeCall call) {
        return (Pure.AT_COLLECTION_IS_EMPTY.contains(call.callee().id())
                        || Pure.AT_COLLECTION_IS_NOT_EMPTY.contains(call.callee().id()))
                && call.args().size() == 1
                && call.args().get(0) instanceof TypedNativeCall read
                && read.callee().id().equals(com.legend.model.FunctionId.of(Pure.READ__T_1__COL_SPEC_ARRAY_1));
    }

    /**
     * The pure PRINT of a value by its STATIC type, composed IN SQL —
     * Pair prints {@code '<first, second>'} (real anonymousCollections
     * toString), recursively; everything else is the VARCHAR cast.
     */
    /** Package-visible for the RENDER phase (F4.2): the CSV cell rule is
     *  {@code toString()->escapeCSVString()} — one print form, one owner. */
    static SqlExpr pureToString(Styled styled, Type t, SqlExpr x) {
        if (x instanceof SqlExpr.TaggedList tl) {
            return TaggedLists.print(styled, tl);   // a mixed list prints as Pure's [e1, e2, ...], each as its kind (track L)
        }
        if (x instanceof SqlExpr.Tagged tg) {
            // a mixed selection's winner prints as the candidate it is, each by its own static kind; a Decimal with
            // its D, as the spelling carrier's print form kept it (LiteralSpelling.printForm: "D-decimals")
            return MixedEncoding.perCandidate(tg, (k, v) -> k == Type.Primitive.DECIMAL
                    ? LiteralSpelling.decimalPrintD(v) : pureToString(styled, k, v));
        }
        if (t == Type.Primitive.FLOAT) {
            return floatRepr(x);
        }
        if (t instanceof Type.ClassType ac
                && PlatformTypes.isAny(ac)) {
            // an ANY slot is variant-carried: root TEXT extraction strips
            // the JSON quoting ('b', not '"b"'); a variant-carried LIST
            // (a nested ^List under Any) prints pure's '[a, b]', its
            // ELEMENTS as root text — composed in SQL from the JSON array
            return new SqlExpr.Case(List.of(
                    new SqlExpr.Case.When(
                    SqlExpr.Call.of(SqlFn.EQUAL,
                            SqlExpr.Call.of(SqlFn.JSON_TYPE, x),
                            new SqlExpr.JsonKindLit(com.legend.sql.JsonKind.ARRAY)),
                    // a list's text, the style's two-form kind (B8, 2026-11-17): the product's JSON array (the user's
                    // ruling of 2026-11-10), legend-pure's [a, b] the edge's
                    styled.lists().anyList(x))),
                    new SqlExpr.Cast(
                            SqlExpr.Call.of(SqlFn.VARIANT_GET, x, new SqlExpr.StringLit("$")),
                            PureSql.type(Type.Primitive.STRING), SqlExpr.Reason.CARRIER), SqlExpr.Reason.CARRIER);
        }
        // (the Pair / List toString Java arms — PORTS of anonymousCollections'
        // Pair.toString() / List.toString() — are DELETED (batch 152): the
        // prelude module carries the spec bodies and the typer's derived
        // route runs them; SYSTEM_PRELUDE_DESIGN §1/§8)
        // a SINGLE-scalar-column relation in scalar position IS its cell
        // (the scalar-subquery collapse) — the cast is that cell's
        // toString and stays; anything wider is fabrication
        boolean scalarCell = Type.schemaView(t) instanceof Type.RelationType rt
                && rt.columns().size() == 1
                && rt.dynamicColumns().isEmpty()
                && (rt.columns().get(0).type() instanceof Type.Primitive
                        // the map-binder value column over a LATE-BOUND
                        // grid cell is Any-typed (Phase 1c) — still ONE
                        // cell, the same collapse
                        || (rt.columns().get(0).name().startsWith(
                                com.legend.sql.SqlSelect.SYNTH_MAP_COL)
                            && rt.columns().get(0).type()
                                    instanceof Type.ClassType ac
                            && PlatformTypes.isAny(ac)));
        // a TYPE value prints its NAME (STR_Person->toString() is 'STR_Person'; testClassToString): the cell carries
        // the type's PATH (2026-10-20, docs/PLAN_PATH_PROGRAM_2026_10_17.md §9), so a type written in the query prints the model's own name;
        // a type known only at run time is refused by name (cutting the package off its path is text surgery on a
        // fact the model holds; the form, when one is needed, compares the cell against the candidate classes)
        // every metamodel TYPE classifier, either form (D3, 2026-11-13: type() answers Type[1], a class, which missed
        // this arm and fell to the instance print's __id read of the type's name, failing at the database)
        if (t instanceof Type.GenericType mg && PlatformTypes.isClassMetaclass(mg)
                || t instanceof Type.ClassType tc && PlatformTypes.isTypeClassifier(tc.fqn())) {
            if (x instanceof SqlExpr.StringLit s) {
                return new SqlExpr.StringLit(MixedEncoding.simpleName(s.value()));
            }
            throw new NotImplementedException("toString of a type known only at run time: its cell holds the type's"
                    + " path, and its name has no form yet (docs/PLAN_PATH_PROGRAM_2026_10_17.md §9)");
        }
        // Nil (the []-born bottom) has no inhabitants: the value is
        // provably EMPTY — SQL NULL, cast for the string context
        if (t instanceof Type.ClassType nil0 && PlatformTypes.isNil(nil0)) {
            return new SqlExpr.Cast(new SqlExpr.NullLit(),
                    com.legend.sql.SqlType.Scalar.VARCHAR, SqlExpr.Reason.DECLARED);
        }
        // Variant.toString IS its CANONICAL JSON text — compact, source
        // whitespace normalized away, leaf quoting PRESERVED (witness
        // testVariantColumn_keyExtraction: the engine prints {"a":1},
        // never the source's {"a": 1}; a leaf string stays '"hello"').
        // to_json over the JSON-cast value is the canonicalizer — the
        // '$'-extract strips leaf-string quotes, the plain VARCHAR cast
        // keeps source spacing.
        if (t instanceof Type.ClassType vc && PlatformTypes.isVariant(vc)) {
            return new SqlExpr.Cast(SqlExpr.Call.of(SqlFn.TO_VARIANT,
                    new SqlExpr.Cast(x, com.legend.sql.SqlType.Scalar.JSON, SqlExpr.Reason.CARRIER)),
                    com.legend.sql.SqlType.Scalar.VARCHAR, SqlExpr.Reason.CARRIER);
        }
        // Default INSTANCE print (leg 6a, testPersonToString): a user
        // class with no toString() qualifier (the Typer's derivedShadow
        // dispatched any declared one before this arm can see the call)
        // prints its REPOSITORY ID — interpreted pure's anonymous-
        // instance name; the accepted spellings are Anonymous_*/@_*,
        // and our minted F13 site id rides the @_ form. The id is the
        // struct's own __id field, read IN SQL — no Java formatting.
        // The product writes an object by graph fetch: INSTANCE_TEXT is
        // refused by its renderer, the edge composes the @_ form (D1.3,
        // 2026-11-15).
        // ClassType ONLY — a GenericType here is a metamodel CARRIER
        // (Class<T>/Enumeration<T> element refs print their NAME via
        // their own arm), never an instance struct
        if (t instanceof Type.ClassType && Type.schemaView(t) == null
                && InstanceEquality.userClass(t)) {
            return styled.pureOnly().apply(TextRefusals::instanceText).instanceText(CanonicalRenderSql.trackedId(x));
        }
        if ((Type.schemaView(t) != null && !scalarCell)
                || com.legend.compiler.element.type.PlatformTypes
                        .functionTypeOf(t) != null
                || t instanceof Type.SchemaAlgebra
                || (t instanceof Type.ClassType tc
                        && !PlatformTypes.isAny(tc))) {
            // engine parity: toString(any:Any[1]) TYPES over a relation or
            // instance, but a blanket VARCHAR cast fabricates output the
            // engine never produces — loud until modeled (TENET #10.1)
            throw new com.legend.error.NotImplementedException(
                    "toString over " + t + " is not modeled");
        }
        // boolean text is a SEMANTIC node (P7): the reference prints
        // 'true'/'false', H2's VARCHAR cast prints 'TRUE' — the arg
        // type is known HERE, the spelling is each dialect's.
        if (t == Type.Primitive.BOOLEAN) {
            return SqlExpr.Call.of(SqlFn.BOOL_TO_TEXT, x);
        }
        // a Decimal's or a Number's text is a SEMANTIC node too (the tenets audit's M-6, A6, 2026-11-10): the operand's
        // Pure type is known HERE, its plain digits each dialect's to spell
        if (t == Type.Primitive.DECIMAL || t == Type.Primitive.NUMBER) {
            return SqlExpr.Call.of(SqlFn.DECIMAL_TO_TEXT, x);
        }
        return new SqlExpr.Cast(x, PureSql.type(Type.Primitive.STRING), SqlExpr.Reason.CARRIER);
    }

    /** datePrecision, or null where the abstract Date makes it undecidable. */
    private static PureDateLiteral.@com.legend.base.Nullable Precision datePrecisionOrUnknown(TypedSpec arg) {
        try {
            return datePrecision(arg);
        } catch (IllegalStateException undecidable) {
            return null;
        }
    }

    /** Real pure computes in BigDecimal the moment ONE arithmetic
     * operand is Decimal — the whole SQL expression must stay DECIMAL
     * (one CAST AS DOUBLE poisons DuckDB's resolution and loses the
     * scale surface, 6.0D not 6.000000000000000000D). With a decimal
     * operand present, FLOAT LITERALS join as native DECIMAL literals
     * at their printed scale (BigDecimal.valueOf repr); DuckDB's DECIMAL
     * arithmetic then reproduces BigDecimal's scale rules. Only literals
     * transform: a runtime DOUBLE stays DOUBLE. */
    /** new BigDecimal(s)'s scale: digits after the point (exponent forms fall back to 18). */
    private static int literalScale(String s) {
        if (s.indexOf('e') >= 0 || s.indexOf('E') >= 0) {
            return 18;
        }
        int dot = s.indexOf('.');
        return dot < 0 ? 0 : s.length() - dot - 1;
    }

    private static List<SqlExpr> decimalJoin(List<SqlExpr> args) {
        return args.stream().anyMatch(Scalars::decimalKind)
                ? args.stream().map(Scalars::undoubled).toList()
                : args;
    }

    private static boolean decimalKind(SqlExpr e) {
        return switch (e) {
            case SqlExpr.DecimalLit ignored -> true;
            case SqlExpr.ArrayLit a -> a.elements().stream().anyMatch(Scalars::decimalKind);
            case SqlExpr.Cast c -> c.target() instanceof SqlType.Decimal
                    || decimalKind(c.value());
            // a chain like 1.0D - 2 - 3.0 nests the decimal inside the
            // first subtraction — the detector looks through calls/cases
            case SqlExpr.Call c -> c.args().stream().anyMatch(Scalars::decimalKind);
            case SqlExpr.Case c -> c.otherwise() != null && decimalKind(c.otherwise());
            default -> false;
        };
    }

    private static SqlExpr undoubled(SqlExpr e) {
        return switch (e) {
            case SqlExpr.Cast c when c.value() instanceof SqlExpr.FloatLit f
                    && c.target() == SqlType.Scalar.DOUBLE ->
                    new SqlExpr.DecimalLit(java.math.BigDecimal.valueOf(f.value()));
            case SqlExpr.FloatLit f ->
                    new SqlExpr.DecimalLit(java.math.BigDecimal.valueOf(f.value()));
            case SqlExpr.ArrayLit a -> new SqlExpr.ArrayLit(
                    a.elements().stream().map(Scalars::undoubled).toList());
            default -> e.mapChildren(Scalars::undoubled);
        };
    }

    /** {@link FeatureRules#PURE_SUBSTRING}'s body: Pure's substring, raising out of range (S383). */
    static SqlExpr pureSubstring(TypedNativeCall n, List<SqlExpr> args, Styled styled) {
        SqlExpr value = FeatureRules.CORRECTED_SUBSTRING.apply(n, args);
        SqlExpr start = args.get(1);
        SqlExpr length = SqlExpr.Call.of(SqlFn.LENGTH, args.get(0));
        Long s0 = start instanceof SqlExpr.IntLit il ? il.value() : null;
        List<SqlExpr> out = new java.util.ArrayList<>();
        if (s0 == null || s0 < 0) {
            out.add(SqlExpr.Call.of(SqlFn.LESS, start, new SqlExpr.IntLit(0)));
        }
        SqlExpr end;
        if (args.size() == 3) {
            end = args.get(2);
            Long e0 = end instanceof SqlExpr.IntLit il ? il.value() : null;
            out.add(SqlExpr.Call.of(SqlFn.GREATER, end, length));
            if (s0 == null || e0 == null || e0 < s0) {
                out.add(SqlExpr.Call.of(SqlFn.LESS, end, start));
            }
        } else {
            end = length;
            if (s0 == null || s0 > 0) {
                out.add(SqlExpr.Call.of(SqlFn.GREATER, start, length));
            }
        }
        if (out.isEmpty()) {
            return value;
        }
        SqlExpr cond = out.get(0);
        for (int i = 1; i < out.size(); i++) {
            cond = SqlExpr.Call.of(SqlFn.OR, cond, out.get(i));
        }
        return guarded(n, cond, new SqlExpr.RaiseText(com.legend.sql.RaiseKind.SUBSTRING_OUT_OF_RANGE,
                List.of(start, end, length)), value, styled);
    }

    /** {@link #guarded(SqlExpr, SqlExpr.RaiseText, SqlExpr)} where the door's table writes the check
     *  ({@link EditionTable#checks}; the edition program's step 3, 2026-11-26: until then the two-form
     *  {@code LoweringForms.raise}, which knew the kind and not the call): a check the audience does not write is the
     *  operation alone, the database's own error passing through. {@code n}: the call the check belongs to. */
    static SqlExpr guarded(TypedNativeCall n, SqlExpr cond, SqlExpr.RaiseText msg, SqlExpr value, Styled styled) {
        return styled.edition().checks(msg.kind(), n) ? guarded(cond, msg, value) : value;
    }

    /** {@code CASE WHEN cond THEN error(msg) ELSE value END} — a DATABASE-raised guard. */
    static SqlExpr guarded(SqlExpr cond, SqlExpr.RaiseText msg, SqlExpr value) {
        return new SqlExpr.Case(List.of(new SqlExpr.Case.When(cond,
                SqlExpr.Call.of(SqlFn.ERROR, msg))), value, SqlExpr.Reason.RAISE);
    }

    /** The provenance-carrying guard: the raising call's source span rides
     * the raise ({@link PureSql#raise}) — assertError's position channel. */
    static SqlExpr guarded(SqlExpr cond, SqlExpr.RaiseText msg, SqlExpr value,
            com.legend.protocol.@com.legend.base.Nullable SourceInfo pos) {
        return new SqlExpr.Case(List.of(new SqlExpr.Case.When(cond,
                PureSql.raise(msg, pos))), value, SqlExpr.Reason.RAISE);
    }

    static SqlExpr str(SqlExpr x) {
        return new SqlExpr.Cast(x, PureSql.type(Type.Primitive.STRING), SqlExpr.Reason.CARRIER);
    }

    static SqlExpr cat(SqlExpr... parts) {
        SqlExpr out = parts[0];
        for (int i = 1; i < parts.length; i++) {
            out = SqlExpr.Call.of(SqlFn.CONCAT, out, parts[i]);
        }
        return out;
    }

    /** Cast a map operand to the call's RESOLVED Map(K, V) SQL type. */
    private static SqlExpr castToMapType(TypedNativeCall n,
                                         SqlExpr m) {
        return n.info().type() instanceof Type.GenericType g && g.arguments().size() == 2
                ? new SqlExpr.Cast(m, new SqlType.Map(
                        PureSql.type(g.arguments().get(0)),
                        PureSql.type(g.arguments().get(1))), SqlExpr.Reason.DECLARED)
                : m;
    }

    /**
     * A PAIR COLLECTION as a MAP value: map_from_entries over the lowered
     * STRUCT(first, second) list; the statically-EMPTY collection is the
     * typed empty map (CAST(MAP {{}} AS MAP(K, V)) from the resolved output).
     */
    private static SqlExpr mapFromPairs(TypedNativeCall n,
                                        SqlExpr pairs) {
        // a SINGLE pair ([1] fits Pair[*]) wraps into the entry list
        if (pairs instanceof SqlExpr.StructLit) {
            pairs = new SqlExpr.ArrayLit(List.of(pairs));
        }
        if (pairs instanceof SqlExpr.NullLit) {
            Type out = n.info().type();
            if (out instanceof Type.GenericType g && g.arguments().size() == 2) {
                return new SqlExpr.Cast(SqlExpr.Call.of(SqlFn.MAP_EMPTY),
                        new SqlType.Map(
                                PureSql.type(g.arguments().get(0)),
                                PureSql.type(g.arguments().get(1))), SqlExpr.Reason.DECLARED);
            }
            return SqlExpr.Call.of(SqlFn.MAP_EMPTY);
        }
        return SqlExpr.Call.of(SqlFn.MAP_FROM_ENTRIES, pairs);
    }


    /** Literal cell of a TDS row → typed SQL literal, by the column's Pure type. */
    /** pure DECIMAL-suffix cells (21d) carry the marker in the TEXT. */
    private static String stripDecimalSuffix(String cell) {
        return cell.matches("[+-]?\\d+(\\.\\d+)?[dD]")
                ? cell.substring(0, cell.length() - 1) : cell;
    }

    /** A TDS cell's date, in its ISO shape (the final audit, 2026-11-12: the class of the test-data routes' literal). */
    private static final Pattern TDS_DATE = Pattern.compile("[+-]?\\d{1,9}-\\d{2}-\\d{2}");

    /** A TDS cell's date or date-time, in its ISO shape: a date, then optionally a time (to the second, a fraction of up
     *  to nine digits) and an offset. */
    private static final Pattern TDS_DATE_TIME = Pattern.compile("[+-]?\\d{1,9}-\\d{2}-\\d{2}"
            + "([T ]\\d{2}(:\\d{2}(:\\d{2}(\\.\\d{1,9})?)?)?)?([+-]\\d{2}(:?\\d{2})?|Z)?");

    /**
     * {@code text}, a TDS literal's cell for a column of {@code type}, where it has {@code shape}: a typed literal's text
     * is written into the statement as it is ({@code DATE '<text>'}), so a cell of any other shape -- a quote above all,
     * which would end the literal -- is refused by name, never written (the final audit, 2026-11-12: a query's own
     * {@code #TDS} cell for an annotated StrictDate, Date or DateTime column reached the literal unchecked).
     */
    private static String isoCell(String text, Pattern shape, Type type) {
        if (!shape.matcher(text).matches()) {
            throw new IllegalArgumentException("a TDS cell '" + text + "' of a " + type.typeName() + " column is no"
                    + " ISO " + (shape == TDS_DATE ? "date (yyyy-MM-dd)" : "date or date-time (yyyy-MM-dd[THH:mm[:ss[.f]]]"
                    + "[offset])") + ": refused, never written into a statement");
        }
        return text;
    }

    static SqlExpr tdsCell(String cell, Type type) {
        if (cell == null || cell.isEmpty()
                || cell.equals("TDSNull")   // a #TDS literal's null cell, Pure's own literal token: INPUT
                || (cell.equals("null") && !PlatformTypes.isVariant(type))) {
            // A bare 'null' cell is SQL NULL for EVERY non-variant type —
            // String included (a 'null' name must vanish from joinStrings
            // window collections, pure's empty semantics). A VARIANT 'null'
            // is the JSON null VALUE (variant arm below). 'TDSNull' is real
            // pure's TDS null-cell INSTANCE (^TDSNull) — SQL NULL for every
            // type; it is never a string payload in a TDS literal.
            return new SqlExpr.NullLit();
        }
        if (type == Type.Primitive.INTEGER) {
            return new SqlExpr.IntLit(Long.parseLong(cell));
        }
        if (type == Type.Primitive.FLOAT || type == Type.Primitive.NUMBER) {
            // a FLOAT-declared cell seeds a DOUBLE literal (§4bZ-V C
            // adjudication: DecimalLit here made DuckDB type the whole
            // Values column DECIMAL(p,s) under the DOUBLE label — the
            // star-covered head-column diverge family; the declared
            // contract owns the seed). The CAST is load-bearing: a bare
            // fractional literal in VALUES reads DECIMAL on DuckDB and the
            // column unifies to the widest scale ('2.2' beside '1.65'
            // prints 2.20 — bucket 8's four scale-only rows).
            return new SqlExpr.Cast(new SqlExpr.FloatLit(
                    Double.parseDouble(stripDecimalSuffix(cell))), SqlType.Scalar.DOUBLE, SqlExpr.Reason.DECLARED);
        }
        if (type == Type.Primitive.DECIMAL || type instanceof Type.PrecisionDecimal) {
            return new SqlExpr.DecimalLit(
                    new java.math.BigDecimal(stripDecimalSuffix(cell)));
        }
        if (type == Type.Primitive.BOOLEAN) {
            return new SqlExpr.BoolLit(Boolean.parseBoolean(cell));
        }
        if (type == Type.Primitive.STRICT_DATE) {
            return new SqlExpr.DateLit(isoCell(cell.startsWith("%") ? cell.substring(1) : cell, TDS_DATE, type));
        }
        if (type == Type.Primitive.DATE_TIME || type == Type.Primitive.DATE) {
            String v = cell.startsWith("%") ? cell.substring(1) : cell;
            // Normalize the PCT fixture spelling: a +0000/Z suffix drops
            // (values are UTC) and sub-second digits truncate to DuckDB's
            // microsecond precision.
            v = v.replaceFirst("(\\+0000|Z)$", "");
            Matcher frac = Pattern
                    .compile("\\.(\\d{7,9})$").matcher(v);
            if (frac.find()) {
                v = v.substring(0, frac.start()) + "." + frac.group(1).substring(0, 6);
            }
            v = isoCell(v, TDS_DATE_TIME, type);
            // pure Date is VALUE-polymorphic (cluster 40 companion): a
            // date-only cell stays a DATE literal — without this a
            // Date[1] column of date-only cells would render
            // '2014-12-04 00:00:00' in toString compares
            if (type == Type.Primitive.DATE
                    && v.matches("\\d{4}-\\d{2}-\\d{2}")) {
                return new SqlExpr.DateLit(v);
            }
            return new SqlExpr.TimestampLit(v);
        }
        if (type == Type.Primitive.STRING) {
            return new SqlExpr.StringLit(cell);
        }
        // an enumeration cell is the NAME (the wire's form; the declared
        // enumeration frames it at the boundary)
        if (type instanceof Type.EnumType) {
            return new SqlExpr.StringLit(cell);
        }
        // A Variant cell is JSON TEXT (the TDS literal wraps it in quotes).
        if (PlatformTypes.isVariant(type)) {
            String json = cell.length() >= 2 && cell.startsWith("\"") && cell.endsWith("\"")
                    ? cell.substring(1, cell.length() - 1) : cell;
            return new SqlExpr.Cast(new SqlExpr.StringLit(json),
                    SqlType.Scalar.JSON, SqlExpr.Reason.DECLARED);
        }
        throw new IllegalStateException(
                "no TDS cell rendering for Pure type " + type.typeName());
    }
    /** The date_diff part for a DurationUnit enum literal. */
    private static DatePart diffPart(TypedSpec unit) {
        return switch (enumName(unit)) {
            case "YEARS" -> DatePart.YEAR;
            case "MONTHS" -> DatePart.MONTH;
            case "WEEKS" -> DatePart.WEEK;
            case "DAYS" -> DatePart.DAY;
            case "HOURS" -> DatePart.HOUR;
            case "MINUTES" -> DatePart.MINUTE;
            case "SECONDS" -> DatePart.SECOND;
            case "MILLISECONDS" -> DatePart.MILLISECOND;
            case "MICROSECONDS" -> DatePart.MICROSECOND;
            case "NANOSECONDS" -> DatePart.NANOSECOND;
            default -> throw new IllegalStateException(
                    "unknown DurationUnit for dateDiff: " + enumName(unit));
        };
    }

    /**
     * A DATE-ARITHMETIC argument: partial-date LITERALS (year, year-month
     * — globally string-typed for the pinned string-comparison semantics)
     * pad to the first of their period as real DATE literals.
     */
    static SqlExpr dateArg(TypedSpec typed,
                                   SqlExpr lowered) {
        if (typed instanceof TypedCDate d) {
            // (a year below 1000 written with four digits, as a date literal's is: the independent review,
            // 2026-10-18)
            if (d.value() instanceof PureDateLiteral.Year y) {
                return new SqlExpr.DateLit(MatchFold.iso(y.canonicalText() + "-01-01", y.year()));
            }
            if (d.value() instanceof PureDateLiteral.YearMonth ym) {
                return new SqlExpr.DateLit(MatchFold.iso(ym.canonicalText() + "-01", ym.year()));
            }
        }
        return lowered;
    }

    /** {@code dateDiff} with REAL pure's per-unit semantics (PCT-pinned):
     * WEEKS counts Sunday-boundary crossings — (d1,d2] forward, [d2,d1)
     * backward (not the negation); HOURS/MINUTES/SECONDS are truncated
     * ELAPSED time (SQL date_diff counts crossings); calendar parts
     * match SQL date_diff. */
    private static SqlExpr dateDiffExpr(DatePart part, SqlExpr d1, SqlExpr d2) {
        switch (part) {
            case WEEK -> {
                SqlExpr forward = SqlExpr.Call.of(SqlFn.MINUS,
                        sundayIndex(d2), sundayIndex(d1));
                SqlExpr backward = SqlExpr.Call.of(SqlFn.MINUS,
                        sundayIndex(backOneDay(d2)), sundayIndex(backOneDay(d1)));
                return new SqlExpr.Case(List.of(new SqlExpr.Case.When(
                        SqlExpr.Call.of(SqlFn.LESS_EQUAL,
                                new SqlExpr.Call(SqlFn.DATE_DIFF, List.of(
                                        new SqlExpr.DatePartLit(DatePart.DAY), d2, d1)),
                                new SqlExpr.IntLit(0)),
                        forward)), backward, SqlExpr.Reason.OPERATOR);
            }
            case HOUR -> {
                return elapsed(d1, d2, 3_600_000L);
            }
            case MINUTE -> {
                return elapsed(d1, d2, 60_000L);
            }
            case SECOND -> {
                return elapsed(d1, d2, 1_000L);
            }
            case NANOSECOND -> {
                // no engine counts nanoseconds in date_diff: the epoch counts' difference, exact where the engine
                // keeps nanoseconds (the Cypher island's nanosecond leg, 2026-10-16)
                return SqlExpr.Call.of(SqlFn.MINUS,
                        new SqlExpr.Call(SqlFn.EPOCH_NS, List.of(d2)),
                        new SqlExpr.Call(SqlFn.EPOCH_NS, List.of(d1)));
            }
            default -> {
                return new SqlExpr.Call(SqlFn.DATE_DIFF, List.of(
                        new SqlExpr.DatePartLit(part), d1, d2));
            }
        }
    }

    /** {@code dateDiff} as the database's own function counts it (an edition's table's rule,
     *  {@link NamedRule#DATE_DIFF_AS_GIVEN}): the plain {@code DATE_DIFF} for every unit, with none of
     *  {@link #dateDiffExpr}'s forms for weeks, hours, minutes and seconds. Nanoseconds, which no database's function
     *  counts, keep the product's rule. */
    static SqlExpr dateDiffAsGiven(TypedNativeCall n, List<SqlExpr> args) {
        DatePart part = diffPart(n.args().get(2));
        SqlExpr d1 = dateArg(n.args().get(0), args.get(0));
        SqlExpr d2 = dateArg(n.args().get(1), args.get(1));
        return part == DatePart.NANOSECOND ? dateDiffExpr(part, d1, d2)
                : new SqlExpr.Call(SqlFn.DATE_DIFF, List.of(new SqlExpr.DatePartLit(part), d1, d2));
    }

    /** Truncated elapsed time in {@code unitMs} chunks (Java toHours-style). */
    private static SqlExpr elapsed(SqlExpr d1, SqlExpr d2, long unitMs) {
        return SqlExpr.Call.of(SqlFn.INT_DIVIDE,
                SqlExpr.Call.of(SqlFn.MINUS,
                        new SqlExpr.Call(SqlFn.EPOCH_MS, List.of(d2)),
                        new SqlExpr.Call(SqlFn.EPOCH_MS, List.of(d1))),
                new SqlExpr.IntLit(unitMs));
    }

    /**
     * Floored week index counted from an ANCIENT Sunday epoch (0001-01-07,
     * proleptic Gregorian) — always positive for real dates, so DuckDB's
     * truncating {@code //} IS floor division (the audit's pre-1970 case).
     */
    private static SqlExpr sundayIndex(SqlExpr d) {
        return SqlExpr.Call.of(SqlFn.INT_DIVIDE,
                new SqlExpr.Call(SqlFn.DATE_DIFF, List.of(
                        new SqlExpr.DatePartLit(DatePart.DAY),
                        new SqlExpr.DateLit("0001-01-07"), d)),
                new SqlExpr.IntLit(7));
    }

    private static SqlExpr backOneDay(SqlExpr d) {
        return new SqlExpr.Call(SqlFn.ADD_INTERVAL, List.of(
                new SqlExpr.DatePartLit(DatePart.DAY),
                new SqlExpr.IntLit(-1), d));
    }

    /**
     * Pure's DISCRETE percentile (engine percentile.pure): over the sorted
     * data, {@code ip = floor(p*(n-1))}; pick {@code data[ip]} when
     * {@code (ip+1)/n > p}, else {@code data[ip+1]}. quantile_disc computes
     * a DIFFERENT rank at exact-rank points — the audit's divergence.
     */
    private static SqlExpr pureDiscretePercentile(SqlExpr list, SqlExpr p,
            boolean ascending) {
        SqlExpr sorted = new SqlExpr.Call(
                ascending ? SqlFn.LIST_SORT : SqlFn.LIST_SORT_DESC, List.of(list));
        SqlExpr n = new SqlExpr.Call(SqlFn.LIST_LENGTH, List.of(list));
        SqlExpr ip = new SqlExpr.Call(SqlFn.FLOOR, List.of(
                SqlExpr.Call.of(SqlFn.TIMES, p,
                        SqlExpr.Call.of(SqlFn.MINUS, n, new SqlExpr.IntLit(1)))));
        // real percentile.pure guards the BOUNDARIES before the rank rule:
        // pos == 0 takes the first element, pos >= n-1 the last (p=1.0
        // otherwise indexes past the end)
        SqlExpr pos = SqlExpr.Call.of(SqlFn.TIMES, p,
                SqlExpr.Call.of(SqlFn.MINUS, n, new SqlExpr.IntLit(1)));
        SqlExpr pick = new SqlExpr.Case(List.of(
                new SqlExpr.Case.When(
                        SqlExpr.Call.of(SqlFn.LESS_EQUAL, pos, new SqlExpr.IntLit(0)),
                        new SqlExpr.IntLit(1)),
                new SqlExpr.Case.When(
                        SqlExpr.Call.of(SqlFn.GREATER_EQUAL, pos,
                                SqlExpr.Call.of(SqlFn.MINUS, n, new SqlExpr.IntLit(1))),
                        n),
                new SqlExpr.Case.When(
                        SqlExpr.Call.of(SqlFn.GREATER,
                                SqlExpr.Call.of(SqlFn.PLUS, ip, new SqlExpr.IntLit(1)),
                                SqlExpr.Call.of(SqlFn.TIMES, p, n)),
                        SqlExpr.Call.of(SqlFn.PLUS, ip, new SqlExpr.IntLit(1)))),
                SqlExpr.Call.of(SqlFn.PLUS, ip, new SqlExpr.IntLit(2)), SqlExpr.Reason.OPERATOR);
        return new SqlExpr.Call(SqlFn.LIST_GET, List.of(sorted,
                new SqlExpr.Cast(pick, SqlType.Scalar.BIGINT, SqlExpr.Reason.OPERATOR)));
    }

    /** Replace bare references to {@code name} with {@code replacement}
     * across an expression tree (a 2-param comparator closing over the
     * needle in a 1-param SQL lambda); rebinding lambdas SHADOW. */
    /** A comparator whose body is bare eq/equal over its two parameters. */
    private static boolean isEqualityComparator(TypedSpec spec) {
        if (!(spec instanceof TypedLambda cmp)
                || cmp.parameters().size() != 2 || cmp.body().size() != 1
                || !(cmp.body().get(0) instanceof TypedNativeCall cc)
                || cc.args().size() != 2) {
            return false;
        }
        String fqn = Comparisons.name(cc.callee().qualifiedName());
        if (!fqn.equals("meta::pure::functions::boolean::eq")
                && !fqn.equals("meta::pure::functions::boolean::equal")) {
            return false;
        }
        // BARE parameter references only ({x,y|eq($x,$y)}) — a body like
        // {x,y|$x == 2+$y} is a CUSTOM comparator, not plain equality
        return cc.args().stream().allMatch(arg ->
                arg instanceof TypedVariable v
                        && cmp.parameters().contains(v.name()));
    }


    static SqlExpr substituteRef(SqlExpr e, String name, SqlExpr replacement) {
        return switch (e) {
            case SqlExpr.Column c when c.table() == null && name.equals(c.name()) -> replacement;
            case SqlExpr.Column c when name.equals(c.table()) ->
                    new SqlExpr.StructGet(replacement, c.name());   // $b.field over the needle
            case SqlExpr.Call c -> new SqlExpr.Call(c.fn(),
                    c.args().stream().map(a -> substituteRef(a, name, replacement)).toList());
            case SqlExpr.Cast c ->
                    new SqlExpr.Cast(substituteRef(c.value(), name,
                            replacement), c.target(), c.reason());
            case SqlExpr.ArrayLit a -> new SqlExpr.ArrayLit(a.elements().stream()
                    .map(x -> substituteRef(x, name, replacement)).toList());
            case SqlExpr.StructLit s -> new SqlExpr.StructLit(s.fields().stream()
                    .map(fl -> new SqlExpr.StructLit.Field(fl.name(),
                            substituteRef(fl.value(), name, replacement),
                            fl.declared())).toList());
            case SqlExpr.StructGet g ->
                    new SqlExpr.StructGet(substituteRef(g.source(), name, replacement), g.field());
            case SqlExpr.Case cs -> new SqlExpr.Case(
                    cs.whens().stream().map(w -> new SqlExpr.Case.When(
                            substituteRef(w.condition(), name, replacement),
                            substituteRef(w.then(), name, replacement))).toList(),
                    cs.otherwise() == null ? null
                            : substituteRef(cs.otherwise(), name, replacement), cs.reason());
            case SqlExpr.Lambda l -> l.params().contains(name)
                    ? l
                    : new SqlExpr.Lambda(l.params(), substituteRef(l.body(), name, replacement));
            // leaves pass; every other composite recurses structurally
            // (query-carrying nodes own their traversal — children() is
            // empty for them by contract)
            default -> e.mapChildren(x -> substituteRef(x, name, replacement));
        };
    }

    /** Whether a type is an instance kind (a user class or parameterized class), not a primitive. */
    /** Pure Float minimal-decimal PRINT form — owned by
     * {@link LiteralSpelling#floatPrint} (F10 proper slice 1). */
    static SqlExpr floatRepr(SqlExpr x) {
        return LiteralSpelling.floatPrint(x);
    }
    /**
     * Scans a LITERAL printf format string for the pure-only directives,
     * rewriting each to %s and wrapping the matching spread argument
     * (spread = [fmt, arg1, ...]; directive order maps to argument order).
     */
    private static void rewriteFormatDirectives(String fmt, List<SqlExpr> spread,
            List<TypedSpec> typedElems, Styled styled) {
        StringBuilder out = new StringBuilder();
        int argIdx = 1;
        int i = 0;
        while (i < fmt.length()) {
            char c = fmt.charAt(i);
            if (c != '%' || i + 1 >= fmt.length()) {
                out.append(c);
                i++;
                continue;
            }
            char d = fmt.charAt(i + 1);
            if (d == '%') {
                out.append("%%");
                i += 2;
                continue;
            }
            var typed = argIdx - 1 < typedElems.size() ? typedElems.get(argIdx - 1) : null;
            if (d == 't' && i + 2 < fmt.length() && fmt.charAt(i + 2) == '{') {
                // the pattern's end found as pure finds it, quotes read; never ending, refused with pure's words
                // (C5-J item 5, 2026-11-15: until then the first brace, and a bare IllegalStateException without one)
                int close = DateFormats.endOfPattern(fmt, i + 2);
                spread.set(argIdx, dateWithPattern(fmt.substring(i + 3, close), spread.get(argIdx)));
                out.append("%s");
                argIdx++;
                i = close + 1;
                continue;
            }
            if (d == 'f') {
                spread.set(argIdx, floatRepr(spread.get(argIdx)));
                out.append("%s");
                argIdx++;
                i += 2;
                continue;
            }
            // %r: pure's REPR — a string in quotes with \-escapes, a date
            // with its % literal prefix.
            if (d == 'r') {
                // legend-pure's representation, the edge's (census B12's 2b, 2026-11-17; the user's §10 item 8: "%r and
                // padding at the edge"): the style's facet asked with %r's own refusal -- the product refuses it by name
                spread.set(argIdx, styled.pureOnly().apply(TextRefusals::formatR).formatR(styled, typed,
                        spread.get(argIdx)));
                out.append("%s");
                argIdx++;
                i += 2;
                continue;
            }
            // %0<width>d: pure pads the DIGITS to width and then signs
            // (-3 at width 5 is '-00003'); printf's width includes the
            // sign ('-0003').
            if (d == '0') {
                int j = i + 2;
                while (j < fmt.length() && Character.isDigit(fmt.charAt(j))) {
                    j++;
                }
                if (j > i + 2 && j < fmt.length() && fmt.charAt(j) == 'd') {
                    long width = Long.parseLong(fmt.substring(i + 2, j));
                    // legend-pure's padding (the digits, then the sign): the edge's alone (D1.3, 2026-11-15), its
                    // style's facet asked with the product's refusal (B8 (i), 2026-11-17)
                    spread.set(argIdx, styled.pureOnly().apply(() -> TextRefusals.formatPadded(width))
                            .formatPadded(spread.get(argIdx), new SqlExpr.IntLit(width)));
                    out.append("%s");
                    argIdx++;
                    i = j + 1;
                    continue;
                }
            }
            // %s / bare %t over a DATE argument: pure's default date print
            // (the ISO T-form with +0000), not SQL's space-separated cast.
            if ((d == 's' || d == 't') && typed != null) {
                SqlExpr dp = datePrintOf(styled, typed, spread.get(argIdx));
                if (dp != null) {
                    spread.set(argIdx, dp);
                    out.append("%s");
                    argIdx++;
                    i += 2;
                    continue;
                }
            }
            // %s over a number: pure prints the value's toString (format('got %s', [2]) is 'got 2'); printf's %s
            // takes text, and DuckDB's refuses an integer (2026-11-04, the asserts-as-plan-nodes program: the format
            // overload of an assert's message reached it -- PCT formats no number by %s)
            if (d == 's' && typed != null && typed.info().type() instanceof Type.Primitive p
                    && (p == Type.Primitive.INTEGER || p == Type.Primitive.FLOAT || p == Type.Primitive.DECIMAL
                            || p == Type.Primitive.NUMBER)) {
                spread.set(argIdx, pureToString(styled, p, spread.get(argIdx)));
                out.append("%s");
                argIdx++;
                i += 2;
                continue;
            }
            out.append('%').append(d == 't' ? 's' : d);
            argIdx++;
            i += 2;
        }
        spread.set(0, new SqlExpr.StringLit(out.toString()));
    }

    /**
     * %t{pattern}: an optional leading {@code [Zone]} formats the value in
     * that zone — the shift and the {@code Z} offset suffix both compute IN
     * SQL (ICU timezone()); without a zone, values are UTC and {@code Z}
     * renders the literal +0000 (via the token table).
     */
    private static SqlExpr dateWithPattern(String pattern, SqlExpr arg) {
        if (!pattern.startsWith("[") || pattern.indexOf(']') < 0) {
            return SqlExpr.Call.of(SqlFn.STRFTIME, arg,
                    new SqlExpr.FormatLit(DateFormats.javaDateToParts(pattern)));
        }
        int zb = pattern.indexOf(']');
        String zone = pattern.substring(1, zb);
        String pat = pattern.substring(zb + 1);
        // the offset is an UNQUOTED Z: a quoted one is text, as in pure (C5-J item 5, 2026-11-15)
        boolean offsetSuffix = pat.endsWith("Z") && DateFormats.unquoted(pat, 'Z').contains(pat.length() - 1);
        if (offsetSuffix) {
            pat = pat.substring(0, pat.length() - 1);
        }
        if (!DateFormats.unquoted(pat, 'Z').isEmpty()) {
            // a construct not implemented, refused by name as DateFormats refuses an unsupported token (the C4 final fix
            // round's B4, 2026-11-14: until then a bare IllegalStateException, which the server answered 500 as a bug)
            throw new NotImplementedException(
                    "a zone-shifted date pattern supports Z only as a suffix: " + pattern);
        }
        SqlExpr wall = SqlExpr.Call.of(SqlFn.TIMEZONE, new SqlExpr.StringLit(zone),
                SqlExpr.Call.of(SqlFn.TIMEZONE, new SqlExpr.StringLit("UTC"), arg));
        SqlExpr shifted = SqlExpr.Call.of(SqlFn.STRFTIME, wall,
                new SqlExpr.FormatLit(DateFormats.javaDateToParts(pat)));
        if (!offsetSuffix) {
            return shifted;
        }
        SqlExpr off = SqlExpr.Call.of(SqlFn.DATE_DIFF,
                new SqlExpr.DatePartLit(DatePart.MINUTE), arg, wall);
        SqlExpr absOff = SqlExpr.Call.of(SqlFn.ABS, off);
        SqlExpr hh = SqlExpr.Call.of(SqlFn.LPAD,
                str(SqlExpr.Call.of(SqlFn.INT_DIVIDE, absOff, new SqlExpr.IntLit(60))),
                new SqlExpr.IntLit(2), new SqlExpr.StringLit("0"));
        SqlExpr mm = SqlExpr.Call.of(SqlFn.LPAD,
                str(SqlExpr.Call.of(SqlFn.MOD, absOff, new SqlExpr.IntLit(60))),
                new SqlExpr.IntLit(2), new SqlExpr.StringLit("0"));
        SqlExpr sign = new SqlExpr.Case(List.of(new SqlExpr.Case.When(
                SqlExpr.Call.of(SqlFn.LESS, off, new SqlExpr.IntLit(0)),
                new SqlExpr.StringLit("-"))), new SqlExpr.StringLit("+"), SqlExpr.Reason.PRINT);
        return cat(shifted, sign, hh, mm);
    }



    /** A date's text in a format slot ({@code %s}), or null when not a date: a DateTime's the product's
     *  ({@link SqlFn#DATETIME_TO_TEXT}, D1.2), any other date literal's as written. */
    static @com.legend.base.Nullable SqlExpr datePrintOf(Styled styled, TypedSpec typed, SqlExpr e) {
        if (typed.info().type() == Type.Primitive.DATE_TIME) {
            return dateTimeOf(styled, typed, e);
        }
        return dateLiteralText(typed);
    }

    /** A DateTime's text under the style ({@link Styled#dateTimes}, the audit's K15, 2026-11-17): a literal's written
     *  text handed to the style's form, which the product's ignores and the edge's prints. */
    private static SqlExpr dateTimeOf(Styled styled, TypedSpec spec, SqlExpr e) {
        return styled.dateTimes().dateTimeText(e, spec instanceof TypedCDate cd ? cd.value().canonicalText() : null);
    }

    // (FORMAT_R_DATE_TIMES, format's %r of a DateTime in legend-pure's print form on every style: gone 2026-11-17 with
    // census B12's 2b -- %r is the edge's, its DateTime the style's two-form text)

    static boolean isClassish(Type t) {
        // a WRAPPED RELATION is a GenericType but NOT an instance kind —
        // a relation-valued collection's containment is real membership
        // over its column values (Row-vs-Relation: the wrapped table
        // must classify exactly like the bare struct always did).
        return (t instanceof Type.ClassType && !PlatformTypes.isVariant(t)
                        && !PlatformTypes.isAny(t) && !PlatformTypes.isNil(t))
                || (t instanceof Type.GenericType && !Type.isRelation(t));
    }

    /** A collection's size as its typed multiplicity states it, where the bounds are one number (a literal list's
     *  {@code [2]}); {@code counted}, the database's count, otherwise. Read from the frontend's annotation (invariant 2
     *  MAY: read type annotations), never computed here; a raise's operand only, its guard keeps the count (stage B's
     *  B1, H13 §11: the site's record then carries the size as a literal). */
    static SqlExpr statedSize(TypedSpec arg, SqlExpr counted) {
        Integer k = exactSize(arg);
        return k != null ? new SqlExpr.IntLit(k) : counted;
    }

    /** {@code arg}'s size where its typed multiplicity states one number ({@code [2]}), else null: the frontend's
     *  annotation read, never counted ({@link #statedSize}; {@code SqlExpr.CheckedOne#statedSize}). */
    static @com.legend.base.Nullable Integer exactSize(TypedSpec arg) {
        return arg.info().multiplicity() instanceof Multiplicity.Bounded b && b.upper() != null
                && b.upper().equals(b.lower()) ? b.lower() : null;
    }

    /** The static text of a date literal that is no DateTime (a StrictDate, a year, a month): components padded, as
     *  written. {@code null} for a non-literal. A DateTime's is {@link #dateTimeText}'s node (D1.2). */
    static @com.legend.base.Nullable SqlExpr dateLiteralText(TypedSpec spec) {
        return spec instanceof TypedCDate cd ? new SqlExpr.StringLit(cd.value().canonicalText()) : null;
    }

    /** Partial-date-literal precision: 1 = year, 2 = year-month; null otherwise. */
    /** Split-part FIELD COUNT of a partial (year / year-month) literal —
     * derived from the one precision ladder, not a second scale. */
    static @com.legend.base.Nullable Integer partialPrecision(TypedSpec t) {
        if (t instanceof TypedCDate d) {
            return switch (d.value().precision()) {
                case YEAR -> 1;
                case MONTH -> 2;
                default -> null;
            };
        }
        return null;
    }

    /** The toOne AGG-STRIP (STAMP_DISCIPLINE_PROGRAM, C2 key insight):
     * dropping the LIST collect on a subquery operand yields SQL's
     * NATIVE scalar-subquery semantics — pure's checked toOne (>1 rows
     * raises, 1 yields the value, 0 rows NULL, the engine-noOp empty
     * the corpus pins). Only the EXACT plain single-projection
     * non-distinct no-groupBy shape strips. Moved from the dissolved
     * ListShapes. Package-private: {@code Lowerer#scalarRoot} uses the
     * recognizer half to spot the SAME shape at the statement root,
     * where it keeps the LIST instead (egress slice A). */
    static @com.legend.base.Nullable SqlExpr aggStrip(SqlExpr e) {
        if (!(e instanceof SqlExpr.ScalarSubquery sq
                && sq.subquery() instanceof SqlSelect ss
                && ss.projections().size() == 1
                && ss.projections().get(0).expr()
                        instanceof SqlAgg.Reducer r
                && r.fn() == SqlAgg.Fn.LIST
                && !r.distinct()
                && r.args().size() == 1
                && ss.groupBy().isEmpty())) {
            return null;
        }
        return new SqlExpr.ScalarSubquery(ss.withProjections(
                List.of(new SqlSelect.Projection(
                        r.args().get(0),
                        ss.projections().get(0).alias(),
                        ss.projections().get(0).out()))));
    }

    /** The reduction rules' identity-arm guard — Stamps.toOne, the
     * historical upper==1 reading preserved verbatim (see Stamps for
     * the empty-identity fork this deliberately does NOT change). */
    /** A list aggregate whose Pure value over the EMPTY list is the unit
     * ({@code plus([]) = sum([]) = 0}, {@code times([]) = 1}; the interpreter's
     * {@code Plus.java} case 0 and {@code plus.pure:20-23}): DuckDB's
     * {@code list_sum([])} and {@code list_aggregate([], 'product')} are
     * NULL, so the unit is coalesced in, spelled in the Pure return kind
     * (rebuild W0.6 push 11, homework 4 H, E8). The group and window forms
     * stay NULL over an all-NULL group: PCT and the engine agree there. */
    /** An Integer list's product, exact and an Integer: the list folded with TIMES (the lambda's parameters stamped
     *  as the list's element, so the running product stays in its integer domain), the empty list's product 1
     *  ({@code times([])} is 1, {@code plus.pure}'s rule). */
    private static SqlExpr integerProduct(SqlExpr list) {
        return new SqlExpr.Case(
                List.of(new SqlExpr.Case.When(
                        SqlExpr.Call.of(SqlFn.EQUAL, SqlExpr.Call.of(SqlFn.LIST_LENGTH, list), new SqlExpr.IntLit(0)),
                        new SqlExpr.IntLit(1))),
                SqlExpr.Call.of(SqlFn.LIST_REDUCE, list,
                        new SqlExpr.Lambda(List.of("_ta", "_tb"),
                                SqlExpr.Call.of(SqlFn.TIMES,
                                        SqlExpr.Column.param("_ta", list),
                                        SqlExpr.Column.param("_tb", list)))), SqlExpr.Reason.OPERATOR);
    }

    private static SqlExpr emptyAs(SqlFn agg, SqlExpr list, TypedNativeCall n, long unit) {
        if (!(n.info().type() instanceof Type.Primitive p) || !p.isNumeric()) {
            // numeric returns only (E8); the string form of plus has its own path
            return SqlExpr.Call.of(agg, list);
        }
        SqlExpr zero = n.info().type() == Type.Primitive.FLOAT
                ? new SqlExpr.FloatLit(unit)
                : n.info().type() == Type.Primitive.DECIMAL
                        ? new SqlExpr.DecimalLit(java.math.BigDecimal.valueOf(unit))
                        : new SqlExpr.IntLit(unit);
        return SqlExpr.Call.of(SqlFn.COALESCE, SqlExpr.Call.of(agg, list), zero);
    }

    static boolean isToOne(TypedSpec arg) {
        return Stamps.toOne(arg);
    }

    /** {@code lowered} as a tagged list (track L, 2026-10-29): one already, or a Number-LUB literal mix read as its
     *  kinds ({@link MixedEncoding#mixedNumericLiteral}); null otherwise. */
    static SqlExpr.@com.legend.base.Nullable TaggedList asTaggedList(TypedSpec spec, SqlExpr lowered) {
        if (lowered instanceof SqlExpr.TaggedList tl) {
            return tl;
        }
        SqlExpr.TaggedList numbers = MixedEncoding.mixedNumericLiteral(spec, lowered);
        if (numbers != null) {
            return numbers;
        }
        // a Date-LUB mix ([%2014-01-01, %2014-01-01T10:00:00]: a StrictDate, a DateTime, a partial date together):
        // the plain arm's array coerces them to one SQL type; read as its kinds where every element is of one
        // (the spelling carrier's sort encoded exactly these, L2 2026-10-29)
        if (spec instanceof TypedCollection c && lowered instanceof SqlExpr.ArrayLit la
                && c.info().type() == Type.Primitive.DATE && c.elements().size() >= 2
                && la.elements().size() == c.elements().size()
                && c.elements().stream().map(e -> e.info().type()).distinct().count() > 1) {
            return MixedEncoding.taggedList(c, la.elements());
        }
        return null;
    }

    /** The empty list -- the NULL value, bottom -- conformed to its pure element's array (the typedList door,
     *  §4bZ-U), so its min or max is a NULL of the element's type: over Nil's text carrier it is text, which a typed
     *  database's print of a Number or a Date refuses (BigQuery: []->cast(@Number)->max() compared a STRING with a
     *  FLOAT64, []->cast(@Date)->max() was a FORMAT_DATETIME of a STRING; on the lane 2026-10-21). A typed list passes
     *  untouched. */
    /**
     * A REDUCTION OF A RELATION'S MAP, {@code $px->map(r|$r.date)->max()}: the relation's values aggregated where they
     * are, {@code (SELECT MAX(value) FROM ...)}, never collected into a list first -- the list a database without
     * lists cannot hold (decision 8 of docs/TS_DECISIONS_2026_11_07.md, 2026-11-07: the data's last date as a
     * scalar). {@code arg} is {@link ValueCollections#collectAsList}'s subquery, its nulls dropped (CompactList) or
     * not; MAX and MIN skip NULLs and answer NULL over no rows, as the list's reduction does.
     * Null where {@code arg} is no such list.
     */
    private static @com.legend.base.Nullable SqlExpr reducedOverRelation(SqlExpr arg, SqlAgg.Fn fn) {
        SqlExpr list = arg instanceof SqlExpr.CompactList c ? c.list() : arg;
        if (!(list instanceof SqlExpr.ScalarSubquery q) || !(q.subquery() instanceof com.legend.sql.SqlSelect s)
                || s.projections().size() != 1 || !(s.projections().get(0).expr() instanceof SqlAgg.Reducer r)
                || r.fn() != SqlAgg.Fn.LIST || r.args().size() != 1 || r.distinct() || !r.orderBy().isEmpty()
                || r.args().get(0) instanceof SqlExpr.ArrayLit || !s.groupBy().isEmpty()) {
            return null;
        }
        SqlAgg.Reducer reduced = new SqlAgg.Reducer(fn, r.args(), false, List.of());
        if (!(reduced.type() instanceof com.legend.sql.TypeFact.Typed t)) {
            return null;
        }
        return new SqlExpr.ScalarSubquery(s.withProjections(List.of(new com.legend.sql.SqlSelect.Projection(reduced,
                null, new com.legend.sql.OutputCol("value", t.type(), true)))));
    }

    private static SqlExpr emptyConformed(SqlExpr list, TypedSpec arg) {
        return list.type() instanceof com.legend.sql.TypeFact.Bottom
                ? PureSql.typedList(list, arg.info().type())
                : list;
    }


    /** A literal boolean argument; LOUD otherwise (never a silent default). */
    private static boolean boolLiteral(TypedSpec arg,
            String what) {
        if (arg instanceof TypedCBoolean b) {
            return b.value();
        }
        throw new IllegalStateException(what + " must be a literal boolean, got "
                + arg.getClass().getSimpleName());
    }





    /** ISO day numbers of the pure {@code DayOfWeek} enum (Monday=1). */
        /** {@code mostRecentDayOfWeek}/{@code previousDayOfWeek}: the anchored
     * shift per the engine H2 formula. {@code strict} excludes the anchor
     * day itself (previous). */
        static String enumName(TypedSpec arg) {
        if (arg instanceof TypedEnumValue ev) {
            return ev.value();
        }
        // a VARIABLE unit is valid pure — an unimplemented form, not a
        // resolver bug (C1.5 crash-on-valid)
        throw new com.legend.error.NotImplementedException(
                "a non-literal DurationUnit argument ("
                + arg.getClass().getSimpleName() + ") is not modeled");
    }

    /**
     * The precision RANK of a date argument (0=year .. 6=subsecond): a
     * LITERAL answers from its own written precision; a column from its
     * Pure type (StrictDate = day, DateTime = SQL TIMESTAMP = full); the
     * abstract Date is undecidable and refuses loudly.
     */
    static PureDateLiteral.Precision datePrecision(TypedSpec arg) {
        if (arg instanceof TypedCDate d) {
            return d.value().precision();
        }
        // A date() CONSTRUCTOR call's precision is its ARITY — the static
        // return type says DateTime for every arity (audit: hasMinute of
        // date(y,mo,d,h) answered true).
        if (arg instanceof TypedNativeCall dc
                && dc.callee().qualifiedName().equals("meta::pure::functions::date::date")) {
            return switch (dc.args().size()) {
                case 1 -> PureDateLiteral.Precision.YEAR;
                case 2 -> PureDateLiteral.Precision.MONTH;
                case 3 -> PureDateLiteral.Precision.DAY;
                case 4 -> PureDateLiteral.Precision.HOUR;
                case 5 -> PureDateLiteral.Precision.MINUTE;
                default -> dc.args().get(5).info().type()
                        == Type.Primitive.FLOAT
                        || dc.args().get(5).info().type()
                                == Type.Primitive.DECIMAL
                        ? PureDateLiteral.Precision.SUBSECOND
                        : PureDateLiteral.Precision.SECOND;
            };
        }
        var t = arg.info().type();
        if (t == Type.Primitive.DATE_TIME) {
            return PureDateLiteral.Precision.SUBSECOND;
        }
        if (t == Type.Primitive.STRICT_DATE) {
            return PureDateLiteral.Precision.DAY;
        }
        throw new IllegalStateException("a date-precision predicate over the"
                + " abstract Date type is not statically decidable — declare"
                + " the value StrictDate or DateTime");
    }


    /** A STRING-target WIRE conformance cast ({@code castAsDeclared}) at
     * a projected CELL ROOT unwraps — the engine's TDS cell keeps the RAW
     * column value there (tree.pure asserts Long over a String-declared
     * property; the goldens never spell wire casts). Non-String targets
     * keep the cast (boolean.pure asserts true over a 'true'/'false'
     * STRING mapping — the engine converts TOWARD Boolean, referee-
     * proven: unscoped unwrap regressed tests/mapping 9->7). CONSUMED
     * positions keep the cast always (audit 19 F7: DuckDB does not
     * wire-convert where H2 does). */

    // the registry is a constant of the process from here on (2026-11-09, base.Sealed: a write after this is refused)
    static {
        RULES.seal();
    }

    /** {@code removeDuplicates}' rule, with which kinds can be equal inside a mixed list ({@link KindFamilies}: the
     *  relation the comparison compares by, which its rule passes). */
    static Rule removeDuplicatesRule(KindFamilies families) {
        return (n, args) -> {
                // a TO-ONE value is its own dedup — but the output is
                // [*]-typed, so it must stay LIST-shaPED for consumers
                // (the root UNNEST, downstream list ops)
                if (isToOne(n.args().get(0))) {
                    return new SqlExpr.ArrayLit(List.of(args.get(0)));
                }
                if (args.size() < 2 || isEqualityComparator(n.args().get(n.args().size() - 1))) {
                    // Variants deduplicated by equality (the elements, or a key's values): only identity decides
                    // (register S401), refused by name
                    com.legend.compiler.spec.typed.VariantEquality.refuseAmong(n.args().size() == 3
                            && n.args().get(1) instanceof com.legend.compiler.spec.typed.TypedLambda k
                            && !k.body().isEmpty() ? k.body().get(k.body().size() - 1) : n.args().get(0));
                }
                // a MIXED list (track L, 2026-10-29): the first position of each element kept -- by the element's
                // kind and value, or by the comparator over the elements at two positions (the binding convention:
                // the lambda's parameters are the elements at the positions it ranges over)
                SqlExpr.TaggedList mixed = asTaggedList(n.args().get(0), args.get(0));
                if (mixed != null) {
                    int depth = Dedup.countDedups(n.args().get(n.args().size() - 1));
                    if (args.size() < 2 || isEqualityComparator(n.args().get(n.args().size() - 1))) {
                        return TaggedLists.dedup(mixed, depth, (p, q) -> TaggedLists.sameElement(mixed, p, q, families));
                    }
                    if (!(args.get(args.size() - 1) instanceof SqlExpr.Lambda eq) || eq.params().size() != 2) {
                        throw new IllegalStateException("removeDuplicates comparator must be a 2-parameter function");
                    }
                    UnaryOperator<SqlExpr> key = args.size() == 3 && args.get(1) instanceof SqlExpr.Lambda k
                            && k.params().size() == 1
                            ? v -> substituteRef(k.body(), k.params().get(0), v) : UnaryOperator.identity();
                    return TaggedLists.dedup(mixed, depth, (prior, cand) -> substituteRef(
                            substituteRef(eq.body(), eq.params().get(0), key.apply(prior)),
                            eq.params().get(1), key.apply(cand)));
                }
                if (args.size() < 2 || isEqualityComparator(n.args().get(n.args().size() - 1))) {
                    return ListEncodings.orderedDedup(args.get(0));
                }
                if (!(args.get(args.size() - 1) instanceof SqlExpr.Lambda eq)
                        || eq.params().size() != 2) {
                    throw new IllegalStateException("removeDuplicates comparator"
                            + " must be a 2-parameter function");
                }
                UnaryOperator<SqlExpr> key =
                        args.size() == 3 && args.get(1) instanceof SqlExpr.Lambda k
                                && k.params().size() == 1
                        ? v -> substituteRef(k.body(), k.params().get(0), v)
                        : UnaryOperator.identity();
                // NESTED dedups reuse these accumulator names — an inner
                // comparator's lambdas would CAPTURE the outer's refs
                // (audit). The suffix is the count of dedup calls inside
                // this one's own subtree: deterministic, and strictly
                // larger for the outer of any nested pair.
                int depth = Dedup.countDedups(n.args().get(n.args().size() - 1));
                // empty/NULL lists conform to the pure element's array
                // (§4bZ-U — the typedList door: the dedup encoding's own
                // param doors then stamp everything downstream)
                return Dedup.keptDedup(
                        PureSql.typedList(args.get(0),
                                n.args().get(0).info().type()),
                        depth, (prior, cand) -> substituteRef(
                        substituteRef(eq.body(), eq.params().get(0), key.apply(prior)),
                        eq.params().get(1), key.apply(cand)));
            };
    }

    /** HOW A LIST AND A VALUE SOUGHT IN IT ARE READ before the database compares them, which a membership's rule
     *  passes: the product's one equality's reading ({@link Equalities#member}), or the two as given
     *  ({@link #asGiven}: a compatibility door's membership is the database's own). */
    @FunctionalInterface
    interface Reading {
        Equalities.Member of(TypedNativeCall n, TypedSpec listSpec, SqlExpr list, TypedSpec soughtSpec, SqlExpr sought);
    }

    private static Equalities.Member asGiven(TypedNativeCall n, TypedSpec listSpec, SqlExpr list, TypedSpec soughtSpec,
            SqlExpr sought) {
        return new Equalities.Member(null, list, sought);
    }

    /** {@code contains}' rule (a collection's and a String's), with which kinds can be equal inside a mixed list
     *  ({@link KindFamilies}) and how a list of one kind and the value are read ({@link Reading}). */
    static Rule containsRule(KindFamilies families, Reading reading) {
        return (n, args) -> {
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
                    return new SqlExpr.BoolLit(false);
                }
                if (collCallee) {
                    args = new java.util.ArrayList<>(args);
                    args.set(0, PureSql.asList(args.get(0),
                            !isToOne(n.args().get(0))));
                }
                // contains(coll, val, comparator): filter by the comparator
                // against the needle, then non-empty. SQL lambdas are
                // positional and list_filter is 1-param — the needle
                // parameter closes over by SUBSTITUTION.
                if (args.size() == 3 && args.get(2) instanceof SqlExpr.Lambda comp
                        && comp.params().size() == 2 && args.get(0) instanceof SqlExpr.TaggedList tlc) {
                    // a mixed list (track L): the comparator over the needle and the element at each position
                    return TaggedLists.containsBy(tlc, args.get(1), comp);
                }
                if (args.size() == 3 && args.get(2) instanceof SqlExpr.Lambda comp
                        && comp.params().size() == 2) {
                    // pure contains.pure: exists(x | $comparator->eval($value, $x))
                    // — the FIRST comparator param binds the NEEDLE, the
                    // second each element (C1.5b; the reversed binding sent
                    // [1,2,3]->contains(5, {v,e|$v>$e}) the wrong way)
                    SqlExpr needle = args.get(1);
                    SqlExpr body = substituteRef(comp.body(), comp.params().get(0), needle);
                    return new SqlExpr.Call(SqlFn.GREATER, List.of(
                            SqlExpr.Call.of(SqlFn.LIST_LENGTH,
                                    SqlExpr.Call.of(SqlFn.LIST_FILTER, args.get(0),
                                            new SqlExpr.Lambda(
                                                    List.of(comp.params().get(1)), body))),
                            new SqlExpr.IntLit(0)));
                }
                // TO-ONE singleton-literal needle (['ISIN2']) unwraps
                if (args.get(1) instanceof SqlExpr.ArrayLit al
                        && al.elements().size() == 1
                        && isToOne(n.args().get(1))) {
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
                    return CollectionLanes.nullMembership(args.get(0));
                }
                // the TDSNull sentinel (^TDSNull() travels as the literal
                // string 'TDSNull' on the wire) probes for a NULL cell —
                // against a NON-string element list the string could never
                // match anyway (today it dies as a cross-type comparison)
                if (args.get(1) instanceof SqlExpr.StringLit snl
                        && "TDSNull".equals(snl.value())
                        && elem != Type.Primitive.STRING) {
                    return CollectionLanes.nullMembership(args.get(0));
                }
                if (!collCallee) {
                    // string::contains, [1] or engine's [0..1] overload
                    // (stringExtension.pure:21: isNotEmpty && contains) —
                    // same guard as startsWith/endsWith; STRPOS' accidental
                    // NULL>0 was filter-equivalent but NULL != false in value
                    // position
                    return NullSemantics.optionalOperandGuards(n, args,
                            new SqlExpr.Call(SqlFn.GREATER, List.of(
                                    new SqlExpr.Call(SqlFn.STRPOS, args),
                                    new SqlExpr.IntLit(0))));
                }
                // a MIXED list (track L, 2026-10-29; an Any-LUB literal, or a Number-LUB literal mix read as one):
                // membership by the needle's kind's channel, a tagged needle by element; a kind the list has no
                // channel for (an instance, another kind) is a member of nothing
                SqlExpr.TaggedList mixedColl = asTaggedList(n.args().get(0), args.get(0));
                if (mixedColl != null) {
                    return args.get(1) instanceof SqlExpr.Tagged needleT
                            ? TaggedLists.containsElement(mixedColl, needleT, families)
                            : TaggedLists.contains(mixedColl,
                                    MixedEncoding.kindOfValue(n.args().get(1), args.get(1)), args.get(1),
                                    n.args().get(1).info().type(), families);
                }
                // THE READING of the list and the needle (step 6B, slice 5): by the product's one equality, two kinds
                // the query's text names that can never be equal are no member, both sides still evaluated, and a
                // date-time written as its text meets held ones by their instants
                Equalities.Member member = reading.of(n, n.args().get(0), args.get(0), n.args().get(1), args.get(1));
                if (member.never() != null) {
                    return member.never();
                }
                args = List.of(member.list(), member.needle());
                // A heterogeneous (Any) list is variant-wrapped — wrap the
                // needle the same way so containment compares JSON to JSON.
                // This MUST precede the cross-kind rule: an Any list can
                // legitimately contain an instance (audit: class-in-mixed-list
                // containment was constant FALSE).
                if (PlatformTypes.isAny(elem)) {
                    return new SqlExpr.Membership(
                            SqlExpr.Call.of(SqlFn.TO_VARIANT, args.get(1)),
                            args.get(0));
                }
                // Pure equality never relates an instance to a primitive —
                // CONCRETE cross-kind containment is statically FALSE (SQL
                // list_contains would refuse to even type it).
                if (isClassish(elem) != isClassish(val)) {
                    return new SqlExpr.BoolLit(false);
                }
                // NULL-safe: containment in a NULL list (toMany over JSON
                // null) is pure's empty-collection FALSE, not SQL NULL.
                return SqlExpr.Call.of(SqlFn.COALESCE,
                        new SqlExpr.Membership(args.get(1), args.get(0)),
                        new SqlExpr.BoolLit(false));
            };
    }

    /** {@code in}'s rule, with which kinds can be equal inside a mixed list ({@link KindFamilies}) and how the
     *  value and a list of one kind are read ({@link Reading}). */
    static Rule inRule(KindFamilies families, Reading reading) {
        return (n, args) -> {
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
                    && !isToOne(n.args().get(1));
            SqlExpr raw = CastPolicy.comparisonWireOperand(n.args().get(0), args.get(0),
                    n.args().get(1));
            // a MIXED list (track L, 2026-10-29): membership by the needle's kind's channel
            SqlExpr.TaggedList tl = asTaggedList(n.args().get(1), args.get(1));
            if (tl != null) {
                return raw instanceof SqlExpr.Tagged needleT
                        ? TaggedLists.containsElement(tl, needleT, families)
                        : TaggedLists.contains(tl, MixedEncoding.kindOfValue(n.args().get(0), raw), raw,
                                n.args().get(0).info().type(), families);
            }
            // THE READING of the needle and the list, as contains' (step 6B, slice 5): by the product's one equality,
            // two kinds that can never be equal are no member, both sides still evaluated, and a date-time written
            // as its text meets held ones by their instants, as a list's membership
            Equalities.Member member = reading.of(n, n.args().get(1), args.get(1), n.args().get(0), raw);
            if (member.never() != null) {
                return member.never();
            }
            if (member.list() != args.get(1) || member.needle() != raw) {
                // (a list of one the SQL writes as its one value is compared with the needle)
                return SqlExpr.Call.of(SqlFn.COALESCE, Equalities.aList(member.list())
                        ? new SqlExpr.Membership(member.needle(), member.list())
                        : SqlExpr.Call.of(SqlFn.EQUAL, member.needle(), member.list()), new SqlExpr.BoolLit(false));
            }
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
        };
    }

    /** {@code indexOf}: a list's (0-based, -1 on a miss) or a String's, by the resolved callee, the list and the
     *  value read as the rule passes ({@link Reading}): the product's by the one equality ({@link Equalities#member});
     *  a compatibility door's keeps the database's own position ({@link #threeNumberTypesAndWrittenDatePrecision}). */
    static Rule indexOfRule(Reading reading) {
        return (n, args) -> {
            // Dispatch on the RESOLVED CALLEE's declared param: a [*]
            // set is the LIST search (collection::indexOf), a [1]
            // string the SUBSTRING search — never the operand's SQL
            // shape (C1: scalar-stamped singletons lower scalar; the
            // old type+ArrayLit sniff sent ['a']->indexOf to strpos).
            boolean listCallee = !(n.callee().parameters().get(0)
                    .multiplicity() instanceof Multiplicity.Bounded pb
                    && pb.upper() != null && pb.upper() <= 1);
            if (listCallee || n.args().get(0).info().type() != Type.Primitive.STRING) {
                // a Variant's position: among Variants only identity decides (register S401), refused by name;
                // among values of other types alone it is never found
                if (com.legend.compiler.spec.typed.VariantEquality.between(n.args().get(0), n.args().get(1))
                        == com.legend.compiler.spec.typed.VariantEquality.Verdict.DISJOINT) {
                    return new SqlExpr.IntLit(-1);
                }
                // LIST indexOf: 0-based, -1 on a miss; the operand
                // conforms to the list contract by stamp (asList)
                // and COMPACTS on the value lane (§5 positional
                // consumer — R1 instrument).
                SqlExpr list = CollectionLanes.compactIfValueLane(n.args().get(0),
                        PureSql.asList(args.get(0), !isToOne(n.args().get(0))));
                // the one equality's reading of the list and the needle, as contains' (step 6B, slice 5): two
                // kinds that can never be equal are found nowhere, both sides still evaluated
                Equalities.Member member = reading.of(n, n.args().get(0), list, n.args().get(1), args.get(1));
                if (member.never() != null) {
                    return new SqlExpr.Case(List.of(new SqlExpr.Case.When(member.never(), new SqlExpr.IntLit(0))),
                            new SqlExpr.IntLit(-1), SqlExpr.Reason.OPERATOR);
                }
                return new SqlExpr.Call(SqlFn.MINUS, List.of(
                        new SqlExpr.Call(SqlFn.COALESCE, List.of(
                                new SqlExpr.Call(SqlFn.LIST_POSITION, List.of(member.list(), member.needle())),
                                new SqlExpr.IntLit(0))),
                        new SqlExpr.IntLit(1)));
            }
            if (args.size() == 3) {
                // PURE's indexOf(s, sub, from) (A3, piece 2; register S134): Java's String.indexOf(sub, from) --
                // a 0-based from clamped to [0, the length] (a from past the end finds the empty text at the
                // length, and nothing else), a 0-based hit, -1 on a miss. Search the suffix that starts at from,
                // re-base a hit. The upper clamp is the database's (the text's length) and only an empty search
                // can tell it: it is folded away for a from no literal above 0 and for a non-empty literal search
                // (facts of the program's constants; the A3 review's P2-S2, 2026-11-20)
                SqlExpr from = args.get(2);
                Long f0 = from instanceof SqlExpr.IntLit il ? il.value() : null;
                boolean clampAtLength = (f0 == null || f0 > 0)
                        && !(args.get(1) instanceof SqlExpr.StringLit sl && !sl.value().isEmpty());
                SqlExpr from0 = f0 != null
                        ? new SqlExpr.IntLit(Math.max(f0, 0))
                        : SqlExpr.Call.of(SqlFn.GREATEST, from, new SqlExpr.IntLit(0));
                if (clampAtLength) {
                    from0 = SqlExpr.Call.of(SqlFn.LEAST, from0, SqlExpr.Call.of(SqlFn.LENGTH, args.get(0)));
                }
                SqlExpr from1 = from0 instanceof SqlExpr.IntLit il0
                        ? new SqlExpr.IntLit(il0.value() + 1)
                        : SqlExpr.Call.of(SqlFn.PLUS, from0, new SqlExpr.IntLit(1));
                SqlExpr suffix = new SqlExpr.Call(SqlFn.SUBSTRING, List.of(args.get(0), from1));
                SqlExpr k = new SqlExpr.Call(SqlFn.STRPOS, List.of(suffix, args.get(1)));
                return new SqlExpr.Case(List.of(new SqlExpr.Case.When(
                        SqlExpr.Call.of(SqlFn.GREATER, k, new SqlExpr.IntLit(0)),
                        SqlExpr.Call.of(SqlFn.MINUS, SqlExpr.Call.of(SqlFn.PLUS, k, from0),
                                new SqlExpr.IntLit(1)))),
                        new SqlExpr.IntLit(-1), SqlExpr.Reason.OPERATOR);
            }
            // PURE's indexOf(s, sub) (A3 of the compatibility program, piece 2, 2026-11-19; the user's D1; register
            // S134): Java's String.indexOf -- 0-based, -1 on a miss. STRPOS is 1-based with 0 on a miss, so minus
            // one is exact for both. legend-engine's 1-based locate is what the islands and the ###Relational
            // dynaFunctions say by name (sqlPosition, above); the legend-engine door marks or refuses a store-routed
            // call
            return SqlExpr.Call.of(SqlFn.MINUS, new SqlExpr.Call(SqlFn.STRPOS, args), new SqlExpr.IntLit(1));
        };
    }

    /** The optional-needle {@code in}: false for the empty needle, else {@code in}'s answer, never NULL. */
    static Rule inOfOptionalRule(Rule in) {
        return (n, args) -> args.get(0) instanceof SqlExpr.NullLit ? new SqlExpr.BoolLit(false)
                : SqlExpr.Call.of(SqlFn.COALESCE, in.apply(n, args), new SqlExpr.BoolLit(false));
    }

    /** THE COMPATIBILITY DOORS' COMPARISON ({@code Pure.Lite.EQUAL_AS_WRITTEN} and its siblings, {@code
     *  builtin.Comparisons.doors}): the rule of lite's overload the function stands beside, with an Integer, a Float
     *  and a Decimal THREE TYPES -- never equal inside a mixed list ({@code [3, 'a']->contains(3D)} is false, {@code
     *  [3, 3D]->removeDuplicates()} keeps both) and, where their types are known only when the query runs, compared
     *  by the database with nothing refused -- and a date's WRITTEN PRECISION part of its value (one built to the
     *  hour or the minute is never equal to a full date-time: run upstream 2026-11-27; the product compares the two
     *  by their instant, register S399). Not the product's rule, which calls an Integer and a Decimal of one value
     *  equal and refuses an exact number's column against a Float's ({@code HeldKinds}); the product's plan of two
     *  whole sides does not run for it either ({@code Lowerer.wholeSides}). A call that meets none of this is
     *  written exactly as lite's own rule writes it. (Until step 6B's slice 7 this was a rule both doors' tables
     *  named for lite's functions, {@code NamedRule.THREE_NUMBER_TYPES_AND_WRITTEN_DATE_PRECISION}.) */
    static SqlExpr threeNumberTypesAndWrittenDatePrecision(TypedNativeCall n, List<SqlExpr> args) {
        com.legend.model.FunctionId id = Comparisons.lites(n.callee().id());
        KindFamilies three = KindFamilies.EACH_TYPE;
        if (id.equals(com.legend.model.FunctionId.of(Pure.IN__ANY_0_1__ANY_MANY))) {
            return inOfOptionalRule(inRule(three, Scalars::asGiven)).apply(n, args);
        }
        if (com.legend.model.FunctionId.all(Pure.AT_BOOLEAN_LESS_THAN, Pure.AT_BOOLEAN_LESS_THAN_EQUAL,
                Pure.AT_BOOLEAN_GREATER_THAN, Pure.AT_BOOLEAN_GREATER_THAN_EQUAL).contains(id)) {
            return ownRule(n).apply(n, args);
        }
        if (com.legend.model.FunctionId.all(Pure.AT_BOOLEAN_EQUAL, Pure.AT_BOOLEAN_EQ).contains(id)) {
            // upstream's equality of two dates reads a date's WRITTEN PRECISION as part of its value: a date built
            // to the hour or the minute is never equal to a full date-time (run 2026-11-27 on interpreted and
            // compiled legend-pure and legend-engine's own Java, all three false:
            // docs/records/edition-homework/upstream-step6/answers-request-3-2026-11-27.md, group D). The product's
            // own rule compares the two by their instant (register S399), which the shared equality below would
            // answer here too -- and did, from step 6's instant arm until its closing batch (true at both doors,
            // where it had been a database error before)
            SqlExpr byPrecision = Equalities.upstreamsPartialDateTime(n, args);
            return byPrecision != null ? byPrecision : equalAsWritten(n, args);
        }
        if (Pure.AT_COLLECTION_CONTAINS.contains(id)) {
            return containsRule(three, Scalars::asGiven).apply(n, args);
        }
        if (id.equals(com.legend.model.FunctionId.of(Pure.IN__ANY_1__ANY_MANY))) {
            return inRule(three, Scalars::asGiven).apply(n, args);
        }
        if (Pure.AT_COLLECTION_REMOVE_DUPLICATES.contains(id)) {
            return removeDuplicatesRule(three).apply(n, args);
        }
        if (Pure.AT_COLLECTION_INDEX_OF.contains(id)) {
            return indexOfRule(Scalars::asGiven).apply(n, args);
        }
        throw new IllegalStateException("no rule of three number types for " + id + ": a door's function of no family");
    }

    /** A compatibility door's equality past its dates' written precision, WHOLE: the shared steps of lite's own
     *  ({@link Equalities#equal}) in their order, with an Integer, a Float and a Decimal three types inside a mixed
     *  list -- and none of what is the product's alone: {@code []} read as a type, a list typed Nil, a computed
     *  list's emptiness by its length, a written year against a list of years, lists of dates as instants, two types
     *  held apart at run time. */
    private static SqlExpr equalAsWritten(TypedNativeCall n, List<SqlExpr> args) {
        TypedSpec l = n.args().get(0);
        TypedSpec r = n.args().get(1);
        boolean le = l instanceof TypedCollection lc && lc.elements().isEmpty();
        boolean re = r instanceof TypedCollection rc && rc.elements().isEmpty();
        if (le || re) {
            // equal to the written [] where it holds nothing: a list by its emptiness, any other value by its absence
            SqlExpr other = args.get(le ? 1 : 0);
            return le && re ? new SqlExpr.BoolLit(true) : other instanceof SqlExpr.TaggedList || Equalities.aList(other)
                    ? emptiness(le ? r : l, other) : SqlExpr.Call.of(SqlFn.IS_NULL, other);
        }
        SqlExpr tagged = Equalities.taggedEquality(l, args.get(0), r, args.get(1), KindFamilies.EACH_TYPE);
        if (tagged != null) {
            return tagged;
        }
        SqlExpr partial = Equalities.partialDates(n, args);
        if (partial != null) {
            return partial;
        }
        List<SqlExpr> instants = Equalities.textAgainstHeld(args);
        List<SqlExpr> sides = Equalities.wired(n, instants == null ? args : instants);
        SqlExpr inv = EnumSourceValues.decodeInvert(l, r, sides.get(0), sides.get(1));
        return inv != null ? inv : Equalities.nullArms(n, Equalities.oneValueAsItsList(n, sides));
    }

    /** {@link NamedRule#SORT_TIES_AS_WRITTEN}: a mixed list's plain sort with equal numbers of different types in
     *  the written order; any other sort by its own rule. */
    static SqlExpr sortTiesAsWritten(TypedNativeCall n, List<SqlExpr> args) {
        if (n.args().size() == 1 && !Stamps.atMostOne(n.args().get(0))) {
            SqlExpr.TaggedList mixed = asTaggedList(n.args().get(0), args.get(0));
            if (mixed != null) {
                return TaggedLists.sort(mixed, "_tls", TaggedLists.Ties.AS_WRITTEN);
            }
        }
        return ownRule(n).apply(n, args);
    }

    /** {@link NamedRule#EXTREME_KEEPS_THE_FOLDS_TIE}: the call's own extreme with a tie kept as upstream's fold
     *  keeps it. */
    static SqlExpr extremeKeepingTheFoldsTie(TypedNativeCall n, List<SqlExpr> args) {
        com.legend.model.FunctionId id = n.callee().id();
        if (Pure.AT_COLLECTION_GREATEST.contains(id)) {
            return greatestElement(n, args, true);
        }
        if (Pure.AT_COLLECTION_LEAST.contains(id)) {
            return leastElement(n, args, true);
        }
        if (com.legend.model.FunctionId.all(Pure.AT_DATE_MIN, Pure.AT_MATH_MIN, Pure.AT_COLLECTION_MIN).contains(id)) {
            return leastOf(n, args, true);
        }
        if (com.legend.model.FunctionId.all(Pure.AT_DATE_MAX, Pure.AT_MATH_MAX, Pure.AT_COLLECTION_MAX).contains(id)) {
            return greatestOf(n, args, true);
        }
        throw new IllegalStateException("no extreme's rule for " + id + ": an edition's row named one");
    }

    /** {@link NamedRule#EXTREME_OF_TWO_IN_THE_DATABASES_TYPE}: {@code max} or {@code min} of an Integer and a Float
     *  as legend-engine's own CASE over the two, the Integer converted to a Float -- a Float whichever wins, the type
     *  the database gives that CASE over two columns. Any other call: the rule that keeps a tie's own element
     *  ({@link #extremeKeepingTheFoldsTie}). */
    static SqlExpr extremeOfTwoInTheDatabasesType(TypedNativeCall n, List<SqlExpr> args) {
        if (args.size() != 2 || n.args().size() != 2) {
            return extremeKeepingTheFoldsTie(n, args);
        }
        Type left = SideEqualities.typedClass(n.args().get(0).info().type());
        Type right = SideEqualities.typedClass(n.args().get(1).info().type());
        boolean wholeFirst = left == Type.Primitive.INTEGER && right == Type.Primitive.FLOAT;
        boolean wholeSecond = left == Type.Primitive.FLOAT && right == Type.Primitive.INTEGER;
        if (!wholeFirst && !wholeSecond) {
            return extremeKeepingTheFoldsTie(n, args);
        }
        if (writtenNumber(n.args().get(0)) && writtenNumber(n.args().get(1))) {
            // two WRITTEN values: legend-engine's CASE over two literals answers the winner in its own type inside a
            // store query too (run on legend-engine's H2 2026-11-27: max(3, 3.0) there is 3, max(3.0, 3) is 3.0,
            // min(2, 2.5) is 2 -- the database folds the CASE to the literal it picks), which is the other rule's answer
            return extremeKeepingTheFoldsTie(n, args);
        }
        SqlExpr first = wholeFirst ? new SqlExpr.Cast(args.get(0), SqlType.Scalar.DOUBLE, SqlExpr.Reason.OPERATOR)
                : args.get(0);
        SqlExpr second = wholeSecond ? new SqlExpr.Cast(args.get(1), SqlType.Scalar.DOUBLE, SqlExpr.Reason.OPERATOR)
                : args.get(1);
        // the CASE legend-engine writes (max: case when l < r then r else l end; min: case when r < l then r else l
        // end), so a NULL argument answers on every database what legend-engine's own statement answers there -- a
        // database's GREATEST and LEAST do not agree on one (the third review of 2026-11-27, L6: NULL on MySQL,
        // MariaDB and Snowflake, the other argument on DuckDB and Postgres)
        SqlExpr picksSecond = Pure.AT_MATH_MAX.contains(n.callee().id())
                ? SqlExpr.Call.of(SqlFn.LESS, first, second) : SqlExpr.Call.of(SqlFn.LESS, second, first);
        return new SqlExpr.Case(List.of(new SqlExpr.Case.When(picksSecond, second)), first, SqlExpr.Reason.OPERATOR);
    }

    private static boolean writtenNumber(TypedSpec side) {
        return side instanceof com.legend.compiler.spec.typed.TypedCInteger
                || side instanceof com.legend.compiler.spec.typed.TypedCFloat;
    }

    /** Whether upstream writes {@code n}'s {@code min} as a FOLD over the list (the Number and the date overloads:
     *  {@code fold({n, m | min($n, $m)}, at(0))}, which keeps the LATER element of a tie) and not as the generic
     *  {@code sort()->first()} (the FIRST written, the sort being stable): read in the pinned sources and run on all
     *  three upstream runtimes, 2026-11-26 ({@code [3, 3.0]->min()} is the Float, {@code [3, 3.0]->least()} and
     *  {@code [3, 3.0, 'a']->min()} the Integer; docs/records/edition-homework/upstream-step6/answers.md, group E).
     *  Their {@code max} keeps the last written either way. */
    private static boolean aFold(TypedNativeCall n) {
        return !Pure.AT_COLLECTION_MIN.contains(n.callee().id());
    }

    /** {@code hasSameElements} over sides that read the row or the element it stands in: refused by name
     *  (Pure.Lite.HAS_SAME_ELEMENTS). Two whole sides are two statements' rows ({@code planner.RootComparison}); per row
     *  they would be two list values, which not every database holds (the lists-inside-an-expression follow-up). */
    static com.legend.error.NotImplementedException hasSameElementsInsideAnExpression() {
        return new com.legend.error.NotImplementedException("hasSameElements over values of the row or element it stands"
                + " in: it compares two whole sides (lists or tables computed apart from that row) -- compute the two"
                + " sides with let, outside the lambda, then compare them");
    }

    /** The product's own rule for {@code n} (for a door's comparison: of lite's overload it stands beside), which a
     *  door's rule falls back to for the calls it does not rewrite. */
    private static Rule ownRule(TypedNativeCall n) {
        Rule rule = RULES.get(Comparisons.lites(n.callee().id()));
        if (rule == null) {
            throw new IllegalStateException("no rule for " + n.callee().id() + ": lite's overload a door's function stands beside");
        }
        return rule;
    }

    /** min: the least of a list, of several arguments, or by a comparator. {@code upstreamTies}: on a tie keep upstream's
     *  element (MixedEncoding.TiePick), not lite's. */
    static SqlExpr leastOf(TypedNativeCall n, List<SqlExpr> args, boolean upstreamTies) {
        MixedEncoding.MixedElems mx = args.size() == 1 ? MixedEncoding.mixedElems(n.args().get(0), args.get(0)) : null;
        if (mx != null) {
            refuseRealTies(n.args().get(0), "least element");
            return mx.tagged(SqlExpr.Call.of(SqlFn.LIST_MIN, mx.valList()),
                    !upstreamTies ? MixedEncoding.TiePick.LEAST_TYPE
                            : aFold(n) ? MixedEncoding.TiePick.LAST_WRITTEN : MixedEncoding.TiePick.FIRST_WRITTEN);
        }
        // a MIXED list's extreme: an end of its sort, by kind, then value (E-R4; O2's D2, 2026-11-13)
        SqlExpr.TaggedList mixedList = args.size() == 1 ? asTaggedList(n.args().get(0), args.get(0)) : null;
        if (mixedList != null && !isToOne(n.args().get(0))) {
            refuseRealTies(n.args().get(0), "least element");
            return TaggedLists.first(TaggedLists.sort(mixedList, "_tlx",
                    !upstreamTies ? TaggedLists.Ties.BY_TYPE
                            : aFold(n) ? TaggedLists.Ties.LAST_WRITTEN_FIRST : TaggedLists.Ties.AS_WRITTEN));
        }
        if (args.size() == 2 && args.get(1) instanceof SqlExpr.Lambda cmp) {
            // a TO-ONE collection is its own extreme — but a
            // SINGLETON LIST LITERAL is a list; its reduction is
            // the element (the minus rule's convention)
            return isToOne(n.args().get(0))
                    ? args.get(0)
                    : Comparators.select(args.get(0), cmp, false);
        }
        if (args.size() > 1) {
            MixedEncoding.MixedElems ma = MixedEncoding.mixedArgs(n.args(), args);
            if (ma != null) {
                refuseRealTies(n.args(), "least element");
            }
            return ma != null
                    ? ma.tagged(SqlExpr.Call.of(SqlFn.LIST_MIN, ma.valList()),
                            upstreamTies ? MixedEncoding.TiePick.FIRST_WRITTEN : MixedEncoding.TiePick.LEAST_TYPE)
                    : new SqlExpr.Call(SqlFn.LEAST, args);
        }
        SqlExpr fused = reducedOverRelation(args.get(0), SqlAgg.Fn.MIN);
        if (fused != null) {
            return fused;
        }
        return isToOne(n.args().get(0))
                ? args.get(0)
                : SqlExpr.Call.of(SqlFn.LIST_MIN, emptyConformed(args.get(0), n.args().get(0)));
    
    }

    /** max: the greatest of a list, of several arguments, or by a comparator. {@code upstreamTies}: on a tie keep upstream's
     *  element (MixedEncoding.TiePick), not lite's. */
    static SqlExpr greatestOf(TypedNativeCall n, List<SqlExpr> args, boolean upstreamTies) {
        MixedEncoding.MixedElems mx = args.size() == 1 ? MixedEncoding.mixedElems(n.args().get(0), args.get(0)) : null;
        if (mx != null) {
            refuseRealTies(n.args().get(0), "greatest element");
            return mx.tagged(SqlExpr.Call.of(SqlFn.LIST_MAX, mx.valList()),
                    upstreamTies ? MixedEncoding.TiePick.LAST_WRITTEN : MixedEncoding.TiePick.GREATEST_TYPE);
        }
        // a MIXED list's extreme: an end of its sort, by kind, then value (E-R4; O2's D2, 2026-11-13)
        SqlExpr.TaggedList mixedList = args.size() == 1 ? asTaggedList(n.args().get(0), args.get(0)) : null;
        if (mixedList != null && !isToOne(n.args().get(0))) {
            refuseRealTies(n.args().get(0), "greatest element");
            return TaggedLists.last(TaggedLists.sort(mixedList, "_tlx",
                    upstreamTies ? TaggedLists.Ties.AS_WRITTEN : TaggedLists.Ties.BY_TYPE));
        }
        if (args.size() == 2 && args.get(1) instanceof SqlExpr.Lambda cmp) {
            // (same singleton-list-literal guard as min)
            return isToOne(n.args().get(0))
                    ? args.get(0)
                    : Comparators.select(args.get(0), cmp, true);
        }
        if (args.size() > 1) {
            MixedEncoding.MixedElems ma = MixedEncoding.mixedArgs(n.args(), args);
            if (ma != null) {
                refuseRealTies(n.args(), "greatest element");
            }
            return ma != null
                    ? ma.tagged(SqlExpr.Call.of(SqlFn.LIST_MAX, ma.valList()),
                            upstreamTies ? MixedEncoding.TiePick.FIRST_WRITTEN : MixedEncoding.TiePick.GREATEST_TYPE)
                    : new SqlExpr.Call(SqlFn.GREATEST, args);
        }
        SqlExpr fused = reducedOverRelation(args.get(0), SqlAgg.Fn.MAX);
        if (fused != null) {
            return fused;
        }
        return isToOne(n.args().get(0))
                ? args.get(0)
                : SqlExpr.Call.of(SqlFn.LIST_MAX, emptyConformed(args.get(0), n.args().get(0)));
    
    }

    /** greatest: the greatest element of ONE collection. {@code upstreamTies}: on a tie keep upstream's
     *  element (MixedEncoding.TiePick), not lite's. */
    static SqlExpr greatestElement(TypedNativeCall n, List<SqlExpr> args, boolean upstreamTies) {
        MixedEncoding.MixedElems mx = MixedEncoding.mixedElems(n.args().get(0), args.get(0));
        if (mx != null) {
            refuseRealTies(n.args().get(0), "greatest element");
            return mx.tagged(SqlExpr.Call.of(SqlFn.LIST_MAX, mx.valList()),
                    upstreamTies ? MixedEncoding.TiePick.LAST_WRITTEN : MixedEncoding.TiePick.GREATEST_TYPE);
        }
        // a MIXED list's extreme: an end of its sort, by kind, then value (E-R4; O2's D2, 2026-11-13)
        SqlExpr.TaggedList mixedList = asTaggedList(n.args().get(0), args.get(0));
        if (mixedList != null && !isToOne(n.args().get(0))) {
            refuseRealTies(n.args().get(0), "greatest element");
            return TaggedLists.last(TaggedLists.sort(mixedList, "_tlx",
                    upstreamTies ? TaggedLists.Ties.AS_WRITTEN : TaggedLists.Ties.BY_TYPE));
        }
        return isToOne(n.args().get(0))
                ? args.get(0)
                : SqlExpr.Call.of(SqlFn.LIST_MAX, emptyConformed(args.get(0), n.args().get(0)));
    
    }

    /** least: the least element of ONE collection. {@code upstreamTies}: on a tie keep upstream's
     *  element (MixedEncoding.TiePick), not lite's. */
    static SqlExpr leastElement(TypedNativeCall n, List<SqlExpr> args, boolean upstreamTies) {
        MixedEncoding.MixedElems mx = MixedEncoding.mixedElems(n.args().get(0), args.get(0));
        if (mx != null) {
            refuseRealTies(n.args().get(0), "least element");
            return mx.tagged(SqlExpr.Call.of(SqlFn.LIST_MIN, mx.valList()),
                    upstreamTies ? MixedEncoding.TiePick.FIRST_WRITTEN : MixedEncoding.TiePick.LEAST_TYPE);
        }
        // a MIXED list's extreme: an end of its sort, by kind, then value (E-R4; O2's D2, 2026-11-13)
        SqlExpr.TaggedList mixedList = asTaggedList(n.args().get(0), args.get(0));
        if (mixedList != null && !isToOne(n.args().get(0))) {
            refuseRealTies(n.args().get(0), "least element");
            return TaggedLists.first(TaggedLists.sort(mixedList, "_tlx",
                    upstreamTies ? TaggedLists.Ties.AS_WRITTEN : TaggedLists.Ties.BY_TYPE));
        }
        return isToOne(n.args().get(0))
                ? args.get(0)
                : SqlExpr.Call.of(SqlFn.LIST_MIN, emptyConformed(args.get(0), n.args().get(0)));
    
    }

    /** A mixed list's extreme, refused by name where two of its DATES or ENUMERATION VALUES of different kinds may
     *  compare EQUAL (a tie the database orders as it likes, so the extreme could answer either kind): one rule on
     *  both routes (the PR1 re-review's B4, 2026-11-16; docs/records/pr1-rulings-2026-11-15.md, R3). Within a family
     *  holding two kinds, literal elements are known at planning: refused only on a real tie (%2025-02-10 and
     *  %2025-02-10T00:00:00; two enumerations' values of one name). A computed element of such a family is not known
     *  here: answered.
     *  A tie of two NUMBERS of different types is no longer refused: the tie has a rule (slice 6.2 of the edition
     *  program's step 6, the user's rulings of 2026-11-26: lite's by the order of types, upstream's by its fold;
     *  MixedEncoding.TiePick, TaggedLists.Ties).
     *  Two literal numbers the DOUBLE rank holds as one value are still refused (B2: the rank would order them
     *  wrongly). */
    private static void refuseRealTies(TypedSpec arg, String what) {
        if (arg instanceof TypedCollection c) {
            refuseRealTies(c.elements(), what);
        }
    }

    private static void refuseRealTies(List<TypedSpec> elements, String what) {
        // family -> (kind -> the literal values of that kind); a computed element is a null value
        java.util.Map<String, java.util.Map<String, List<Object>>> families = new java.util.TreeMap<>();
        java.util.Map<Double, java.math.BigDecimal> byDouble = new java.util.HashMap<>();
        for (TypedSpec e : elements) {
            String kind = numberKind(e);
            String family = "number";
            if (kind == null) {
                kind = dateKind(e);
                family = "date";
            }
            if (kind == null && e.info().type() instanceof Type.EnumType en) {
                kind = en.fqn();
                family = "enumeration";
            }
            if (kind == null) {
                continue;
            }
            Object value = tieKey(e);
            if (family.equals("number") && value instanceof java.math.BigDecimal bd) {
                // the DOUBLE rank keeps the order of distinct values unless two of them round to one double (B2: 2^53
                // and 2^53+1; two Decimals one double apart from neither): refused only on that collision, never for
                // a value the double merely does not hold (1.23D orders right)
                java.math.BigDecimal other = byDouble.putIfAbsent(bd.doubleValue(), bd);
                if (other != null && other.compareTo(bd) != 0) {
                    throw new com.legend.error.NotImplementedException("the " + what + " of a mixed list holding "
                            + other.toPlainString() + " and " + bd.toPlainString() + ": its numbers are ranked as"
                            + " DOUBLE, which holds both as one value (refused until the kinds-kept carrier ranks"
                            + " numbers exactly)");
                }
            }
            java.util.List<Object> values = families.computeIfAbsent(family, k -> new java.util.TreeMap<>())
                    .computeIfAbsent(kind, k -> new java.util.ArrayList<>());
            values.add(value);
        }
        for (var family : families.entrySet()) {
            java.util.Map<String, List<Object>> kinds = family.getValue();
            if (kinds.size() < 2 || family.getKey().equals("number")) {
                continue;
            }
            java.util.Map<Object, String> seen = new java.util.HashMap<>();
            for (var kind : kinds.entrySet()) {
                for (Object v : kind.getValue()) {
                    if (v == null) {
                        // a computed element: its value is not known here, and a tie it makes at run time is a known
                        // limit (R3 as revised by B4: refused only on a real literal tie)
                        continue;
                    }
                    String other = seen.putIfAbsent(v, kind.getKey());
                    if (other != null && !other.equals(kind.getKey())) {
                        refuse(family.getKey(), java.util.List.of(other, kind.getKey()), what, "two of its elements"
                                + " of different kinds compare equal");
                    }
                }
            }
        }
    }

    private static void refuse(String family, java.util.Collection<String> kinds, String what, String why) {
        throw new com.legend.error.NotImplementedException("the " + what + " of a mixed list holding "
                + String.join(" and ", new java.util.TreeSet<>(kinds)) + ": " + why + ", and the extreme of a tie "
                + "across " + family + " kinds is refused until the run-time kind carrier (O2 step 3) answers it as "
                + "legend-pure does");
    }

    /** {@code e}'s number kind (Integer, Float, Decimal) by its static type; null for any other. */
    private static @com.legend.base.Nullable String numberKind(TypedSpec e) {
        Type t = e.info().type();
        return t == Type.Primitive.INTEGER ? "Integer" : t == Type.Primitive.FLOAT ? "Float"
                : t == Type.Primitive.DECIMAL || t instanceof Type.PrecisionDecimal ? "Decimal" : null;
    }

    /** The value a literal element compares by (a number as an exact decimal, a date as its instant, an enumeration's
     *  value by its name); null for a computed element. */
    private static @com.legend.base.Nullable Object tieKey(TypedSpec e) {
        return switch (e) {
            case com.legend.compiler.spec.typed.TypedCInteger i -> new java.math.BigDecimal(i.value().toString());
            case com.legend.compiler.spec.typed.TypedCFloat f -> f.exact() != null ? f.exact().stripTrailingZeros()
                    : new java.math.BigDecimal(f.value()).stripTrailingZeros();
            case com.legend.compiler.spec.typed.TypedCDecimal d -> d.value().stripTrailingZeros();
            case com.legend.compiler.spec.typed.TypedCDate d -> instant(d.value());
            case com.legend.compiler.spec.typed.TypedEnumValue v -> v.value();
            // a negative literal is minus over one literal ({@code -1}): its value negated
            default -> {
                com.legend.model.FunctionId id = com.legend.compiler.spec.typed.Calls.calleeIdOf(e);
                yield id != null && Pure.AT_MATH_MINUS.contains(id) && e.children().size() == 1
                        && tieKey(e.children().get(0)) instanceof java.math.BigDecimal b ? b.negate() : null;
            }
        };
    }

    /** {@code e}'s date kind (StrictDate, DateTime, Date) by its static type; null for any other. */
    private static @com.legend.base.Nullable String dateKind(TypedSpec e) {
        Type t = e.info().type();
        return t == Type.Primitive.STRICT_DATE ? "StrictDate" : t == Type.Primitive.DATE_TIME ? "DateTime"
                : t == Type.Primitive.DATE ? "Date" : null;
    }

    /** The instant a date literal denotes, as a comparable key: its first moment, a missing part its least (a year's
     *  January 1st, midnight), trailing zeros of the fraction dropped. */
    private static java.util.List<Object> instant(com.legend.values.PureDateLiteral d) {
        return switch (d) {
            case com.legend.values.PureDateLiteral.Year y -> java.util.List.of(y.year(), 1, 1, 0, 0, 0, "");
            case com.legend.values.PureDateLiteral.YearMonth m -> java.util.List.of(m.year(), m.month(), 1, 0, 0, 0, "");
            case com.legend.values.PureDateLiteral.StrictDate sd ->
                    java.util.List.of(sd.year(), sd.month(), sd.day(), 0, 0, 0, "");
            case com.legend.values.PureDateLiteral.DateWithHour h ->
                    java.util.List.of(h.year(), h.month(), h.day(), h.hour(), 0, 0, "");
            case com.legend.values.PureDateLiteral.DateWithMinute mi ->
                    java.util.List.of(mi.year(), mi.month(), mi.day(), mi.hour(), mi.minute(), 0, "");
            case com.legend.values.PureDateLiteral.DateWithSecond se ->
                    java.util.List.of(se.year(), se.month(), se.day(), se.hour(), se.minute(), se.second(), "");
            case com.legend.values.PureDateLiteral.DateWithSubsecond ss -> java.util.List.of(ss.year(), ss.month(),
                    ss.day(), ss.hour(), ss.minute(), ss.second(), ss.subsecond().replaceAll("0+$", ""));
        };
    }
}
