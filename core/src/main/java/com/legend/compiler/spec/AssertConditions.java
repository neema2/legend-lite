// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec;

import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedPropertyAccess;
import com.legend.compiler.element.type.PlatformTypes;
import java.util.ArrayList;
import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.type.Multiplicity;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedCollection;
import com.legend.compiler.spec.typed.TypedLambda;
import com.legend.compiler.spec.typed.TypedMap;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;

import java.util.List;

/**
 * WHAT AN ASSERT MEANS, AS A TYPED CONDITION (the user, 2026-11-30: "asserts are a product feature, run by the test
 * runner" -- AGENTS.md; {@code VerdictQueries} until then). An assert is a platform function: this class builds the
 * typed condition each one means -- {@code assertEquals(e, a)} is {@code $a == $e}, the product's own comparison;
 * {@code assertSize}, the product's {@code size}; {@code assertEqWithinTolerance}, legend-pure's arithmetic -- so the
 * product plans and the database computes it like any query, the same on every database. Running a test -- reading the
 * typed answer, deciding pass or fail, wording the failure, throwing -- is the test runner's, never this class's: it
 * judges nothing and evaluates nothing (Invariant 7: minting typed nodes is compiler work). Its members are part of the
 * core's contract with the test runner (the step-9 plan's D7, ruled the same day: "I think this matches").
 *
 * <p>With the meaning, the shapes of it: a quantified assert (a {@code forAll} over a collection) as one vector of
 * conditions, a written list unrolled; a JSON golden in its canonical text (legend-pure's {@code assertJsonStringsEqual}
 * compares two JSON texts as JSON); {@code TDSNull}, legend-pure's TDS null marker. Not meaning: {@code valuesRead},
 * {@code assertSameSQL}'s rows, the SQL-text assert's (compatibility's).
 */
public final class AssertConditions {


    private AssertConditions() {
    }

    /** {@code assertEquals(expected, actual)} as a typed call — the meaning
     * of a dual-golden assert once its golden is chosen (the verdict arm
     * adjudicates it as the plain verdict). Null when the catalog has no
     * two-argument assertEquals (never, in a platform build). */
    public static @com.legend.base.Nullable TypedSpec assertEqualsOf(TypedSpec expected,
            TypedSpec actual, SpecCompiler specs) {
        return specs.ctx().findFunction(
                        com.legend.compiler.element.type.PlatformTypes.ASSERT_EQUALS)
                .stream().filter(f -> f.parameters().size() == 2).findFirst()
                .map(f -> (TypedSpec) new com.legend.compiler.spec.typed.TypedNativeCall(f,
                        java.util.List.of(expected, actual),
                        new com.legend.compiler.element.type.ExprType(
                                com.legend.compiler.element.type.Type.Primitive.BOOLEAN,
                                com.legend.compiler.element.type.Multiplicity.Bounded.ONE)))
                .orElse(null);
    }

    /** assertSameSQL's OUR-ROWS read (§8.3b): {@code $result.values} —
     * the envelope splice swaps it for the frame's typed chain
     * (ResultEnvelopeSplice.valuesRead), which carries the REAL
     * result type; the minted info is a pre-splice placeholder. */
    public static TypedSpec valuesRead(TypedSpec resultArg) {
        return new com.legend.compiler.spec.typed.TypedPropertyAccess(
                resultArg, "values", resultArg.info());
    }

    private static ExprType scalar(Type t) {
        return new ExprType(t, Multiplicity.Bounded.ONE);
    }

    /** The predicate VECTOR for a quantified assert
     * ({@code source->map(binder|assert(pred, msg))}): same source, same
     * binder, the assert's CONDITION as the mapper body — one boolean
     * per row, computed in the database. */
    public static TypedSpec predicateVector(TypedMap quantified,
            TypedLambda lam, TypedSpec condition) {
        TypedLambda predLam = new TypedLambda(lam.parameters(),
                List.of(condition), lam.info());
        return new TypedMap(quantified.source(), predLam,
                new ExprType(Type.Primitive.BOOLEAN,
                        Multiplicity.Bounded.ZERO_MANY));
    }

    /** THE VECTOR CONTRACT (2026-09-22, read off every body that failed the first cut — all 47
     * through {@code createTableRowIdentifiers}): a {@code forAll} over a collection is a
     * ROW-WISE SQL CONDITION only when the whole per-element check is a function of that row.
     * (1) the source is rows the relation lane plans — a relation read, or a zip whose arms are
     * single-column relations or literal collections (a computed list is the list lane's, a
     * class query nobody's yet); (2) the predicate is ROW-LOCAL — the binder's fields, literals,
     * natives over those; any other variable, class query, helper call or instance means it
     * reaches outside the row; (3) the message is literal or absent (the vector raises it once,
     * host-side — the caller's own rule for {@code assert(pred)}). Anything else keeps the
     * unroll: each element a literal substituted into the check, judged by the ordinary arms. */
    public static boolean vectorContract(TypedSpec source, TypedLambda lam, TypedSpec root, TypedSpec predicate) {
        return literalMessage(root) && rowSource(source)
                && lam.parameters().size() == 1
                && rowLocal(predicate, lam.parameters().get(0));
    }

    /** (3): the verdict call's message — the argument AFTER its value arguments (one for
     * assert / assertFalse, two for assertEquals, three for assertEqWithinTolerance) — is a
     * literal or absent. */
    static boolean literalMessage(TypedSpec root) {
        String fqn = com.legend.compiler.spec.typed.Calls.calleeOf(root);
        List<TypedSpec> a = com.legend.compiler.spec.typed.Calls.argsOf(root);
        int values;
        if (com.legend.compiler.element.type.PlatformTypes.ASSERT.equals(fqn)
                || com.legend.compiler.element.type.PlatformTypes.ASSERT_FALSE.equals(fqn)) {
            values = 1;
        } else if (com.legend.compiler.element.type.PlatformTypes.ASSERT_EQUALS.equals(fqn)) {
            values = 2;
        } else if ("meta::pure::functions::asserts::assertEqWithinTolerance".equals(fqn)) {
            values = 3;
        } else {
            return false;
        }
        return a.size() <= values || a.get(values) instanceof com.legend.compiler.spec.typed.TypedCString;
    }

    /**
     * THE PER-ELEMENT OPERANDS of a quantified equality (the asserts-as-plan-nodes program, step 5, 2026-11-04):
     * {@code source->map(x | pair(expected, actual))} -- both operands of each element computed by the database in one
     * ordered value, never in Java -- or null where the lambda is not one statement or an operand is not one value per
     * element (the pairing would not align). Compiler-owned synthesis over the typed tree, nothing evaluated.
     */
    public static @com.legend.base.Nullable TypedMap pairsVector(TypedSpec source, TypedLambda lam, TypedSpec expected,
            TypedSpec actual, com.legend.compiler.element.ModelContext ctx) {
        if (lam.parameters().size() != 1 || lam.body().size() != 1 || !one(expected) || !one(actual)) {
            return null;
        }
        var pairFns = ctx.findFunction(com.legend.compiler.element.type.PlatformTypes.PAIR_FN).stream()
                .filter(f -> f.parameters().size() == 2).toList();
        if (pairFns.size() != 1) {
            throw new IllegalStateException("verdict synthesis bug: expected one 2-arg collection::pair");
        }
        ExprType pairType = new ExprType(new Type.GenericType(com.legend.compiler.element.type.PlatformTypes.PAIR,
                List.of(expected.info().type(), actual.info().type()), List.of()), Multiplicity.Bounded.ONE);
        TypedLambda pairLam = new TypedLambda(lam.parameters(),
                List.of(new TypedNativeCall(pairFns.get(0), List.of(expected, actual), pairType)), lam.info());
        return new TypedMap(source, pairLam, new ExprType(pairType.type(), Multiplicity.Bounded.ZERO_MANY));
    }

    /** {@code pairs} ({@link #pairsVector}'s), each element's pair beside the PRODUCT's answer whether its two operands
     *  are the same: {@code pairs->map(p | pair(<the comparison an assertEquals means, of $p.first and $p.second>,
     *  $p))}, each operand read once. The test checker reads that answer and compares nothing itself (the user,
     *  2026-11-29: a test reflects what the product does). {@code twoTypes}: {@link #sameOnlyWhereBothEmpty}. */
    public static TypedMap judgedPairs(TypedMap pairs, boolean twoTypes, SpecCompiler specs) {
        TypedNativeCall paired = (TypedNativeCall) pairs.mapper().body().get(0);
        ExprType pair = paired.info();
        var p = new com.legend.compiler.spec.typed.TypedVariable("__p", pair);
        TypedSpec expected = new TypedPropertyAccess(p, "first", paired.args().get(0).info());
        TypedSpec actual = new TypedPropertyAccess(p, "second", paired.args().get(1).info());
        ExprType judged = new ExprType(new Type.GenericType(PlatformTypes.PAIR,
                List.of(Type.Primitive.BOOLEAN, pair.type()), List.of()), Multiplicity.Bounded.ONE);
        TypedSpec same = twoTypes ? sameOnlyWhereBothEmpty(expected, actual, specs) : sameSides(expected, actual, specs);
        return new TypedMap(pairs, new TypedLambda(List.of("__p"), List.of(paired.withChildren(List.of(same, p))
                .withInfo(judged)), pairs.mapper().info()), new ExprType(judged.type(), Multiplicity.Bounded.ZERO_MANY));
    }

    private static boolean one(TypedSpec n) {
        return n.info().multiplicity() instanceof Multiplicity.Bounded b && b.lower() == 1 && b.upper() != null
                && b.upper() == 1;
    }

    /** The literal message of an {@code assert}/{@code assertFalse} under the vector contract, or null where it has
     *  none ({@code (3)} admits no other). */
    public static @com.legend.base.Nullable String callerMessage(TypedSpec root) {
        List<TypedSpec> a = com.legend.compiler.spec.typed.Calls.argsOf(root);
        return a.size() >= 2 && a.get(1) instanceof com.legend.compiler.spec.typed.TypedCString m ? m.value() : null;
    }

    /** (1): rows the relation lane plans. */
    static boolean rowSource(TypedSpec source) {
        if (Type.relationValued(source.info())) {
            return true;
        }
        if (source instanceof TypedNativeCall z
                && com.legend.compiler.element.type.PlatformTypes.COLLECTION_ZIP.equals(z.callee().qualifiedName())
                && z.args().size() == 2) {
            return rowArm(z.args().get(0)) && rowArm(z.args().get(1));
        }
        return false;
    }

    private static boolean rowArm(TypedSpec arm) {
        if (arm instanceof com.legend.compiler.spec.typed.TypedCollection) {
            return true;
        }
        if (arm instanceof TypedNativeCall z
                && com.legend.compiler.element.type.PlatformTypes.COLLECTION_ZIP.equals(z.callee().qualifiedName())) {
            return rowSource(arm);
        }
        return Type.relationValued(arm.info())
                && Type.schemaView(arm.info().type()) instanceof Type.RelationType rt
                && rt.columns().size() == 1;
    }

    /** (2): a function of the row — the binder, its fields, literals, natives over those. */
    static boolean rowLocal(TypedSpec e, String binder) {
        return switch (e) {
            case com.legend.compiler.spec.typed.TypedCString s -> true;
            case com.legend.compiler.spec.typed.TypedCInteger i -> true;
            case com.legend.compiler.spec.typed.TypedCFloat f -> true;
            case com.legend.compiler.spec.typed.TypedCDecimal d -> true;
            case com.legend.compiler.spec.typed.TypedCBoolean b -> true;
            case com.legend.compiler.spec.typed.TypedVariable v -> v.name().equals(binder);
            case com.legend.compiler.spec.typed.TypedPropertyAccess pa -> rowLocal(pa.source(), binder);
            case com.legend.compiler.spec.typed.TypedCast c -> rowLocal(c.source(), binder);
            case com.legend.compiler.spec.typed.TypedCollection c -> c.elements().stream().allMatch(x -> rowLocal(x, binder));
            case TypedNativeCall n -> n.args().stream().allMatch(x -> rowLocal(x, binder));
            default -> false;
        };
    }

    /** The predicate vector over a REBOUND source ({@code source->map(binder | pred)}):
     * the quantified map's own info, the caller's resolved source (through its lets),
     * the same binder — minted here, the compiler layer (Invariant 7). */
    public static TypedSpec predicateVectorOver(TypedSpec source, TypedMap quantified,
            TypedLambda lam, TypedSpec condition) {
        return predicateVector(new TypedMap(source, lam, quantified.info()), lam, condition);
    }

    /** {@code equal(distinct(<map>), [true])} → the map; else the node
     * (the toSQLString dialect-table idiom's outer wrapper). */
    public static TypedSpec distinctTrueWrapper(TypedSpec bare) {
        if (bare instanceof TypedNativeCall eq
                && (com.legend.builtin.Comparisons.name(eq.callee().qualifiedName()).equals("meta::pure::functions::boolean::equal")
                        || com.legend.builtin.Comparisons.name(eq.callee().qualifiedName()).equals("meta::pure::functions::boolean::eq"))
                && eq.args().size() == 2
                && eq.args().get(1) instanceof com.legend.compiler.spec.typed.TypedCollection tc
                && tc.elements().size() == 1
                && tc.elements().get(0) instanceof com.legend.compiler.spec.typed.TypedCBoolean b
                && b.value()
                && eq.args().get(0) instanceof TypedNativeCall d
                && d.callee().qualifiedName().equals("meta::pure::functions::collection::distinct")
                && d.args().size() == 1) {
            return d.args().get(0);
        }
        return bare;
    }

    /** One element of an UNROLLED quantified assert: the caller's lets,
     * the lambda's parameter bound to {@code element} as a let, then the
     * lambda's own statements — reduced by the inliner (the one
     * substitution engine). The last statement is the element's assert;
     * a message-carrying assert ({@code assertEquals(e, a, fmt, args)})
     * normalizes to its two-argument form (the message is failure text,
     * never part of the verdict). */
    /** The frame variable's {@code .activities} read — the node the
     * splice hook resolves to the frame's own execute() call (the
     * verdict arms recover a frame's mapping through it). */
    // (extentSubset, the SQL-text replay's gate: moved to the edge's ReplayGates, 2026-11-18, the edge audit's J40)

    /** {@code forAll(coll, x | <assert>)} — the engine's per-element
     * assert idiom (stringToFloat testProject: {@code [123.456, 100.001]
     * ->zip($tds.rows.values)->forAll(pair | assertEqWithinTolerance(
     * ...))}) IS the quantified assert: every element's assert holds (an
     * assert never yields false — it raises), so it unrolls exactly as
     * the map form does. Null = not that shape. */
    public static @com.legend.base.Nullable TypedMap forAllAsQuantified(TypedSpec bare) {
        if (bare instanceof TypedNativeCall fa
                && fa.callee().qualifiedName().equals(
                        "meta::pure::functions::collection::forAll")
                && fa.args().size() == 2
                && fa.args().get(1) instanceof TypedLambda flam
                && flam.parameters().size() == 1
                && !flam.body().isEmpty()) {
            return new TypedMap(fa.args().get(0), flam, fa.info());
        }
        return null;
    }

    /** The elements a quantified assert unrolls over: a LITERAL
     * collection's elements, or — {@code zip(A, B)} — pairs of the two
     * arms' elements, each arm a literal collection or a side the
     * database evaluates ({@code fetch}); its values become literal
     * specs (the unroll COMPARES, never computes — the pairing is
     * orchestration, every arithmetic stays in the assert's own side
     * evaluation). Null = not an unrollable shape (a runtime
     * collection, a value with no literal spelling). */
    public static @com.legend.base.Nullable List<TypedSpec> unrollElements(
            TypedSpec source, List<TypedSpec> letPrefix,
            com.legend.compiler.element.ModelContext ctx) {
        if (source instanceof TypedCollection coll) {
            // elements that are let-bound values ([$_s1_hoisted, $_s2_hoisted]
            // — hoisted constructor programs) read through the caller's lets
            List<TypedSpec> out = new java.util.ArrayList<>(coll.elements().size());
            for (TypedSpec e : coll.elements()) {
                out.add(com.legend.compiler.spec.typed.Lets.bound(e, letPrefix));
            }
            return out;
        }
        // a [1] instance literal (a let-bound constructor value) is the
        // one-element collection pure's [x] == x law makes it
        if (source instanceof com.legend.compiler.spec.typed.TypedNewInstance ni) {
            return List.of(ni);
        }
        if (source instanceof TypedNativeCall z
                && z.callee().qualifiedName().equals(
                        com.legend.compiler.element.type.PlatformTypes.COLLECTION_ZIP)
                && z.args().size() == 2) {
            List<TypedSpec> left = armElements(z.args().get(0), letPrefix);
            List<TypedSpec> right = armElements(z.args().get(1), letPrefix);
            if (left == null || right == null) {
                return null;
            }
            var pairFns = ctx.findFunction("meta::pure::functions::collection::pair")
                    .stream().filter(f -> f.parameters().size() == 2).toList();
            if (pairFns.size() != 1) {
                throw new IllegalStateException(
                        "verdict synthesis bug: expected one 2-arg collection::pair");
            }
            // zip pairs by position and stops at the shorter arm (zip.pure)
            int n = Math.min(left.size(), right.size());
            List<TypedSpec> out = new java.util.ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                TypedSpec l = left.get(i);
                TypedSpec r = right.get(i);
                out.add(new TypedNativeCall(pairFns.get(0), List.of(l, r),
                        new ExprType(new Type.GenericType(
                                "meta::pure::functions::collection::Pair",
                                List.of(l.info().type(), r.info().type()), List.of()),
                                Multiplicity.Bounded.ONE)));
            }
            return out;
        }
        return null;
    }

    /** A zip arm's elements as the program SPELLED them: a literal collection's, or a bare literal as the
     *  one-element collection pure's {@code [x] == x} law makes it; an arm the database would answer is null here --
     *  the vector form reads it as rows (the seam program's step after S2f, 2026-10-30: the unroll fetches nothing). */
    private static @com.legend.base.Nullable List<TypedSpec> armElements(TypedSpec arm0,
            List<TypedSpec> letPrefix) {
        TypedSpec arm = com.legend.compiler.spec.typed.Lets.bound(arm0, letPrefix);
        if (arm instanceof TypedCollection c) {
            return c.elements();
        }
        if (arm instanceof com.legend.compiler.spec.typed.TypedCString
                || arm instanceof com.legend.compiler.spec.typed.TypedCInteger
                || arm instanceof com.legend.compiler.spec.typed.TypedCFloat
                || arm instanceof com.legend.compiler.spec.typed.TypedCDecimal
                || arm instanceof com.legend.compiler.spec.typed.TypedCBoolean) {
            return List.of(arm);
        }
        return null;
    }

    public static List<TypedSpec> unrolledElement(SpecCompiler specs,
            List<TypedSpec> letPrefix, TypedLambda lam, TypedSpec element,
            java.util.function.@com.legend.base.Nullable BiFunction<TypedSpec,
                    java.util.Set<String>, TypedSpec> hook) {
        List<TypedSpec> seq = new java.util.ArrayList<>(letPrefix);
        seq.add(new com.legend.compiler.spec.typed.TypedLet(lam.parameters().get(0),
                element, element.info()));
        seq.addAll(lam.body());
        var inliner = hook == null ? new UserCallInliner(specs)
                : new UserCallInliner(specs, hook);
        List<TypedSpec> reduced = new java.util.ArrayList<>(inliner.inlineBody(seq));
        int last = reduced.size() - 1;
        TypedSpec stmt = reduced.get(last);
        // the element's assert as written, its caller's MESSAGE kept: each judge plans it as any assert's and reads it
        // only where that element fails (item 3's S4 step 3, the user's decision 4, 2026-11-22: until then the message
        // arguments dropped, both judges failing an element with the family's default where upstream raises the
        // element's own message)
        reduced.set(last, com.legend.compiler.spec.typed.Lets.bare(stmt));
        return reduced;
    }

    /** An expected literal collection's {@code ^TDSNull()} elements as present
     * null cells: a String literal of lite's marker (SqlExpr.NULL_CELL_WIRE; step
     * 9, 2026-11-30: its own node until then). The canon writes it bare null. All-string
     * afterwards → a String collection; otherwise the collection keeps
     * its mixed stamp (the literal channel). Minted HERE (Invariant 7: the
     * compiler layers own typed nodes), for the database-mode verdict. */
    /** A String the program spells as one literal token -- through the pretty-print natives, which are the identity up
     *  to whitespace on a JSON text -- or null. A chain of literals joined by {@code +} is null: a COMPARED text is the
     *  database's to compute, never the compiler's join (item 3's S7, the user's Q-D of 2026-11-21 and Q-S7b of
     *  2026-11-22: a joined golden refused by name until a use appears; none on any database judge's lane). */
    public static @com.legend.base.Nullable String stringToken(TypedSpec s) {
        s = throughJsonPrettyPrint(s);
        return s instanceof com.legend.compiler.spec.typed.TypedCString c ? c.value() : null;
    }

    /** {@code x->parseJSON()->toPrettyJSONString()} and {@code x->toPrettyJSONString()}
     * are the identity up to whitespace on a JSON text — the canonical form
     * erases exactly that, so the verdict reads through them to {@code x}. */
    public static TypedSpec throughJsonPrettyPrint(TypedSpec s) {
        TypedSpec cur = s;
        while (cur instanceof TypedNativeCall n && n.args().size() == 1
                && (n.callee().qualifiedName().equals("meta::json::toPrettyJSONString")
                        || n.writtenName().equals("meta::json::parseJSON"))) {
            cur = n.args().get(0);
        }
        return cur;
    }

    /** A JSON golden, as its judge read it ({@code testexecutionplan.JudgeJson}, register S144), in its CANONICAL text (compact,
     * keys sorted — {@code Json.canonical}). */
    public static com.legend.compiler.spec.typed.TypedCString canonicalJsonGolden(@com.legend.base.Nullable Object parsed) {
        String canon = com.legend.sql.Json.canonical(parsed);
        return new com.legend.compiler.spec.typed.TypedCString(canon,
                new ExprType(Type.Primitive.STRING, Multiplicity.Bounded.ONE));
    }

    /** A JSON golden's ROOT ARRAY as its elements' canonical texts (a
     * literal String collection) — the peer of a document whose root order
     * the chain does not define (an unsorted graph fetch: the root objects
     * are a multiset). Null when the golden is not an array. */
    public static @com.legend.base.Nullable TypedSpec jsonRootElements(@com.legend.base.Nullable Object parsed) {
        if (!(parsed instanceof List<?> elements)) {
            return null;
        }
        List<TypedSpec> out = new ArrayList<>(elements.size());
        for (Object e : elements) {
            out.add(new TypedCString(com.legend.sql.Json.canonical(e), scalar(Type.Primitive.STRING)));
        }
        return new TypedCollection(out, new ExprType(Type.Primitive.STRING,
                new Multiplicity.Bounded(out.size(), out.size())));
    }

    /** {@code instanceOf(value, Type)} as a typed call — the meaning of
     * {@code assertInstanceOf} (the model's own subtype relation, lowered by
     * Scalars.instanceOfFold), judged as a condition. Null when the catalog
     * has no two-argument instanceOf. */
    public static @com.legend.base.Nullable TypedSpec instanceOfCondition(TypedSpec value,
            TypedSpec typeArg, SpecCompiler specs) {
        // a value of a CONCRETE primitive static type is of that type and no other at run time (no primitive but Number
        // and Date has a subtype), so instanceOf is the type system's own subtype relation, decided here by the
        // compiler -- legend-pure's answer for any value of that type (2026-11-03: the lowering's fold decides a class
        // type alone, so assertInstanceOf($dt, DateTime) and testHashCode's Integer walled under the database judge)
        String target = typeTarget(typeArg);
        if (target != null && value.info().multiplicity().equals(Multiplicity.Bounded.ONE)
                && value.info().type() instanceof Type.Primitive p && CONCRETE_PRIMITIVES.contains(p)) {
            return new com.legend.compiler.spec.typed.TypedCBoolean(
                    specs.ctx().isSubtype(p.qualifiedName(), target),
                    new ExprType(Type.Primitive.BOOLEAN, Multiplicity.Bounded.ONE));
        }
        return specs.ctx().findFunction(
                        com.legend.compiler.element.type.PlatformTypes.INSTANCE_OF)
                .stream().filter(f -> f.parameters().size() == 2).findFirst()
                .map(f -> (TypedSpec) new TypedNativeCall(f, List.of(value, typeArg),
                        new ExprType(Type.Primitive.BOOLEAN, Multiplicity.Bounded.ONE)))
                .orElse(null);
    }

    /** The primitives no other primitive specializes: a value typed one of them is of exactly it at run time. Number
     *  and Date are abstract (Integer, Float, Decimal; StrictDate, DateTime), and LatestDate is a date's marker. */
    private static final java.util.Set<Type.Primitive> CONCRETE_PRIMITIVES = java.util.Collections.unmodifiableSet(
            java.util.EnumSet.of(Type.Primitive.INTEGER, Type.Primitive.FLOAT, Type.Primitive.DECIMAL,
                    Type.Primitive.STRING, Type.Primitive.BOOLEAN, Type.Primitive.BYTE, Type.Primitive.STRICT_DATE,
                    Type.Primitive.DATE_TIME, Type.Primitive.STRICT_TIME));

    /** The type an {@code instanceOf}'s type argument names: a class or primitive {@code @Type}, or a bare type
     *  reference; null for any other argument. */
    private static @com.legend.base.Nullable String typeTarget(TypedSpec typeArg) {
        return switch (typeArg) {
            case com.legend.compiler.spec.typed.TypedTypeRef tr -> tr.target() instanceof Type.ClassType c ? c.fqn()
                    : tr.target() instanceof Type.Primitive p ? p.qualifiedName() : null;
            case com.legend.compiler.spec.typed.TypedPackageableRef pr -> pr.fullPath();
            default -> null;
        };
    }

    /** A VERDICT FUNCTION CALL AS THE PREDICATE IT MEANS (2026-09-22): inside a
     * quantified lambda ({@code coll->forAll(x | assertEqWithinTolerance(...))}) an
     * assert is not a verdict of its own, it is the per-element condition —
     * {@code assert(p)} is {@code p}, {@code assertFalse(p)} is {@code not p},
     * {@code assertEquals(a, b)} is {@code a == b}, {@code assertEqWithinTolerance(a,
     * b, t)} is {@code abs(a - b) - abs(t) <= 0}: the same conditions the verdict SQL spells for
     * the statement-root forms, minted here as typed natives so the quantified vector
     * plans them like any predicate. Null = not a verdict call with a predicate
     * spelling (the unroll stays the road). */
    public static @com.legend.base.Nullable TypedSpec assertAsPredicate(TypedSpec root, SpecCompiler specs) {
        String fqn = com.legend.compiler.spec.typed.Calls.calleeOf(root);
        List<TypedSpec> a = com.legend.compiler.spec.typed.Calls.argsOf(root);
        if (fqn == null) {
            return null;
        }
        var ctx = specs.ctx();
        if (fqn.equals(com.legend.compiler.element.type.PlatformTypes.ASSERT) && !a.isEmpty()) {
            return a.get(0);
        }
        if (fqn.equals(com.legend.compiler.element.type.PlatformTypes.ASSERT_FALSE) && !a.isEmpty()) {
            return native1(ctx, "meta::pure::functions::boolean::not", a.get(0), Type.Primitive.BOOLEAN);
        }
        if (fqn.equals(com.legend.compiler.element.type.PlatformTypes.ASSERT_EQUALS) && a.size() >= 2) {
            return specs.asTheEditionMeans(native2(ctx, "meta::pure::functions::boolean::equal", a.get(0), a.get(1),
                    Type.Primitive.BOOLEAN));
        }
        if (fqn.equals("meta::pure::functions::asserts::assertEqWithinTolerance") && a.size() >= 3) {
            // abs(a - b) - abs(t) <= 0, the statement's own condition (withinTolerance; the user's "Go", 2026-11-29)
            TypedSpec diff = minus(ctx, a.get(0), a.get(1));
            return diff == null ? null : within(diff, a.get(2), specs);
        }
        return null;
    }

    /** The name {@code assertEqWithinTolerance}'s tolerance stands under in the condition it means. */
    public static final String TOLERANCE = "t";

    /** {@code abs($e - $a) - abs($t) <= 0}: the condition an {@code assertEqWithinTolerance} means (legend-pure's
     *  {@code abs($e - $a) <= abs($t)}, the tolerance taken to the left), over the three numbers as named values, built
     *  of the product's own {@code minus}, {@code abs} and {@code lessThanEqual} (the user, 2026-11-29: "Go"). No
     *  kind is cast and no ordering crosses the two number families: whole numbers stay whole, Decimals exact. */
    public static TypedSpec withinTolerance(Type expected, Type actual, Type tolerance, SpecCompiler specs) {
        return cellsAlike(expected, actual, tolerance, tolerance, false, specs);   // (a table's two numbers' own)
    }

    /** The name {@code assertTdsEquivalent}'s tolerance in seconds stands under in a date column's condition. */
    public static final String SECONDS = "s";

    /** One column's condition of an {@code assertTdsEquivalent}, over a cell of each table ({@link #EXPECTED},
     *  {@link #ACTUAL}), as legend-pure defines it (read in its pinned tdsEquivalent.pure, 2026-11-29): two numbers
     *  {@code abs($e - $a) - abs($t) <= 0}, two dates {@code abs(dateDiff($e, $a, DurationUnit.SECONDS)) - abs($s)
     *  <= 0} (the tolerance taken to the left as {@link #withinTolerance}'s), two Variants their {@code toString()}
     *  the same, any other two the same -- never, where the two are of two types ({@code twoTypes}). */
    public static TypedSpec cellsAlike(Type expected, Type actual, Type delta, Type seconds, boolean twoTypes,
            SpecCompiler specs) {
        var e = new com.legend.compiler.spec.typed.TypedVariable(EXPECTED, scalar(expected));
        var a = new com.legend.compiler.spec.typed.TypedVariable(ACTUAL, scalar(actual));
        boolean dates = com.legend.compiler.element.type.EqualityFacts.aDate(expected)
                && com.legend.compiler.element.type.EqualityFacts.aDate(actual);
        if (!dates && !(number(expected) && number(actual))) {
            // (two Variants by their toString(), as legend-pure: a whole Variant has no == of its own, S401)
            var text = com.legend.builtin.Pure.TO_STRING__ANY_1;
            return com.legend.compiler.element.type.PlatformTypes.isVariant(expected)
                    && com.legend.compiler.element.type.PlatformTypes.isVariant(actual)
                    ? sameSides(declared(specs, text, List.of(e), Type.Primitive.STRING),
                            declared(specs, text, List.of(a), Type.Primitive.STRING), specs)
                    : twoTypes ? sameOnlyWhereBothEmpty(e, a, specs) : sameSides(e, a, specs);
        }
        Type tolerance = dates ? seconds : delta;
        TypedNativeCall diff = dates ? declared(specs, com.legend.builtin.Pure.DATE_DIFF__DATE_1__DATE_1__DURATION_UNIT_1,
                List.of(e, a), Type.Primitive.INTEGER) : null;
        // (the unit, an enumeration's value: its type the declaration's own third parameter's)
        TypedSpec apart = diff == null ? java.util.Objects.requireNonNull(minus(specs.ctx(), e, a), "minus over Numbers")
                : diff.withChildren(List.of(e, a, new com.legend.compiler.spec.typed.TypedEnumValue(
                        diff.callee().parameters().get(2).type().typeName(), "SECONDS",
                        scalar(diff.callee().parameters().get(2).type()))));
        return within(apart, new com.legend.compiler.spec.typed.TypedVariable(dates ? SECONDS : TOLERANCE,
                scalar(tolerance)), specs);
    }

    private static boolean number(Type t) {
        return com.legend.compiler.element.type.EqualityFacts.numberPlace(t) >= 0 || t == Type.Primitive.NUMBER;
    }

    /** {@code abs(apart) - abs(tolerance) <= 0}, of the product's own declared functions. */
    private static TypedSpec within(TypedSpec apart, TypedSpec tolerance, SpecCompiler specs) {
        TypedSpec over = java.util.Objects.requireNonNull(minus(specs.ctx(), declared(specs,
                com.legend.builtin.Pure.ABS__NUMBER_1, List.of(apart), Type.Primitive.NUMBER), declared(specs,
                com.legend.builtin.Pure.ABS__NUMBER_1, List.of(tolerance), Type.Primitive.NUMBER)), "minus over Numbers");
        return java.util.Objects.requireNonNull(specs.asTheEditionMeans(declared(specs,
                com.legend.builtin.Pure.LESS_THAN_EQUAL__NUMBER_1__NUMBER_1, List.of(over, zeroLiteral()),
                Type.Primitive.BOOLEAN)));
    }

    /** The name an assert's EXPECTED side stands under in the condition it means ({@link #sameValue}). */
    public static final String EXPECTED = "e";
    /** The name an assert's ACTUAL side stands under. */
    public static final String ACTUAL = "a";

    /** {@code collection->size()}: {@code assertSize}'s count as the PRODUCT counts it, the platform's own
     *  {@code size} applied to the side as it is typed (the equality program's first slice, 2026-11-26: an assert is
     *  the Pure condition it means, planned by the product's own road; until then the database judge counted the
     *  side's rows itself). The call is built BY DECLARATION over the side the typer already typed as the assert's
     *  argument, as the typer's own desugars build one ({@code TdsDesugars}): the exact declared function, never an
     *  overload picked by its arity. The typer's two rewrites of a WRITTEN {@code size} are not made here, so a
     *  table's cells count its rows and one row's cells are refused: recorded gaps (AssertBarTest), step 6.2's. */
    public static TypedSpec sizeOf(TypedSpec collection, SpecCompiler specs) {
        return declared(specs, com.legend.builtin.Pure.SIZE__ANY_MANY, List.of(collection), Type.Primitive.INTEGER);
    }

    /** {@code $a == $e} ({@code want}) or {@code !($a == $e)}: the condition an assert of two values means, over its
     *  sides as the named values {@link #EXPECTED} and {@link #ACTUAL} of the types given, the comparison answered by
     *  the door's comparison setting as one written in a query is ({@link SpecCompiler#comparedAsInAQuery}): two
     *  sides of different types are lite's comparison across types, which its planner refuses by name. */
    public static TypedSpec sameValue(ExprType expected, ExprType actual, boolean want, SpecCompiler specs) {
        TypedSpec same = specs.comparedAsInAQuery(declared(specs, com.legend.builtin.Pure.EQUAL__ANY_MANY__ANY_MANY,
                List.of(new com.legend.compiler.spec.typed.TypedVariable(ACTUAL, actual),
                        new com.legend.compiler.spec.typed.TypedVariable(EXPECTED, expected)),
                Type.Primitive.BOOLEAN));
        return want ? same : declared(specs, com.legend.builtin.Pure.NOT__BOOLEAN_1, List.of(same),
                Type.Primitive.BOOLEAN);
    }

    /** {@code actual == expected} over the two sides AS THEY ARE TYPED (step 6B, slice 6): the comparison an
     *  {@code assertEquals} means, its sides the assert's own arguments -- their typed trees kept, so what the
     *  equality reads off the text (a kind under an upcast, a written literal) is read as for a {@code ==} written
     *  in a query -- answered by the door's comparison setting as such a one is
     *  ({@link SpecCompiler#comparedAsInAQuery}). */
    public static TypedSpec sameSides(TypedSpec expected, TypedSpec actual, SpecCompiler specs) {
        return specs.comparedAsInAQuery(declared(specs, com.legend.builtin.Pure.EQUAL__ANY_MANY__ANY_MANY,
                List.of(actual, expected), Type.Primitive.BOOLEAN));
    }

    /** The comparison of two sides of two types (two values, two lists), as an assert means it: the same only where
     *  BOTH hold no value (two empty sides are equal; two values of two types never are -- the equality rule). Neither value is
     *  compared; the assert's row still returns each for its record. */
    public static TypedSpec sameOnlyWhereBothEmpty(TypedSpec expected, TypedSpec actual, SpecCompiler specs) {
        return declared(specs, com.legend.builtin.Pure.AND__BOOLEAN_1__BOOLEAN_1, List.of(holdsNothing(expected, specs),
                holdsNothing(actual, specs)), Type.Primitive.BOOLEAN);
    }

    /** {@code isEmpty(side)}, by the declaration its multiplicity takes: the condition an {@code assertEmpty}
     *  means too, the product's own (the user, 2026-11-29: a test reflects what the product does). */
    public static TypedSpec holdsNothing(TypedSpec side, SpecCompiler specs) {
        boolean one = side.info().multiplicity() instanceof Multiplicity.Bounded b && b.upper() != null && b.upper() <= 1;
        return declared(specs, one ? com.legend.builtin.Pure.IS_EMPTY__ANY_0_1 : com.legend.builtin.Pure.IS_EMPTY__T_MANY,
                List.of(side), Type.Primitive.BOOLEAN);
    }

    /** {@code hasSameElements(actual, expected)} over the two sides as they are typed: the comparison an
     *  {@code assertSameElements} means ({@link #sameSides}'s, in any order). */
    public static TypedSpec sameElements(TypedSpec expected, TypedSpec actual, SpecCompiler specs) {
        return specs.comparedAsInAQuery(declared(specs, com.legend.builtin.Pure.HAS_SAME_ELEMENTS__ANY_MANY__ANY_MANY,
                List.of(actual, expected), Type.Primitive.BOOLEAN));
    }

    /** A side an assert binds once, as a named value of {@code type} (one at most, or {@code many}): it stands for
     *  the bound value in the condition the assert means, and tells the comparison nothing but its type. */
    public static TypedSpec boundSide(String name, Type type, boolean many) {
        return new com.legend.compiler.spec.typed.TypedVariable(name, new ExprType(type,
                many ? Multiplicity.Bounded.ZERO_MANY : Multiplicity.Bounded.ZERO_ONE));
    }

    /** {@code side}, declared to hold exactly ONE value, shown as holding AT MOST one (the same expression, the
     *  same type): an assert's side is bound to a column that holds no value where the side yields none, and the
     *  product's rule for a side that may be empty then answers two-valued (step 6B, slice 6; here because a typed
     *  node is made by the compiler's layers alone, invariant 7). Any other side as it is. */
    public static TypedSpec atMostOne(TypedSpec side) {
        return side.info().multiplicity() instanceof com.legend.compiler.element.type.Multiplicity.Bounded b
                && b.lower() >= 1 && b.upper() != null && b.upper() <= 1
                ? new com.legend.compiler.spec.typed.TypedCast(side, side.info().type(),
                        new ExprType(side.info().type(), Multiplicity.Bounded.ZERO_ONE),
                        com.legend.compiler.spec.typed.TypedCast.PURE_CAST)
                : side;
    }

    /** {@code side}, a table an assert reads as the list of its cells, shown as that list: a view of type
     *  {@code cells} over it (never lowered: the side is bound to those cells). */
    public static TypedSpec valuesOf(TypedSpec side, Type cells) {
        return new com.legend.compiler.spec.typed.TypedCast(side, cells,
                new ExprType(cells, Multiplicity.Bounded.ZERO_MANY),
                com.legend.compiler.spec.typed.TypedCast.PURE_CAST);
    }

    /** {@code collection->contains(value)} over the two sides as they are typed: the membership an
     *  {@code assertContains} means, answered by the door's comparison setting as one written in a query is. */
    public static TypedSpec containsOf(TypedSpec collection, TypedSpec value, SpecCompiler specs) {
        return specs.comparedAsInAQuery(declared(specs, com.legend.builtin.Pure.CONTAINS__ANY_MANY__ANY_1,
                List.of(collection, value), Type.Primitive.BOOLEAN));
    }

    /** The name each side stands under in {@link #sidesAsOneRow}'s row: its column. */
    public static String sideColumn(int i) {
        return "side" + i;
    }

    /**
     * SPIKE (the assert-as-product spike's split design, 2026-12-07, a spike-only member): an assert's sides read as ONE
     * ROW of the product's own answer -- a one-row relation, each side a computed column ({@code #TDS ...#->extend(~[
     * side0: r|$side0, side1: r|$side1])}), typed by the type-checker over the sides' own types and the sides then put
     * in their names' places. The product answers it as one statement; a list side is a list column.
     */
    public static TypedSpec sidesAsOneRow(List<TypedSpec> sides,
            com.legend.protocol.spec.ValueSpecification template, SpecCompiler specs) {
        java.util.Map<String, ExprType> bindings = new java.util.LinkedHashMap<>();
        java.util.Map<String, TypedSpec> bound = new java.util.LinkedHashMap<>();
        for (int i = 0; i < sides.size(); i++) {
            bindings.put(sideColumn(i), sides.get(i).info());
            bound.put(sideColumn(i), sides.get(i));
        }
        com.legend.protocol.spec.ValueSpecification body = template;
        if (body instanceof com.legend.protocol.spec.LambdaFunction l) {
            body = l.body().get(l.body().size() - 1);
        }
        return substituted(specs.typeExpression(body, bindings), bound);
    }

    /** {@link #sidesAsOneRow}'s text over {@code n} sides, which the caller parses (the compiler reads no text). */
    public static String oneRowText(int n) {
        StringBuilder cols = new StringBuilder();
        for (int i = 0; i < n; i++) {
            cols.append(i == 0 ? "" : ", ").append(sideColumn(i)).append(": r|$").append(sideColumn(i));
        }
        return "|#TDS\n  oneRow:Integer\n  1\n#->meta::pure::functions::relation::extend(~[" + cols + "])";
    }

    private static TypedSpec substituted(TypedSpec n, java.util.Map<String, TypedSpec> bound) {
        if (n instanceof com.legend.compiler.spec.typed.TypedVariable v && bound.containsKey(v.name())) {
            return bound.get(v.name());
        }
        return n.mapChildren(c -> substituted(c, bound));
    }

    /** A call of exactly {@code declaration}, a function the platform declares, by its identity: never absent, never
     *  another overload of its name (NO FALLBACKS, invariant 4; the audit of 2026-11-26, S1). */
    private static TypedNativeCall declared(SpecCompiler specs, com.legend.model.Function declaration,
            List<TypedSpec> args, Type out) {
        com.legend.model.FunctionId id = com.legend.model.FunctionId.of(declaration);
        var function = specs.ctx().findFunction(declaration.qualifiedName()).stream()
                .filter(f -> f.id().equals(id)).findFirst().orElseThrow(() -> new IllegalStateException(
                        "the platform declares no " + id + ": an assert's condition needs it"));
        return built(function, args, out);
    }

    /** A NEW call of a declared function over typed arguments (new calls only: a rebuilt call passes its stamp). */
    private static TypedNativeCall built(com.legend.compiler.element.TypedFunction function, List<TypedSpec> args,
            Type out) {
        return new TypedNativeCall(function, args, scalar(out));
    }

    private static @com.legend.base.Nullable TypedSpec minus(com.legend.compiler.element.ModelContext ctx,
            TypedSpec l, TypedSpec r) {
        var fn = ctx.findFunction(com.legend.compiler.element.type.PlatformTypes.MINUS).stream()
                .filter(f -> f.parameters().size() == 1
                        && f.parameters().get(0).type() == Type.Primitive.NUMBER).findFirst().orElse(null);
        if (fn == null) {
            return null;
        }
        TypedSpec run = new com.legend.compiler.spec.typed.TypedCollection(List.of(l, r),
                new ExprType(Type.Primitive.NUMBER, Multiplicity.Bounded.ZERO_MANY), false, true);
        return new TypedNativeCall(fn, List.of(run), scalar(Type.Primitive.NUMBER));
    }

    private static @com.legend.base.Nullable TypedSpec native1(com.legend.compiler.element.ModelContext ctx,
            String fqn, TypedSpec x, Type out) {
        return ctx.findFunction(fqn).stream().filter(f -> f.parameters().size() == 1).findFirst()
                .map(f -> (TypedSpec) built(f, List.of(x), out)).orElse(null);
    }

    private static @com.legend.base.Nullable TypedSpec native2(com.legend.compiler.element.ModelContext ctx,
            String fqn, TypedSpec x, TypedSpec y, Type out) {
        return ctx.findFunction(fqn).stream().filter(f -> f.parameters().size() == 2).findFirst()
                .map(f -> (TypedSpec) built(f, List.of(x, y), out)).orElse(null);
    }

    /** The names what an {@code assertError}'s function raised stands under in {@link #raisedAs}: its message,
     *  its line and its column. */
    public static final String RAISED_MESSAGE = "m", RAISED_LINE = "l", RAISED_COLUMN = "c";

    /** The condition an {@code assertError} means over what its function raised, as legend-pure defines the assert
     *  (read in its pinned assertError.pure, 2026-11-29: {@code assertEquals($message, $msg)}, then the line's and
     *  the column's where each is expected): the product's {@code ==} of two Strings and of two Integers. */
    public static TypedSpec raisedAs(String message, @com.legend.base.Nullable Long line,
            @com.legend.base.Nullable Long column, SpecCompiler specs) {
        TypedSpec all = sameSides(new TypedCString(message, scalar(Type.Primitive.STRING)),
                new com.legend.compiler.spec.typed.TypedVariable(RAISED_MESSAGE, scalar(Type.Primitive.STRING)), specs);
        all = line == null ? all : andAt(all, RAISED_LINE, line, specs);
        return column == null ? all : andAt(all, RAISED_COLUMN, column, specs);
    }

    /** {@code all && $name == expected}, a raised position's line or column an Integer. */
    private static TypedSpec andAt(TypedSpec all, String name, long expected, SpecCompiler specs) {
        return declared(specs, com.legend.builtin.Pure.AND__BOOLEAN_1__BOOLEAN_1, List.of(all, sameSides(
                new com.legend.compiler.spec.typed.TypedCInteger(expected, scalar(Type.Primitive.INTEGER)),
                new com.legend.compiler.spec.typed.TypedVariable(name, scalar(Type.Primitive.INTEGER)), specs)),
                Type.Primitive.BOOLEAN);
    }

    /** The literal {@code 0} — assertTdsEquivalent's absent time delta. */
    public static TypedSpec zeroLiteral() {
        return new com.legend.compiler.spec.typed.TypedCInteger(0L,
                new ExprType(Type.Primitive.INTEGER, Multiplicity.Bounded.ONE));
    }

    public static com.legend.compiler.spec.typed.TypedSpec tdsNullSentinel(
            com.legend.compiler.spec.typed.TypedSpec spec) {
        if (!(spec instanceof com.legend.compiler.spec.typed.TypedCollection c)) {
            return spec;
        }
        boolean any = false;
        java.util.List<com.legend.compiler.spec.typed.TypedSpec> out = new java.util.ArrayList<>(c.elements().size());
        for (com.legend.compiler.spec.typed.TypedSpec e : c.elements()) {
            if (e instanceof com.legend.compiler.spec.typed.TypedNewInstance ni
                    && com.legend.compiler.element.type.PlatformTypes.TDS_NULL_FQN
                            .equals(ni.classFqn())
) {
                any = true;
                // a present null cell: the marker, a character no golden is written with (never the word 'TDSNull')
                out.add(new com.legend.compiler.spec.typed.TypedCString(com.legend.sql.SqlExpr.NULL_CELL_WIRE,
                        new com.legend.compiler.element.type.ExprType(
                                com.legend.compiler.element.type.Type.Primitive.STRING,
                                new com.legend.compiler.element.type.Multiplicity.Bounded(1, 1))));
            } else {
                out.add(e);
            }
        }
        if (!any) {
            return spec;
        }
        boolean allStrings = out.stream().allMatch(
                e -> e instanceof com.legend.compiler.spec.typed.TypedCString);
        com.legend.compiler.element.type.ExprType info = allStrings
                ? new com.legend.compiler.element.type.ExprType(
                        com.legend.compiler.element.type.Type.Primitive.STRING,
                        new com.legend.compiler.element.type.Multiplicity.Bounded(
                                out.size(), out.size()))
                : c.info();
        return new com.legend.compiler.spec.typed.TypedCollection(out, info,
                c.rowCells(), c.operatorRun());
    }


    // ── a rendered side (item 3's S4, phase 2, 2026-11-22): the database judge compares a rendered text as the String it
    // is (Q-A); what is read of the render is the VALUE it renders and whether that is a relation (AssertVerdicts
    // .renderedStatic). The render grammars that brought a golden to rows, and the golden's reader, went with the rows
    // comparison.

    /** A rendered side: the VALUE that was rendered; {@code grid}, whether it is a relation. */
    public record RenderedSide(TypedSpec value, boolean grid) {
    }

    /** The rendered value of a side, or null when the side is not a render
     * the grammar names; {@code chase} reads a let-bound variable through
     * to its value. Typed-tree navigation only. */
    public static @com.legend.base.Nullable RenderedSide renderedSide(TypedSpec s0,
            java.util.function.UnaryOperator<TypedSpec> chase) {
        TypedSpec s = chase.apply(s0);
        if (s instanceof TypedNativeCall rep
                && PlatformTypes.STRING_REPLACE.equals(rep.callee().qualifiedName())
                && rep.args().size() == 3
                && chase.apply(rep.args().get(0)) instanceof TypedNativeCall csv
                && PlatformTypes.TO_CSV.equals(csv.callee().qualifiedName())
                && csv.args().size() == 1
                && rep.args().get(1) instanceof TypedCString from && "\n".equals(from.value())
                && rep.args().get(2) instanceof TypedCString) {
            return new RenderedSide(csv.args().get(0), true);
        }
        if (s instanceof TypedNativeCall csv2
                && PlatformTypes.TO_CSV.equals(csv2.callee().qualifiedName())
                && csv2.args().size() == 1) {
            return new RenderedSide(csv2.args().get(0), true);
        }
        if (s instanceof TypedNativeCall ts
                && PlatformTypes.TO_STRING.equals(ts.callee().qualifiedName())
                && ts.args().size() == 1 && Type.isRelation(ts.args().get(0).info().type())) {
            return new RenderedSide(ts.args().get(0), true);
        }
        if (s instanceof TypedNativeCall j && isJoin(j) && j.writtenArgs().size() == 2
                && j.writtenArgs().get(1) instanceof TypedCString) {
            TypedSpec coll = chase.apply(j.writtenArgs().get(0));
            // rows->map(r | $r.values->makeString(cs)) — the grid itself; or
            // rows->map(r | $r.values) — the cells flattened row-major
            if (coll instanceof com.legend.compiler.spec.typed.TypedMap map
                    && map.mapper() instanceof TypedLambda lam && lam.body().size() == 1
                    && rowsOf(chase.apply(map.source())) instanceof TypedSpec relation) {
                TypedSpec body = lam.body().get(0);
                if (body instanceof TypedNativeCall one && one.args().size() == 1
                        && one.callee().qualifiedName().equals(com.legend.builtin.Pure.Lite.TRUST_ONE)) {
                    body = one.args().get(0);   // the Typer's one-value read wrap
                }
                if (rowCellsRead(body)) {
                    return new RenderedSide(relation, true);
                }
                // rows->map(r | $r.<col>) (columnValues): the relation
                // restricted to that one column — a null cell is a NULL cell
                // there, the sentinel on both sides
                if (body instanceof TypedPropertyAccess pa
                        && pa.source() instanceof com.legend.compiler.spec.typed.TypedVariable pv
                        && lam.parameters().size() == 1 && lam.parameters().get(0).equals(pv.name())) {
                    return new RenderedSide(relation, true);
                }
                if (body instanceof TypedNativeCall inner && isJoin(inner) && inner.writtenArgs().size() == 2
                        && inner.writtenArgs().get(1) instanceof TypedCString
                        && rowCellsRead(inner.writtenArgs().get(0))) {
                    return new RenderedSide(relation, true);
                }
            }
            if (coll.info().type() instanceof Type.Primitive
                    || coll.info().type() instanceof Type.EnumType) {
                return new RenderedSide(coll, false);
            }
        }
        return null;
    }

    /** The relation whose rows a {@code map} walks: {@code rel.rows} (the
     * Typer's marker), or the relation itself once the executor's splice
     * has erased the marker. Null when the source is not a relation. */
    private static @com.legend.base.Nullable TypedSpec rowsOf(TypedSpec source) {
        if (source instanceof TypedPropertyAccess rows && rows.property().equals("rows")
                && Type.isRelation(rows.source().info().type())) {
            return rows.source();
        }
        return Type.isRelation(source.info().type()) ? source : null;
    }

    private static boolean isJoin(TypedNativeCall c) {
        String fqn = c.writtenName();
        return PlatformTypes.STRING_MAKE_STRING.equals(fqn) || PlatformTypes.STRING_JOIN_STRINGS.equals(fqn);
    }

    /** {@code $r.values} (the Typer's row-cells collection), or the same
     * through {@code ->map(x | $x->toString())}. */
    private static boolean rowCellsRead(TypedSpec s) {
        if (s instanceof TypedCollection c && c.rowCells()) {
            return true;
        }
        // the Typer's IDENTITY form of a row's values: the row itself (a
        // relation-typed variable), or the values read off it
        if (s instanceof com.legend.compiler.spec.typed.TypedVariable v
                && Type.isRelation(v.info().type())) {
            return true;
        }
        if (s instanceof TypedPropertyAccess pa && pa.property().equals("values")
                && pa.source() instanceof com.legend.compiler.spec.typed.TypedVariable) {
            return true;
        }
        return s instanceof com.legend.compiler.spec.typed.TypedMap m
                && m.mapper() instanceof TypedLambda lam && lam.body().size() == 1
                && lam.body().get(0) instanceof TypedNativeCall ts
                && PlatformTypes.TO_STRING.equals(ts.writtenName())
                && rowCellsRead(m.source());
    }

    /** The declared schema with its WIRE-DECIDED columns (String / unrefined
     * Number / Any — {@code dataTypeTransformer}'s identity arm) typed by the
     * plan's output SLOTS (the slot is the wire): a rendered golden's cell is
     * what the wire printed, so its kind is the wire's — {@code addressId :
     * String} over {@code addressTable.ID INT} prints {@code 12}, an Integer
     * cell (leg 3.3). Every other declaration keeps its kind (a Float
     * declaration converts the wire cell and carries the grid leniency). */
    public static Type.RelationType wireDecidedKinds(Type.RelationType declared,
            List<com.legend.sql.OutputCol> outputs) {
        if (outputs.size() != declared.columns().size()) {
            return declared;
        }
        List<Type.Column> cols = new ArrayList<>(declared.columns().size());
        boolean changed = false;
        for (int i = 0; i < outputs.size(); i++) {
            Type.Column c = declared.columns().get(i);
            Type wire = Type.kindOfSqlType(outputs.get(i).type());
            if (Type.wireDecided(c.type()) && wire != null && wire != c.type()) {
                cols.add(new Type.Column(c.name(), wire, c.multiplicity()));
                changed = true;
            } else {
                cols.add(c);
            }
        }
        return changed ? new Type.RelationType(cols, declared.dynamicColumns()) : declared;
    }

}
