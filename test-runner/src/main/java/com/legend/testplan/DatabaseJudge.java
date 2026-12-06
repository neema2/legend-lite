// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0
package com.legend.testplan;


import com.legend.testexecutionplan.RootLoop.Family;
import com.legend.testexecutionplan.Verdicts;
import com.legend.testexecutionplan.JudgeJson;
import com.legend.testexecutionplan.KindClass;
import com.legend.builtin.NativeFn;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.testexecutionplan.TypedSide;
import java.util.ArrayList;
import java.util.List;

/**
 * THE DATABASE JUDGE (task #27, 2026-09-21 — split out of AssertVerdicts): both sides
 * of an assert are PLANNED, composed by {@link VerdictSql} into one
 * verdict statement (deferred into the body's batch), and the database returns the
 * verdict row. No value is compared in Java here; an undecidable pair is UNJUDGED,
 * named. The router ({@link AssertVerdicts}) classifies the assert and hands the sides
 * over; the host judge ({@link HostJudge}) is the other arm of the same router.
 */

public final class DatabaseJudge {
    private DatabaseJudge() {
    }

    static TypedSide databaseVerdict(String name, boolean wantEqual,
            TypedSpec eSpec, TypedSpec aSpec, List<TypedSpec> letPrefix,
            SpecCompiler specs, BodyDriver.ExecEnv env,
            @com.legend.base.Nullable AssertVerdicts.SpliceHook hook, boolean canonicalOrder,
            boolean cellPool) {
        return databaseVerdict(name, wantEqual, eSpec, aSpec, letPrefix, specs, env, hook,
                canonicalOrder, cellPool, false);
    }

    /** {@code gridPairArm}: the pair is the GRID PAIR family's (two relation values compared as grids, the grid
     *  owner's rule): its schemas decide where they differ -- names or widths false at planning, kinds spelled in the
     *  expected's. Another family that reaches two grids (a flat cells compare) compares their cells alone
     *  (2026-11-04: the corpus's validation tests, whose cells agree under other column names). */
    static TypedSide databaseVerdict(String name, boolean wantEqual,
            TypedSpec eSpec, TypedSpec aSpec, List<TypedSpec> letPrefix,
            SpecCompiler specs, BodyDriver.ExecEnv env,
            @com.legend.base.Nullable AssertVerdicts.SpliceHook hook, boolean canonicalOrder,
            boolean cellPool, boolean gridPairArm) {
        SPIKE2.set(new Object[] {letPrefix, hook});
        KindClass ke = AssertVerdicts.kindKey(eSpec, letPrefix, env);
        KindClass ka = AssertVerdicts.kindKey(aSpec, letPrefix, env);
        boolean anyNil = com.legend.compiler.element.type.PlatformTypes.isNil(eSpec.info().type())
                || com.legend.compiler.element.type.PlatformTypes.isNil(aSpec.info().type());
        boolean anyAny = AssertVerdicts.isAnyStamped(eSpec) || AssertVerdicts.isAnyStamped(aSpec);
        boolean bothGrids = com.legend.compiler.element.type.Type.isRelation(eSpec.info().type())
                && com.legend.compiler.element.type.Type.isRelation(aSpec.info().type());
        // register S401: refused by name where only identity decides; a Variant against values of other types alone
        // is the typed pair's (the same only where both are empty, the product's comparison), never the kind gate's
        // two primitives of different kinds (X4: never equal, S127) are the typed pair's too, its record the host's (the
        // final audit of c758fe95: a sentence planned here had been the one failure no record carried)
        if (ke != null && ka != null && !anyNil && !anyAny && !bothGrids && !ke.equals(ka)
                && !JudgmentFacts.variantDisjoint(eSpec, aSpec) && !(ke.primitive() && ka.primitive())) {
            // a class / generic side's static class is a declaration, not
            // the value's kind (a supertype stamp over equal instances):
            // leg 3.2's instance canon decides; unjudged until then
            return unjudged(name, "kind-gate: non-primitive", " ("
                    + AssertVerdicts.typeName(eSpec) + " vs " + AssertVerdicts.typeName(aSpec) + ")");
        }
        // the riders plan WITHOUT the canon-text sort: the statement orders
        // (string_agg ORDER BY __c for a multiset form) and a grid's value
        // peer is chunked into rows in its ARRIVAL order — a wrap-time sort
        // would scramble the cells across rows (3.1b lane witness)
        // an enum against an UNTYPED wire ($row.values->at(0), toDomainValue):
        // the carrier holds the NAME and no enumeration — the pair's ONE
        // declared enumeration frames the untyped AssertVerdicts.side (Rule 2: at the
        // boundary the declared kind is assigned; the host compares the names)
        String frameE = null;
        String frameA = null;
        if (!anyNil && anyAny && ke instanceof KindClass.Enum ^ ka instanceof KindClass.Enum) {
            if (ke instanceof KindClass.Enum en) {
                frameA = en.fqn();
            } else if (ka instanceof KindClass.Enum en) {
                frameE = en.fqn();
            }
        }
        var re = new CanonRider(false, false, frameE);
        var ra = new CanonRider(false, false, frameA);
        // the golden's ^TDSNull() cells spell the bare sentinel (direction-
        // aware: the EXPECTED side only, as TdsCompare.peerElementCanons) —
        // rewritten at plan time so the cell rides the literal channel as
        // the string 'TDSNull' the peer rule maps, never a JSON tree
        eSpec = com.legend.compiler.spec.AssertConditions.tdsNullSentinel(eSpec);
        BodyDriver.PlannedValue pe = BodyDriver.planValue(eSpec, letPrefix, specs, env, re, hook);
        BodyDriver.PlannedValue pa = BodyDriver.planValue(aSpec, letPrefix, specs, env, ra, hook);
        // a HOST-CONSTANT side is bound on the OTHER side's database (a
        // literal evaluates anywhere; a planned side reads where its tables
        // are — the system database for a metamodel read)
        BodyDriver.ExecEnv on = pe.side() != null && !pe.side().storeFree()
                ? env.withTarget(pe.side().target())
                : pa.side() != null && !pa.side().storeFree() ? env.withTarget(pa.side().target())
                : env;
        BodyDriver.WrappedSide we = pe.side() != null ? pe.side()
                : constantSide(pe.answered(), eSpec, re, false, env, on);
        BodyDriver.WrappedSide wa = pa.side() != null ? pa.side()
                : constantSide(pa.answered(), aSpec, ra, false, env, on);
        String why = we == null ? "host-value AssertVerdicts.side (expected): " + describe(pe.answered())
                : wa == null ? "host-value AssertVerdicts.side (actual): " + describe(pa.answered())
                : re.declined() != null ? "side-e: " + re.declined()
                : ra.declined() != null ? "side-a: " + ra.declined()
                : !we.target().equals(wa.target()) && !we.storeFree() && !wa.storeFree()
                        ? "sides on different databases"
                : null;
        // a GRID side (the tabular wrap): two grids compared as typed rows; a grid against a list as the list the
        // product reads it as; any other pair refused by name (item 3's S4, the sentence rows' deletion, 2026-11-22)
        if (why == null && re.tdsWrapped() != ra.tdsWrapped()) {
            // a grid against a list (item 3's S4, the last families, and the audit of 946d16f2): a one-column grid's
            // values, a wider grid's cells row-major, as any side's
            TypedSide one = gridColumnPair(name, wantEqual, eSpec, aSpec, re, ra, java.util.Objects.requireNonNull(we),
                    java.util.Objects.requireNonNull(wa), canonicalOrder, specs, env);
            if (one != null) {
                return one;
            }
        }
        if (why == null && (re.tdsWrapped() || ra.tdsWrapped())) {
            var se = re.tdsWrapped() && ra.tdsWrapped() ? AssertVerdicts.effectiveSchema(java.util.Objects.requireNonNull(we))
                    : null;
            var sa = se == null ? null : AssertVerdicts.effectiveSchema(java.util.Objects.requireNonNull(wa));
            // TYPED (item 3's S4, tables): each grid's rows as typed cells, each by its own declared columns (the
            // user's ruling of 2026-11-03, the host's TdsCompare.grids), compared in order where the actual is
            // sorted, else as a multiset of rows; names or widths that differ false by the schemas
            var typed = !gridPairArm || cellPool || se == null || sa == null ? null : VerdictSql
                    .typedTables(java.util.Objects.requireNonNull(we).plan(), se,
                            java.util.Objects.requireNonNull(wa).plan(), sa, canonicalOrder, wantEqual);
            if (typed == null) {
                return unjudged(name, se == null || sa == null ? "a grid against a side of another shape: no typed form"
                        : "two grids with no typed form (" + (cellPool ? "a cell pool" : "columns with no typed kind")
                        + ")");
            }
            return runTyped(name, typed, new com.legend.testexecutionplan.RootLoop.Report(
                    com.legend.testexecutionplan.RootLoop.Family.GRIDS, wantEqual, null, null, null, -1),
                    env.withTarget(java.util.Objects.requireNonNull(we).storeFree() ? java.util.Objects
                            .requireNonNull(wa).target() : we.target()));
        }
        // a store-free side rides the store-reading side's database
        BodyDriver.ExecEnv runOn = we != null && wa != null
                ? env.withTarget(we.storeFree() ? wa.target() : we.target()) : env;
        int ie = -1;
        int ia = -1;
        if (why == null) {
            boolean literal = literal(re, ra, anyNil, anyAny);
            ie = literal ? re.literalIndex() : 0;
            ia = literal ? ra.literalIndex() : 0;
            int bareE = re.kinds().size() - (re.literalIndex() >= 0 ? 1 : 0);
            int bareA = ra.kinds().size() - (ra.literalIndex() >= 0 ? 1 : 0);
            if (literal && (ie < 0 || ia < 0)) {
                why = "no literal channel";
            } else if (!literal && (bareE > 1 || bareA > 1)) {
                why = "unrefined-number: multi-candidate side";
            }
        }
        // BUCKET 5, objects (one, or a list of them): the product's own comparison too -- an object by the class it
        // is and its keys (until 2026-11-29 the checker read each side's instances as texts of its own making,
        // a typed pair of its own). An identity assert (assertEq, assertIs) keeps its own record's family.
        boolean objects = com.legend.lowering.EqForm.anObject(eSpec) && com.legend.lowering.EqForm.anObject(aSpec);
        // (objects each carried as its document's text are the documents' family, below: their record reads the
        // documents)
        boolean asDocuments = we != null && wa != null
                && we.plan().outputs().get(0).type() == com.legend.sql.SqlType.Scalar.VARCHAR
                && wa.plan().outputs().get(0).type() == com.legend.sql.SqlType.Scalar.VARCHAR;
        if (we != null && wa != null && (why == null || re.declined() != null || ra.declined() != null)
                && (objects && !asDocuments || com.legend.lowering.EqForm.aContainer(eSpec)
                        && com.legend.lowering.EqForm.aContainer(aSpec))) {
            // BUCKETS 3 AND 4 AND THE CONTAINERS AFTER THEM (Pairs, Lists, maps, holding anything): the assert is the
            // product's own comparison of the two, each bound once, its record the two values the row returns (no
            // typed pair of the checker's own reads a container: until 2026-11-29 these declined by name)
            TypedSide meant = theProductsComparison(name, wantEqual, eSpec, eSpec.info().type(), aSpec,
                    aSpec.info().type(), we.plan(), wa.plan(), canonicalOrder, canonicalOrder
                            ? com.legend.testexecutionplan.RootLoop.Family.SAME_ELEMENTS
                            : objects && (name.equals("assertEq") || name.equals("assertIs"))
                                    ? com.legend.testexecutionplan.RootLoop.Family.EQ
                            : com.legend.testexecutionplan.RootLoop.Family.EQUALS, specs, env, runOn, false);
            if (meant != null) {
                return meant;
            }
        }
        if (why != null) {
            return unjudged(name, why);
        }
        // TYPED (item 3's S4, 2026-11-21, the user's Q-A): two sides of one scalar kind the database answers as the
        // host reads it are compared as typed values, their failure recorded by the host's builders from the values
        // the pair's typed kinds (two number kinds unequal unless empty, S127; a date by its
        // kind and its instant, S399)
        // THE COMPARISON THE ASSERT MEANS: every pair of two sides is the product's own comparison of the two -- ==
        // in order, hasSameElements in any order -- lowered as one written in a query is, each side BOUND ONCE (its
        // typed node standing for the column that already holds its value), so the verdict is no reading of the
        // checker's own and the values the failure records are the values compared. Until 2026-11-29 a pair the
        // product's rule was not asked for was read by a typed pair of the checker's own (a typed pair in JudgmentFacts
        // over lowering.SideEqualities.pair: seven forms, a second reading of every kind), deleted that day.
        com.legend.compiler.element.type.Type eT = eSpec.info().type();
        com.legend.compiler.element.type.Type aT = aSpec.info().type();
        java.util.Objects.requireNonNull(we);
        java.util.Objects.requireNonNull(wa);
        // Two plain values of two types (an Integer and a Float, an enumeration's value and a String, a day and a
        // date-time, a date of any precision and a value that is no date) are the same only where both hold nothing:
        // the verdict is that, with neither value compared, and the record the two values.
        // (under eq an Integer beside a Decimal are two types too: the user's ruling of 2026-11-29)
        boolean twoTypes = twoTypes(eT, aT, env.ctx())
                || name.endsWith("Eq") && com.legend.lowering.EqSame.ofTwoExactTypes(eSpec, aSpec);
        if (plainValue(eT) && plainValue(aT)) {
            // (plain values of one type, an enumeration's, exact numbers at any scale, dates of which one is typed
            // the abstract Date: bound as the types they are declared)
            // (a side whose values are typed when the query runs is bound with its kinds, and so is the record: its
            // family is the one that reads a record of kinds -- named EQUALS, a failure's record printed the raw
            // kinds, found 2026-11-29 by AssertBarTest.aDateTimeIsComparedAtEveryDigitItCarries)
            TypedSide meant = theProductsComparison(name, wantEqual, eSpec, eT, aSpec, aT, we.plan(), wa.plan(),
                    canonicalOrder, com.legend.testexecutionplan.RootLoop.Family.equality(canonicalOrder,
                            !twoTypes && (we.plan().outputs().get(0).type() instanceof com.legend.sql.SqlType.Tagged
                                    || wa.plan().outputs().get(0).type() instanceof com.legend.sql.SqlType.Tagged)),
                    specs, env, runOn, twoTypes);
            if (meant != null) {
                return meant;
            }
        }
        // Every other pair, bound as the kinds its plans name: numbers of which a side is typed Number (two kinds
        // the text names that can never be equal -- an exact one and a Float -- the same only where both hold
        // nothing); a side the types say holds nothing; values typed when the query runs (a mixed list: each side
        // the list over its rows, its record each value with its kind); a Variant against another type (register
        // S401: never the same value); an instance carried as its document's text.
        Boolean oneFamily = com.legend.lowering.EqTagged.numbersOfOneFamily(eSpec, aSpec);
        // (two plain kinds the plans name that are two types -- a side typed Any that is a String when it runs,
        // against an Integer: never the same, by the test of two written types above over the kinds. Left to the
        // comparison, the database was handed an Integer against a text and failed the statement: found 2026-11-29,
        // assertEquals(1, [1, 'a']->at(1)); the landed code's typed pair failed the assert with its record)
        com.legend.compiler.element.type.Type ek = re.kinds().get(ie);
        com.legend.compiler.element.type.Type ak = ra.kinds().get(ia);
        boolean twoKinds = twoTypes(ek, ak, env.ctx());
        boolean apart = Boolean.FALSE.equals(oneFamily) || twoKinds || twoTypes
                || JudgmentFacts.variantDisjoint(eSpec, aSpec);
        boolean kinded = !apart && (we.plan().outputs().get(0).type() instanceof com.legend.sql.SqlType.Tagged
                || wa.plan().outputs().get(0).type() instanceof com.legend.sql.SqlType.Tagged);
        String ef = com.legend.compiler.element.EqualityKeys.fqnOf(eT);
        boolean documents = !canonicalOrder && ef != null && ef.equals(com.legend.compiler.element.EqualityKeys.fqnOf(aT))
                && we.plan().outputs().get(0).type() == com.legend.sql.SqlType.Scalar.VARCHAR
                && wa.plan().outputs().get(0).type() == com.legend.sql.SqlType.Scalar.VARCHAR
                && !com.legend.compiler.element.type.PlatformTypes.isAny(eT)
                && !env.ctx().isSubtype(ef, "meta::pure::metamodel::PackageableElement");
        TypedSide meant = theProductsComparison(name, wantEqual, eSpec, re.kinds().get(ie), aSpec, ra.kinds().get(ia),
                we.plan(), wa.plan(), canonicalOrder, kinded
                        ? com.legend.testexecutionplan.RootLoop.Family.equality(canonicalOrder, true)
                        : documents ? com.legend.testexecutionplan.RootLoop.Family.EQUALS_DOCUMENTS
                        : canonicalOrder ? com.legend.testexecutionplan.RootLoop.Family.SAME_ELEMENTS
                        : com.legend.testexecutionplan.RootLoop.Family.EQUALS, specs, env, runOn, apart);
        if (meant != null) {
            return meant;
        }
        // a side whose value has no type a row can carry: refused by name
        return unjudged(name, "a pair with no typed form (" + re.kinds().get(ie).typeName() + " against "
                + ra.kinds().get(ia).typeName() + ")");
    }

    /** Whether {@code t} is a plain value's type: a primitive value's, an enumeration's, a Decimal's at a scale, or
     *  the abstract Date (a year, a year-month, a date built to the hour: its precision is its value's). */
    private static boolean plainValue(com.legend.compiler.element.type.Type t) {
        return t == com.legend.compiler.element.type.Type.Primitive.INTEGER
                || t == com.legend.compiler.element.type.Type.Primitive.DECIMAL
                || t == com.legend.compiler.element.type.Type.Primitive.FLOAT
                || t == com.legend.compiler.element.type.Type.Primitive.STRING
                || t == com.legend.compiler.element.type.Type.Primitive.BOOLEAN
                || t == com.legend.compiler.element.type.Type.Primitive.STRICT_DATE
                || t == com.legend.compiler.element.type.Type.Primitive.DATE_TIME
                || t == com.legend.compiler.element.type.Type.Primitive.DATE
                || t instanceof com.legend.compiler.element.type.Type.EnumType
                || t instanceof com.legend.compiler.element.type.Type.PrecisionDecimal;
    }

    /** Whether two plain values of these types can never be the same value: the type-checker's own answer
     *  ({@code EqualityClasses.neverEqual}; an Integer and a Decimal are one family, a date typed the abstract Date
     *  is read by its written precision), never a reading of the checker's own. */
    private static boolean twoTypes(com.legend.compiler.element.type.Type e, com.legend.compiler.element.type.Type a,
            com.legend.compiler.element.ModelContext ctx) {
        return plainValue(e) && plainValue(a)
                && com.legend.compiler.spec.EqualityClasses.neverEqual(e, a, ctx).isPresent();
    }

    /** {@code side}, where it is declared to hold exactly one value, as the same value declared to hold at most
     *  one: a view of its own type over it (never lowered: the side is bound, {@code Lowerer.overSides}); any other
     *  side as it is. */
    private static TypedSpec atMostOneView(TypedSpec side) {
        return com.legend.compiler.spec.AssertConditions.atMostOne(side);
    }

    /** AN ASSERT OF TWO SIDES AS THE PRODUCT'S OWN COMPARISON OF THEM (step 6B's slice 6; each bucket as it moves,
     *  the clean equality, 2026-11-29): each side bound once, the product's {@code ==} (or {@code hasSameElements})
     *  over the two bound sides the verdict, the two sides' values the row's and so the failure's record. Null where
     *  a side's value has no type the row can carry. */
    private static @com.legend.base.Nullable TypedSide theProductsComparison(String name, boolean wantEqual,
            TypedSpec eSpec, com.legend.compiler.element.type.Type eKind, TypedSpec aSpec,
            com.legend.compiler.element.type.Type aKind, com.legend.sql.SqlQuery ePlan, com.legend.sql.SqlQuery aPlan,
            boolean canonicalOrder, com.legend.testexecutionplan.RootLoop.Family family, SpecCompiler specs,
            BodyDriver.ExecEnv env, BodyDriver.ExecEnv runOn, boolean twoTypes) {
        TypedSpec expected = atMostOneView(eSpec);
        TypedSpec actual = atMostOneView(aSpec);
        TypedSpec same = twoTypes ? com.legend.compiler.spec.AssertConditions.sameOnlyWhereBothEmpty(expected, actual,
                specs) : canonicalOrder
                ? com.legend.compiler.spec.AssertConditions.sameElements(expected, actual, specs)
                : com.legend.compiler.spec.AssertConditions.sameSides(expected, actual, specs);
        // SPIKE 2 (2026-12-06, scratch): the condition planned WHOLE as the product plans a query's, each side an
        // ordinary typed value of that statement; its one Boolean the verdict. Nothing is bound to it: the bound
        // sides below are the failure's record alone
        com.legend.sql.SqlQuery condRows = conditionRows(same, specs, env);
        if (condRows == null) {
            return null;
        }
        com.legend.lowering.SideEqualities.Compared compared = withCondition(com.legend.lowering.SideEqualities.boundOnce(
                ePlan, eKind, atMostOne(expected), aPlan, aKind, atMostOne(actual),
                (e, a) -> conditionValue(condRows), keysOfObjects(eSpec, env),
                keysOfObjects(aSpec, env)), condRows);
        VerdictSql.TypedRow typed = VerdictSql.typed(compared, wantEqual,
                true);
        // (a container holding an object: its record lists each keyed instance by its class and keys, as the host
        // judge's does -- the facts that restriction reads ride the report)
        return typed == null ? null : runTyped(name, typed, new com.legend.testexecutionplan.RootLoop.Report(family,
                wantEqual, JudgmentFacts.sideFacts(eSpec), JudgmentFacts.sideFacts(aSpec), null, -1,
                com.legend.lowering.EqForm.eitherHoldsAnObject(eSpec, aSpec)
                        || com.legend.lowering.EqForm.anObject(eSpec) && com.legend.lowering.EqForm.anObject(aSpec)
                        ? JudgmentFacts.keys(eSpec, aSpec, env.ctx()) : null), runOn);
    }

    /** SPIKE 2: the letPrefix and splice hook of the assert being planned (set at the two entries). */
    private static final ThreadLocal<Object[]> SPIKE2 = new ThreadLocal<>();

    /** SPIKE 2: {@code condition} planned whole as a side whose one Boolean the product computes; its typed rows
     *  ({@code __o}, {@code __rn}), or null (refused, counted on stderr). */
    @SuppressWarnings("unchecked")
    private static com.legend.sql.@com.legend.base.Nullable SqlQuery conditionRows(TypedSpec condition,
            SpecCompiler specs, BodyDriver.ExecEnv env) {
        Object[] ctx = java.util.Objects.requireNonNull(SPIKE2.get(), "spike 2: no assert context");
        SideRows side;
        try {
            side = planSide(condition, false, (List<TypedSpec>) ctx[0], specs, env,
                    (AssertVerdicts.SpliceHook) ctx[1]);
        } catch (RuntimeException refused) {
            System.err.println("SPIKE2-NOPLAN: " + refused.getClass().getSimpleName() + ": " + refused.getMessage());
            throw refused;
        }
        if (side.side() == null || side.why() != null) {
            System.err.println("SPIKE2-NOPLAN: " + side.why());
            return null;
        }
        com.legend.sql.SqlQuery rows = com.legend.lowering.SideEqualities.valueRows(side.side().plan());
        if (rows == null) {
            System.err.println("SPIKE2-NOROWS: " + side.side().plan().getClass().getSimpleName());
        }
        return rows;
    }

    private static final String SPIKE2_CTE = "__cond";

    /** SPIKE 2: the condition's one Boolean, read from its CTE. */
    private static com.legend.sql.SqlExpr conditionValue(com.legend.sql.SqlQuery condRows) {
        return new com.legend.sql.SqlExpr.ScalarSubquery(com.legend.lowering.SideEqualities.single(SPIKE2_CTE, condRows));
    }

    /** SPIKE 2: {@code compared} with the condition's rows as one more CTE. */
    private static com.legend.lowering.SideEqualities.@com.legend.base.Nullable Compared withCondition(
            com.legend.lowering.SideEqualities.@com.legend.base.Nullable Compared compared,
            com.legend.sql.SqlQuery condRows) {
        if (compared == null) {
            return null;
        }
        List<com.legend.sql.SqlWith.Cte> ctes = new java.util.ArrayList<>(compared.ctes());
        ctes.add(new com.legend.sql.SqlWith.Cte(SPIKE2_CTE, condRows));
        com.legend.lowering.SideEqualities.Compared alone = compared.alone() == null ? null
                : withCondition(compared.alone(), condRows);
        return new com.legend.lowering.SideEqualities.Compared(ctes, compared.from(), compared.same(), compared.held(),
                alone);
    }

    /** {@code same}, the product's comparison of {@code expected} and {@code actual}, lowered by the product over the
     *  two sides as they are bound: each typed node standing for its bound value and rows. */
    private static com.legend.sql.SqlExpr overBound(TypedSpec same, TypedSpec expected,
            com.legend.lowering.SideEqualities.Bound e, TypedSpec actual, com.legend.lowering.SideEqualities.Bound a,
            BodyDriver.ExecEnv env) {
        // (by identity: two sides written alike are two typed nodes that are equal as values)
        var values = new java.util.IdentityHashMap<TypedSpec, com.legend.sql.SqlExpr>(java.util.Map.of(expected, e.value()));
        var rows = new java.util.IdentityHashMap<TypedSpec, com.legend.sql.SqlQuery>(java.util.Map.of(expected, e.rows()));
        values.put(actual, a.value());
        rows.put(actual, a.rows());
        return com.legend.planner.SidePlanner.overSides(same, values, rows, env.plan());
    }

    /** The keys a side of objects is recorded by (its class's, where it is a keyed class's), else null. */
    private static com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys keysOfObjects(TypedSpec side,
            BodyDriver.ExecEnv env) {
        return com.legend.lowering.EqForm.anObject(side)
                ? com.legend.compiler.element.EqualityKeys.resolve(env.ctx(), side.info().type()) : null;
    }

    /** Whether {@code side} is declared to hold at most one value. */
    private static boolean atMostOne(TypedSpec side) {
        return side.info().multiplicity() instanceof com.legend.compiler.element.type.Multiplicity.Bounded b
                && b.upper() != null && b.upper() <= 1;
    }

    /** A one-column grid against a list (item 3's S4, the last families): the grid's column as a side of its declared
     *  kind, the peer its one kind (its literal channel's where it rides one), compared as any typed pair; null where
     *  the grid has another width or a side no typed form. */
    private static @com.legend.base.Nullable TypedSide gridColumnPair(String name, boolean wantEqual, TypedSpec eSpec,
            TypedSpec aSpec, CanonRider re, CanonRider ra,
            BodyDriver.WrappedSide we, BodyDriver.WrappedSide wa, boolean canonicalOrder, SpecCompiler specs,
            BodyDriver.ExecEnv env) {
        boolean gridE = re.tdsWrapped();
        var schema = AssertVerdicts.effectiveSchema(gridE ? we : wa);
        CanonRider peer = gridE ? ra : re;
        com.legend.compiler.element.type.Type pk = peer.literalOnly() && peer.literalIndex() >= 0
                ? peer.kinds().get(peer.literalIndex()) : oneKind(peer);
        if (schema == null || schema.columns().isEmpty()) {
            return null;
        }
        com.legend.compiler.element.type.Type ck;
        com.legend.sql.SqlQuery column;
        if (schema.columns().size() > 1) {
            // a wider grid: its cells row-major, each of its column's kind (the product's flatten), a tagged list
            column = VerdictSql.gridCells((gridE ? we : wa).plan(), schema);
            ck = new com.legend.compiler.element.type.Type.ClassType(com.legend.compiler.element.type.PlatformTypes.ANY);
            pk = pk != null ? pk : (gridE ? aSpec : eSpec).info().type();
        } else {
            column = VerdictSql.gridColumn((gridE ? we : wa).plan(), schema.columns().get(0).name());
            ck = schema.columns().get(0).type();
        }
        if (column == null || pk == null) {
            return null;
        }
        com.legend.sql.SqlQuery ep = gridE ? column : we.plan();
        com.legend.sql.SqlQuery ap = gridE ? wa.plan() : column;
        // (the grid read as the list of its cells: a view of that type over it, the side bound to those cells)
        TypedSpec eView = gridE ? com.legend.compiler.spec.AssertConditions.valuesOf(eSpec, ck) : eSpec;
        TypedSpec aView = gridE ? aSpec : com.legend.compiler.spec.AssertConditions.valuesOf(aSpec, ck);
        boolean kinded = ep.outputs().get(0).type() instanceof com.legend.sql.SqlType.Tagged
                || ap.outputs().get(0).type() instanceof com.legend.sql.SqlType.Tagged;
        return theProductsComparison(name, wantEqual, eView, gridE ? ck : pk, aView, gridE ? pk : ck, ep, ap,
                canonicalOrder, kinded ? com.legend.testexecutionplan.RootLoop.Family.equality(canonicalOrder, true)
                        : canonicalOrder ? com.legend.testexecutionplan.RootLoop.Family.SAME_ELEMENTS
                        : com.legend.testexecutionplan.RootLoop.Family.EQUALS, specs, env,
                env.withTarget(we.storeFree() ? wa.target() : we.target()), false);
    }

    /** Whether the pair compares in the literal channel (a mixed-kind or Any-stamped side). */
    private static boolean literal(CanonRider re, CanonRider ra, boolean anyNil,
            boolean anyAny) {
        return !anyNil && (anyAny || re.literalOnly() || ra.literalOnly());
    }

    /** {@code message}, a caller's failure text, planned as the verdict carries it -- a constant the compiler folds (a
     *  literal, a join of literals), else the one-row relation the database computes -- with the session its row reads
     *  (the body's where it reads no store). */
    record PlannedMessage(VerdictSql.FailureMessage message, com.legend.executionplan.ExecutionPlan.Target on) {
    }

    static PlannedMessage plannedMessage(TypedSpec message, List<TypedSpec> letPrefix,
            SpecCompiler specs, BodyDriver.ExecEnv env, @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
        // a caller's message: a final print, its literals' join the compiler's (a ruled carve-out: Q-S7b, 2026-11-22)
        Object folded = com.legend.compiler.spec.typed.Literals.joined(message, letPrefix);
        if (folded instanceof String s) {
            return new PlannedMessage(new VerdictSql.FailureMessage(s, null), env.target());
        }
        BodyDriver.PlannedValue pv = BodyDriver.planHostSide(message, letPrefix, specs, env, false, HostSides.Fold.NONE,
                hook == null ? null : hook::apply);
        BodyDriver.WrappedSide side = pv.side();
        if (side == null) {
            throw new IllegalStateException("an assert's message planned no side and folds to no String: "
                    + message.getClass().getSimpleName());
        }
        return new PlannedMessage(new VerdictSql.FailureMessage(null,
                VerdictSql.firstValueRow(side.plan())),
                side.storeFree() ? env.target() : side.target());
    }

    /** A TYPED member deferred on the body's verdict batch (item 3's S4, 2026-11-21): its row and schema, its failure
     *  recorded at run by {@code report} -- a caller's literal message its failure fixed at planning. */
    static TypedSide runTyped(String name, VerdictSql.TypedRow member,
            com.legend.testexecutionplan.RootLoop.Report report, BodyDriver.ExecEnv runOn) {
        VerdictSql.FailureMessage m = runOn.failureMessage();
        if (m != null) {
            if (m.literal() == null) {
                throw new IllegalStateException(name + ": a caller's message that reads is the batch's (VerdictBatch"
                        + ".message), never the row's");
            }
            report = report.withFixed(com.legend.error.AssertKind.MESSAGE.record(
                    java.util.Map.of("message", m.literal())));
        }
        com.legend.testplan.VerdictBatch batch = runOn.verdictBatch();
        if (batch != null && batch.active()) {
            batch.deferTyped(name, member.row(), member.schema(), report, runOn.target());
            return com.legend.testexecutionplan.Verdicts.ok();
        }
        throw new IllegalStateException(name + ": a verdict statement outside its body's verdict batch");
    }

    /** A side's one kind, its literal channel aside (a rider lists its kinds, then its literal channel's where it has
     *  one), or null where it has another count or rides the literal channel alone (S4's measurement, 2026-11-22:
     *  until then the typed gates asked for one kind in all, and every side carrying a literal channel -- most of the
     *  conditions, tolerances and subsets -- declined). */
    private static com.legend.compiler.element.type.@com.legend.base.Nullable Type oneKind(CanonRider r) {
        return !r.literalOnly() && r.kinds().size() - (r.literalIndex() >= 0 ? 1 : 0) == 1 ? r.kinds().get(0) : null;
    }

    /** A side's one number kind where it states one (an Integer, a Float, a Decimal), else null. */
    private static com.legend.compiler.element.type.@com.legend.base.Nullable Type numberKind(SideRows s) {
        CanonRider r = s.rider();
        com.legend.compiler.element.type.@com.legend.base.Nullable Type k = r == null ? null : oneKind(r);
        if (k == null || s.side() == null) {
            return null;
        }
        // (a Decimal of a declared precision, every {@code ...D} literal's type, is a Decimal: the audit of 946d16f2)
        return k instanceof com.legend.compiler.element.type.Type.PrecisionDecimal
                ? com.legend.compiler.element.type.Type.Primitive.DECIMAL
                : k == com.legend.compiler.element.type.Type.Primitive.INTEGER
                || k == com.legend.compiler.element.type.Type.Primitive.FLOAT
                || k == com.legend.compiler.element.type.Type.Primitive.DECIMAL ? k : null;
    }

    static SideRows planSide(TypedSpec spec, boolean expected, List<TypedSpec> letPrefix,
            SpecCompiler specs, BodyDriver.ExecEnv env, @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
        return planSide(spec, expected, true, letPrefix, specs, env, hook);
    }

    /** {@code needCanon} false = the family only COUNTS (size / emptiness):
     * a declined canon is not a reason, the plan's rows are. */
    static SideRows planSide(TypedSpec spec, boolean expected, boolean needCanon,
            List<TypedSpec> letPrefix, SpecCompiler specs, BodyDriver.ExecEnv env,
            @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
        return planSide(spec, expected, needCanon, false, letPrefix, specs, env, hook);
    }

    /** {@code canonicalJson} = the side's JSON objects are written with
     * their keys sorted (the JSON verdict's plan). */
    static SideRows planSide(TypedSpec spec, boolean expected, boolean needCanon,
            boolean canonicalJson, List<TypedSpec> letPrefix, SpecCompiler specs,
            BodyDriver.ExecEnv env, @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
        return planSide(spec, expected, needCanon, canonicalJson, null, letPrefix, specs, env, hook);
    }

    /** {@code enumFrame} = the pair's declared enumeration framing an untyped
     * or abstract-Enum AssertVerdicts.side (CanonRider.enumFrame). */
    static SideRows planSide(TypedSpec spec, boolean expected, boolean needCanon,
            boolean canonicalJson, @com.legend.base.Nullable String enumFrame, List<TypedSpec> letPrefix,
            SpecCompiler specs, BodyDriver.ExecEnv env, @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
        var rider = new CanonRider(false, canonicalJson, enumFrame);
        TypedSpec s = expected ? com.legend.compiler.spec.AssertConditions.tdsNullSentinel(spec) : spec;
        BodyDriver.PlannedValue pv = BodyDriver.planValue(s, letPrefix, specs, env, rider, hook);
        BodyDriver.WrappedSide w = pv.side() != null ? pv.side()
                : constantSide(pv.answered(), s, rider, false, env, env);
        if (w == null) {
            return new SideRows(null, rider, "host-value side: " + describe(pv.answered()));
        }
        if (needCanon && (rider.declined() != null || w.shape() == com.legend.plan.ResultShape.GRAPH)) {
            // a decline is the database judge's own word only for a side the database could run: a side the dialect
            // cannot write raises its refusal here, as the host judge's read of the same side raises it (2026-11-03:
            // H2's Variant sides declined their canon before the side was written, so the database judge alone read
            // UNJUDGED where the host judge, and the ledger, read the dialect's UNNEST refusal); planning only, a
            // render with nothing sent
            env.dialect().renderStatement(env.read(w.plan()));
            return new SideRows(w, rider, rider.declined() != null ? "side: " + rider.declined()
                    : "graph AssertVerdicts.side (leg 3.2)");
        }
        return new SideRows(w, rider, null);
    }

    /** Whether a side is a Map or a List: a value with no identity on any carrier ({@code eq}'s refusal). */
    private static boolean collectionKind(TypedSpec s) {
        String f = com.legend.compiler.element.EqualityKeys.fqnOf(s.info().type());
        return com.legend.compiler.element.type.PlatformTypes.LIST.equals(f)
                || "meta::pure::functions::collection::Map".equals(f);
    }

    /** THE ONE UNJUDGED OUTCOME (leg 3.3, audit §4y): the database judge
     * declined the shape — counted, then raised as a verdict failure that
     * CARRIES its reason (the runner's ledger reads the type, never the
     * text). {@code detail} rides the message only. */
    static TypedSide unjudged(String name, String why) {
        return unjudged(name, why, "");
    }

    static TypedSide unjudged(String name, String why, String detail) {
        // counted UNJUDGED at the root's turn, where the plan's failure is raised (RootLoops); planning counts nothing
        // (the slice 3 invariant audit, 2026-11-08)
        throw com.legend.error.AssertFailed.unjudged(why,
                name + ": UNJUDGED in database mode — " + why + detail);
    }

    /** {@code negated}: {@code assertNotSize} (#28): the size row with the polarity flipped, its negated sentence. */
    static TypedSide databaseSize(String name, List<TypedSpec> args,
            List<TypedSpec> letPrefix, SpecCompiler specs, BodyDriver.ExecEnv env,
            @com.legend.base.Nullable AssertVerdicts.SpliceHook hook, boolean negated) {
        SideRows coll = planSide(args.get(0), false, false, letPrefix, specs, env, hook);
        if (coll.why() != null) {
            return unjudged(name, coll.why());
        }
        SideRows n = planSide(args.get(1), false, letPrefix, specs, env, hook);
        if (n.why() != null) {
            return unjudged(name, "size arg: " + n.why());
        }
        boolean envelope = java.util.Objects.requireNonNull(coll.rider()).tdsWrapped()
                && AssertVerdicts.envelopeValuesRead(args.get(0), letPrefix);
        CanonRider nr = n.rider();
        if (!envelope && nr != null && !nr.literalOnly()
                && oneKind(nr) == com.legend.compiler.element.type.Type.Primitive.INTEGER
                && n.side() != null) {
            // THE CONDITION THE ASSERT MEANS, size(c) == n (the equality program's first slice, 2026-11-26): the
            // product's own count and the product's own ==, each side's value read once and riding the failure -- a
            // graph's root objects too, which the product counts (until then a member of the judge's own). The
            // collection was planned above only to be refused by name where it is no side (a relation, an envelope)
            TypedSpec size = com.legend.compiler.spec.AssertConditions.sizeOf(args.get(0), specs);
            SideRows count = planSide(size, false, letPrefix, specs, env, hook);
            BodyDriver.WrappedSide counted = count.side();
            if (count.why() != null || counted == null) {
                return unjudged(name, "the collection's size: " + (count.why() != null ? count.why() : "no value"));
            }
            TypedSpec same = com.legend.compiler.spec.AssertConditions.sameValue(args.get(1).info(), size.info(),
                    !negated, specs);
            VerdictSql.TypedRow typed = VerdictSql.typedOverValues(
                    VerdictSql.ValueSide.pair(n.side().plan(), counted.plan(), size.info().type()),
                    bound -> com.legend.planner.SidePlanner.over(same, bound, env.plan()));
            if (typed != null) {
                return runTyped(name, typed, new com.legend.testexecutionplan.RootLoop.Report(
                        com.legend.testexecutionplan.RootLoop.Family.SIZE, !negated, null, null, null, -1),
                        count.on(env));
            }
        }
        // no typed form: refused by name (item 3's S4, the sentence rows' deletion, 2026-11-22)
        return unjudged(name, envelope ? "a grid's envelope size: no typed form"
                : "a size compared with no one Integer held as a typed value: no typed form");
    }

    static TypedSide databaseEmpty(String name, TypedSpec arg, boolean wantEmpty,
            List<TypedSpec> letPrefix, SpecCompiler specs, BodyDriver.ExecEnv env,
            @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
        SideRows side = planSide(arg, false, false, letPrefix, specs, env, hook);
        if (side.why() != null) {
            return unjudged(name, side.why());
        }
        var sw = java.util.Objects.requireNonNull(side.side());
        // THE CONDITION THE ASSERT MEANS, isEmpty(c), the product's own (the user, 2026-11-29): an assertEmpty of
        // values lowers it over the list that rides its failure, the side read once; an assertNotEmpty, a side of
        // no type and a graph ask the product's plan of isEmpty(c)
        CanonRider r = side.rider();
        boolean graphSide = sw.shape() == com.legend.plan.ResultShape.GRAPH;
        // (a side the types say is empty -- Nil, an empty literal's kind on its literal channel alone -- its own kind)
        com.legend.compiler.element.type.Type rk = graphSide || r == null || r.tdsWrapped() ? null
                : com.legend.lowering.SideEqualities.emptyKind(r.kinds().isEmpty() ? arg.info().type()
                        : r.kinds().stream().allMatch(com.legend.compiler.element.type.PlatformTypes::isNil)
                        ? r.kinds().get(0) : oneKind(r), sw.plan());
        com.legend.compiler.element.type.Type kind = rk != null ? rk : arg.info().type();
        SideRows empty = wantEmpty && !graphSide && !com.legend.compiler.element.type.PlatformTypes.isNil(kind) ? null
                : planSide(com.legend.compiler.spec.AssertConditions.holdsNothing(arg, specs), false, letPrefix, specs,
                        env, hook);
        if (empty != null && (empty.why() != null || empty.side() == null)) {
            return unjudged(name, "the side's emptiness: " + (empty.why() != null ? empty.why() : "no value"));
        }
        TypedSpec noneOf = com.legend.compiler.spec.AssertConditions.holdsNothing(com.legend.compiler.spec.AssertConditions
                .boundSide(com.legend.compiler.spec.AssertConditions.ACTUAL, kind, true), specs);
        VerdictSql.TypedRow typed = VerdictSql.typedEmpty(
                empty == null ? null : java.util.Objects.requireNonNull(empty.side()).plan(), sw.plan(), kind,
                wantEmpty, graphSide, rk != null, list -> com.legend.planner.SidePlanner.over(noneOf,
                        java.util.Map.of(com.legend.compiler.spec.AssertConditions.ACTUAL, list), env.plan()));
        if (typed != null) {
            // (an assertNotEmpty's failure names no value: the plain family's record reads none)
            return runTyped(name, typed, new com.legend.testexecutionplan.RootLoop.Report(!wantEmpty || rk != null
                    ? Family.EMPTY : graphSide ? Family.EMPTY_GRAPH : Family.EMPTY_TAGGED, wantEmpty, null, null,
                    null, -1), side.on(env));
        }
        // no typed form: refused by name (item 3's S4, the sentence rows' deletion, 2026-11-22)
        return unjudged(name, sw.shape() == com.legend.plan.ResultShape.GRAPH
                ? "a graph with no value column: no typed form"
                : "an emptiness with no typed form (" + (r == null ? "no rider" : r.kinds()) + ")");
    }

    static TypedSide databaseContains(String name, TypedSpec coll, TypedSpec val,
            List<TypedSpec> letPrefix, SpecCompiler specs, BodyDriver.ExecEnv env,
            @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
        return databaseContains(name, coll, val, letPrefix, specs, env, hook, false);
    }

    /** {@code negated}: {@code assertNotContains} (#28): the written membership row with the polarity flipped, its
     *  negated sentence; a side not written is no negated form planned, refused by name. */
    static TypedSide databaseContains(String name, TypedSpec coll, TypedSpec val,
            List<TypedSpec> letPrefix, SpecCompiler specs, BodyDriver.ExecEnv env,
            @com.legend.base.Nullable AssertVerdicts.SpliceHook hook, boolean negated) {
        SPIKE2.set(new Object[] {letPrefix, hook});
        // among Variants (a mixed collection's member too), register S401's refusal, as the host judge's
        if (JudgmentFacts.variantMembership(coll, val)) {
            // a Variant's membership among values of other types: no typed form, refused by name (the audit of
            // c2217801, 2026-11-23: a scalar Variant's membership compared the JSON texts)
            return unjudged(name, "a Variant membership: no typed form");
        }
        if (HostJudge.containsGap(coll, val)) {
            // a membership the host answers by the product's own (HostJudge.containsGap): the database's is the
            // same, so the two judges agree on the verdict and on its record
            return databaseCondition(name, com.legend.compiler.spec.AssertConditions.containsOf(coll, val, specs), !negated,
                    letPrefix, specs, env, hook, com.legend.error.AssertKind.condition(!negated, null));
        }
        SideRows c = planSide(coll, false, letPrefix, specs, env, hook);
        // THE MEMBERSHIP THE ASSERT MEANS, bucket by bucket (the clean equality, 2026-11-29): a collection and a
        // value of one plain type (an enumeration's, a Decimal's at any scale), two exact numbers, two dates of
        // which one is typed the abstract Date, two objects, two containers -- the product's own contains of the
        // two, each side bound once, whatever channel or canon its rider named or declined. Until now the checker
        // read these by members of its own or declined them by name.
        com.legend.compiler.element.type.Type ct = coll.info().type();
        com.legend.compiler.element.type.Type vt = val.info().type();
        if (c.side() == null || c.why() != null && java.util.Objects.requireNonNull(c.rider()).declined() == null) {
            return unjudged(name, c.why() != null ? c.why() : "the collection has no plan");
        }
        SideRows v = planSide(val, false, letPrefix, specs, env, hook);
        if (v.side() == null || v.why() != null && java.util.Objects.requireNonNull(v.rider()).declined() == null) {
            return unjudged(name, "value: " + (v.why() != null ? v.why() : "no plan"));
        }
        if (java.util.Objects.requireNonNull(c.rider()).tdsWrapped()) {
            return unjudged(name, "a membership among a table's rows: no typed form");
        }
        // (a side typed when the query runs -- a mixed list, a value of one: bound as the list over its rows the
        // product's contains reads, the record each value with its kind)
        boolean kinds = typedAtRun(c) || typedAtRun(v);
        // (numbers of which a side is typed Number, each side's kind named by the query's text: bound as the kinds
        // they are held as; two plain types, or two such kinds that can never be equal: no member, both sides still
        // evaluated)
        Boolean oneFamily = com.legend.lowering.EqTagged.numbersOfOneFamily(coll, val);
        boolean twoTypes = Boolean.FALSE.equals(oneFamily) || oneFamily == null && twoTypes(ct, vt, env.ctx());
        com.legend.compiler.element.type.Type ck = oneFamily == null ? null : oneKind(c.rider());
        com.legend.compiler.element.type.Type vk = oneFamily == null ? null
                : oneKind(java.util.Objects.requireNonNull(v.rider()));
        TypedSide meant = theProductsMembership(name, coll, ck != null ? ck : ct, c, val, vk != null ? vk : vt, v,
                negated, specs, env, kinds ? com.legend.testexecutionplan.RootLoop.Family.CONTAINS_TAGGED
                        : com.legend.testexecutionplan.RootLoop.Family.CONTAINS, twoTypes);
        // a side whose value has no type a row can carry: refused by name
        return meant != null ? meant : unjudged(name, "a membership with no typed form ("
                + java.util.Objects.requireNonNull(c.rider()).kinds() + " against "
                + java.util.Objects.requireNonNull(v.rider()).kinds() + ")");
    }

    /** AN ASSERT THAT A COLLECTION HOLDS A VALUE AS THE PRODUCT'S OWN {@code contains} OF THE TWO (step 6B's slice 6;
     *  each bucket as it moves, the clean equality, 2026-11-29): each side bound once, the product's membership over
     *  the two bound sides the verdict, the two sides' values the row's and so the failure's record. Null where a
     *  side's value has no type the row can carry. */
    private static @com.legend.base.Nullable TypedSide theProductsMembership(String name, TypedSpec coll,
            com.legend.compiler.element.type.Type cKind, SideRows c, TypedSpec val,
            com.legend.compiler.element.type.Type vKind, SideRows v, boolean negated, SpecCompiler specs,
            BodyDriver.ExecEnv env, com.legend.testexecutionplan.RootLoop.Family family, boolean twoTypes) {
        // (two types: no element is the value -- "both hold nothing" is false for a value that is there, and reads
        // both sides)
        TypedSpec among = twoTypes ? com.legend.compiler.spec.AssertConditions.sameOnlyWhereBothEmpty(coll, val, specs)
                : com.legend.compiler.spec.AssertConditions.containsOf(coll, val, specs);
        // SPIKE 2: the membership planned whole, as the comparison above
        com.legend.sql.SqlQuery condRows = conditionRows(among, specs, env);
        if (condRows == null) {
            return null;
        }
        com.legend.lowering.SideEqualities.Compared compared = withCondition(
                com.legend.lowering.SideEqualities.boundOnce(
                java.util.Objects.requireNonNull(c.side()).plan(), cKind, atMostOne(coll),
                java.util.Objects.requireNonNull(v.side()).plan(), vKind, atMostOne(val),
                (list, one) -> conditionValue(condRows)), condRows);
        VerdictSql.TypedRow bound = VerdictSql.typed(compared, !negated, true);
        // (a membership's record lists each object whole, as the host judge's does)
        return bound == null ? null : runTyped(name, bound, new com.legend.testexecutionplan.RootLoop.Report(
                family, !negated, JudgmentFacts.sideFacts(coll), JudgmentFacts.sideFacts(val), null, -1), c.on(env));
    }

    /** Whether a planned side's values are typed when the query runs (its plan's column a tag and its kinds' slots). */
    private static boolean typedAtRun(SideRows side) {
        return side.side() != null && !side.side().plan().outputs().isEmpty()
                && side.side().plan().outputs().get(0).type() instanceof com.legend.sql.SqlType.Tagged;
    }

    /** {@code assertTdsEquivalent} in database mode (bucket 5): both grids
     * planned, the column names checked statically (the schemas), the cells
     * aligned by position in one statement with the numeric / temporal
     * tolerances (VerdictSql.typedTdsEquivalent). */
    static TypedSide databaseTdsEquivalent(String name, List<TypedSpec> targs,
            List<TypedSpec> letPrefix, SpecCompiler specs, BodyDriver.ExecEnv env,
            @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
        SideRows one = planSide(targs.get(0), true, letPrefix, specs, env, hook);
        SideRows two = planSide(targs.get(1), false, letPrefix, specs, env, hook);
        if (one.why() != null || two.why() != null) {
            return unjudged(name, "tdsEquivalent side: " + (one.why() != null ? one.why() : two.why()));
        }
        var r1 = java.util.Objects.requireNonNull(one.rider());
        var r2 = java.util.Objects.requireNonNull(two.rider());
        var w1 = java.util.Objects.requireNonNull(one.side());
        var w2 = java.util.Objects.requireNonNull(two.side());
        // (each column by the kind its plan's output decides where its declaration leaves it open)
        var s1 = AssertVerdicts.effectiveSchema(w1);
        var s2 = AssertVerdicts.effectiveSchema(w2);
        if (!r1.tdsWrapped() || !r2.tdsWrapped() || s1 == null || s2 == null) {
            return unjudged(name, "tdsEquivalent: a side is not a grid");
        }
        SideRows delta = planSide(targs.get(2), false, letPrefix, specs, env, hook);
        SideRows timeDelta = planSide(targs.size() == 4 ? targs.get(3)
                : com.legend.compiler.spec.AssertConditions.zeroLiteral(), false, letPrefix, specs, env, hook);
        com.legend.compiler.element.type.Type dk = numberKind(delta);
        com.legend.compiler.element.type.Type tk = numberKind(timeDelta);
        if (delta.why() != null || timeDelta.why() != null || dk == null || tk == null) {
            return unjudged(name, "tdsEquivalent delta: " + (delta.why() != null ? delta.why()
                    : timeDelta.why() != null ? timeDelta.why() : "a tolerance that is no one number"));
        }
        // THE CONDITION EACH COLUMN MEANS (legend-pure's own definition; the user, 2026-11-29): two numbers within
        // the tolerance, two dates within the seconds, any other two the same -- the product's, lowered over the
        // two cells; the verdict joins the rows by position, and each table's rows ride a failure for the record
        var typed = VerdictSql.typedTdsEquivalent(w1.plan(), s1, w2.plan(), s2,
                java.util.Objects.requireNonNull(delta.side()).plan(),
                java.util.Objects.requireNonNull(timeDelta.side()).plan(),
                (ek, ak, bound) -> com.legend.planner.SidePlanner.over(com.legend.compiler.spec.AssertConditions
                        .cellsAlike(ek, ak, dk, tk, twoTypes(ek, ak, env.ctx()), specs), bound, env.plan()));
        return typed == null ? unjudged(name, "tdsEquivalent: a grid whose plan names no cells") : runTyped(name,
                typed, new com.legend.testexecutionplan.RootLoop.Report(
                com.legend.testexecutionplan.RootLoop.Family.TDS_EQUIVALENT, true, null, null, null, -1),
                env.withTarget(w1.storeFree() ? w2.target() : w1.target()));
    }

    /** {@code failure}: the failure's record the assert fixes (an {@code assert}'s, an element pair's
     *  {@code assertIs}), the host's. */
    static TypedSide databaseCondition(String name, TypedSpec cond, boolean wantTrue,
            List<TypedSpec> letPrefix, SpecCompiler specs, BodyDriver.ExecEnv env,
            @com.legend.base.Nullable AssertVerdicts.SpliceHook hook, com.legend.error.ErrorRecord failure) {
        // (the forAll-contains idiom is a condition like any other: the product's own forAll and contains answer it.
        // Until 2026-11-29 it had a fold of the checker's own here, with its own comparison of two values)
        SideRows side = planSide(cond, false, letPrefix, specs, env, hook);
        if (side.why() != null) {
            return unjudged(name, side.why());
        }
        CanonRider cr = side.rider();
        if (cr != null && oneKind(cr) == com.legend.compiler.element.type.Type.Primitive.BOOLEAN && side.side() != null) {
            // TYPED (item 3's S4): the condition's one Boolean, its failure the record fixed here
            VerdictSql.TypedRow typed = VerdictSql.typedCondition(
                    side.side().plan(), wantTrue);
            if (typed != null) {
                return runTyped(name, typed, new com.legend.testexecutionplan.RootLoop.Report(
                        com.legend.testexecutionplan.RootLoop.Family.CONDITION, wantTrue, null, null, failure, -1),
                        side.on(env));
            }
        }
        // no typed form: refused by name (item 3's S4, the sentence rows' deletion, 2026-11-22)
        return unjudged(name, "a condition with no typed form (" + (cr == null ? "no rider" : cr.kinds()) + ")");
    }

    static TypedSide databaseTolerance(String name, List<TypedSpec> args,
            List<TypedSpec> letPrefix, SpecCompiler specs, BodyDriver.ExecEnv env,
            @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
        SideRows e = planSide(args.get(0), false, letPrefix, specs, env, hook);
        SideRows a = planSide(args.get(1), false, letPrefix, specs, env, hook);
        SideRows t = planSide(args.get(2), false, letPrefix, specs, env, hook);
        String why = e.why() != null ? e.why() : a.why() != null ? a.why() : t.why();
        if (why != null) {
            return unjudged(name, why);
        }
        com.legend.compiler.element.type.Type ek = numberKind(e);
        com.legend.compiler.element.type.Type ak = numberKind(a);
        com.legend.compiler.element.type.Type tk = numberKind(t);
        if (ek != null && ak != null && tk != null) {
            // THE CONDITION THE ASSERT MEANS, abs($e - $a) - abs($t) <= 0 (the user, 2026-11-29): of declared functions
            // and lowered by the product over the three sides, each read once; a side that holds no value fails
            TypedSpec within = com.legend.compiler.spec.AssertConditions.withinTolerance(ek, ak, tk, specs);
            VerdictSql.TypedRow typed = VerdictSql.typedOverValues(List.of(
                    new VerdictSql.ValueSide(com.legend.compiler.spec.AssertConditions.EXPECTED,
                            VerdictSql.TYPED_EXPECTED,
                            java.util.Objects.requireNonNull(e.side()).plan(), ek),
                    new VerdictSql.ValueSide(com.legend.compiler.spec.AssertConditions.ACTUAL,
                            VerdictSql.TYPED_ACTUAL,
                            java.util.Objects.requireNonNull(a.side()).plan(), ak),
                    new VerdictSql.ValueSide(com.legend.compiler.spec.AssertConditions.TOLERANCE,
                            "__t", java.util.Objects.requireNonNull(t.side()).plan(), tk)),
                    bound -> VerdictSql.falseWhereNoValue(
                            com.legend.planner.SidePlanner.over(within, bound, env.plan())));
            if (typed != null) {
                return runTyped(name, typed, new com.legend.testexecutionplan.RootLoop.Report(
                        com.legend.testexecutionplan.RootLoop.Family.TOLERANCE, true, null, null, null, -1), a.on(env));
            }
        }
        // no typed form: refused by name (item 3's S4, the sentence rows' deletion, 2026-11-22)
        return unjudged(name, "a tolerance over sides that are no one number each");
    }

    /** A side the pipeline ANSWERED as a host constant (a TDG seed string, a
     * rendered DDL text, a folded literal): bound as a VALUES relation and
     * canon-wrapped like any side, so the database still compares
     * (database-ADJUDICATED). Null = no literal spelling for the value's
     * kind (the caller reports it unjudged by kind). */
    static BodyDriver.@com.legend.base.Nullable WrappedSide constantSide(
            @com.legend.base.Nullable TypedSide answered, TypedSpec spec,
            CanonRider rider, boolean canonicalOrder,
            BodyDriver.ExecEnv env, BodyDriver.ExecEnv on) {
        if (answered == null) {
            return null;
        }
        List<Object> values = com.legend.testexecutionplan.Verdicts.decodeSideValues(answered);
        com.legend.sql.SqlQuery plan = VerdictSql.constantPlan(values);
        if (plan == null) {
            return null;
        }
        var w = CanonWrapSql.wrapWithCanon(plan, spec.info(),
                canonicalOrder, com.legend.compiler.element.EqualityKeys
                        .resolve(env.ctx(), spec.info().type()),
                true, CanonWrapSql.nameValued(
                        spec.info().type(), env.ctx()::tracksClassifier),
                rider.enumFrame());
        if (w.declineReason() != null) {
            rider.decline(w.declineReason());
            return new BodyDriver.WrappedSide(plan, spec.info(),
                    com.legend.plan.ResultShape.COLLECTION, on.target(), true);
        }
        rider.wrap(w.kinds(), w.many(), w.literalIndex());
        return new BodyDriver.WrappedSide(w.plan(), spec.info(),
                com.legend.plan.ResultShape.COLLECTION, on.target(), true);
    }

    static String describe(@com.legend.base.Nullable TypedSide r) {
        return r == null ? "no plan" : r.getClass().getSimpleName();
    }


    // ── leg 3.1c: the one-line families in database mode. Each side is
    // planned like an equality side (planSide); the predicate statement
    // returns the same verdict row; unjudged fails by name.

    /** A planned side for the predicate forms, or a reason it could not be. */
    public record SideRows(BodyDriver.@com.legend.base.Nullable WrappedSide side,
            @com.legend.base.Nullable CanonRider rider,
            @com.legend.base.Nullable String why) {
        /** The environment a statement over this side runs in: the side's own
         * session when it reads a store, the body's otherwise. */
        BodyDriver.ExecEnv on(BodyDriver.ExecEnv env) {
            return side != null && !side.storeFree() ? env.withTarget(side.target()) : env;
        }
    }

    /** A verdict decided at planning (a static decision: a statically identified {@code is} pair, the static kind
     *  gate, a grid's columns, a rendered header), planned as a step of the open root that the census counts at its
     *  turn (J39, 2026-11-18, the orchestrator's ruling (b): until then counted here, as it was planned). The database
     *  judge plans under its body's verdict batch, always. */
    static void staticallyDecided(BodyDriver.ExecEnv env) {
        java.util.Objects.requireNonNull(env.verdictBatch(), "a static verdict planned with no verdict batch").judged();
    }

    /** The database arm, chosen once per adjudication by the router. */
    static final VerdictArm ARM = new VerdictArm() {
        @Override public void staticallyDecided(BodyDriver.ExecEnv env) {
            DatabaseJudge.staticallyDecided(env);
        }
        @Override public TypedSide jsonStringsEqual(String name, List<TypedSpec> args, List<TypedSpec> letPrefix, SpecCompiler specs, BodyDriver.ExecEnv env,
                @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
            return DatabaseJudge.jsonStringsEqual(name, args, letPrefix, specs, env, hook);
        }
        @Override public TypedSide equals(String name, boolean wantEqual, List<TypedSpec> args, boolean gridPair, List<TypedSpec> letPrefix, SpecCompiler specs, BodyDriver.ExecEnv env,
                @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
            // 3.1b: grid sides route too (the statement frames the
            // peer by the grid's width; a grid PAIR is unjudged there)
            return databaseVerdict(name, wantEqual, args.get(0), args.get(1),
                    letPrefix, specs, env, hook, false, false);
        }
        @Override public TypedSide gridPair(String name, boolean wantEqual, List<TypedSpec> args, boolean sorted, List<TypedSpec> letPrefix, SpecCompiler specs, BodyDriver.ExecEnv env,
                @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
            // the two planned grids' row canons against each other (VerdictSql.gridPair: the cells walked for the
            // declared-Float leniency where the schemas agree), a row multiset unless the actual side is sorted --
            // the grid owner's own rule (TdsCompare.grids), in the statement (the test-is-the-product plan's M10c
            // item 2)
            return databaseVerdict(name, wantEqual, args.get(0), args.get(1), letPrefix, specs, env, hook, !sorted,
                    false, true);
        }
        @Override public TypedSide quantified(String fqn, TypedSpec predMap, boolean wantTrue,
                com.legend.error.ErrorRecord failure, List<TypedSpec> letPrefix, SpecCompiler specs,
                BodyDriver.ExecEnv env, @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
            // task #14 leg 2 (2026-09-21): the predicate vector is planned and the
            // database returns the one verdict row — no element true/false is read
            // in Java
            SideRows vector = planSide(predMap, false, letPrefix, specs, env, hook);
            if (vector.why() != null) {
                return unjudged(fqn, vector.why());
            }
            CanonRider vr = vector.rider();
            if (vr != null && oneKind(vr) == com.legend.compiler.element.type.Type.Primitive.BOOLEAN
                    && vector.side() != null) {
                // TYPED (item 3's S4): the vector's Booleans, its record the one fixed at planning
                VerdictSql.TypedRow typed = VerdictSql.typedAllOf(
                        vector.side().plan(), wantTrue);
                if (typed != null) {
                    return runTyped(fqn, typed, new com.legend.testexecutionplan.RootLoop.Report(
                            com.legend.testexecutionplan.RootLoop.Family.CONDITION, wantTrue, null, null, failure, -1),
                            vector.on(env));
                }
            }
            // no typed form: refused by name (item 3's S4, the sentence rows' deletion, 2026-11-22)
            return unjudged(fqn, "a quantifier over values that are no Booleans: no typed form");
        }
        @Override public @com.legend.base.Nullable TypedSide quantifiedVector(String fqn, TypedSpec predMap, TypedSpec source,
                com.legend.compiler.spec.typed.TypedLambda lam, TypedSpec root, List<TypedSpec> letPrefix,
                SpecCompiler specs, BodyDriver.ExecEnv env, @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
            com.legend.builtin.NativeFn.Verdict family = com.legend.builtin.NativeFn.Verdict
                    .of(com.legend.compiler.spec.typed.Calls.calleeIdOf(root)).orElse(null);
            if (family == com.legend.builtin.NativeFn.Verdict.ASSERT_EQUALS) {
                // an equality is judged element by element, by the judge's own spelling of the operands' kinds: the
                // unroll over a literal source, the per-element form over any other (step 5, 2026-11-04) -- never the
                // database's SQL equal over a predicate vector, which compares across kinds and drops a Decimal's scale
                return null;
            }
            if (family == com.legend.builtin.NativeFn.Verdict.ASSERT_EQ_WITHIN_TOLERANCE
                    && com.legend.compiler.spec.AssertConditions.unrollElements(source, letPrefix, env.ctx()) != null) {
                // a literal source (2026-11-04, the core program: every assert on its own merit): each element's assert
                // judged as itself -- the spelled tokens rearranged, nothing computed -- each a row of the segment's
                // statement, the first failing element's message upstream's own, as the host's row read words it
                return null;
            }
            SideRows vector = planSide(predMap, false, letPrefix, specs, env, hook);
            if (vector.why() != null) {
                return unjudged(fqn, vector.why());   // the contract held and the plan declined: loud, as the vector form is
            }
            // the vector contract's assert/assertFalse: the host's words (HostJudge.quantifiedRows), the call's literal
            // message or the run's words of a condition's failure; another family's rows keep the count's frame
            boolean assertFamily = family == com.legend.builtin.NativeFn.Verdict.ASSERT
                    || family == com.legend.builtin.NativeFn.Verdict.ASSERT_FALSE;
            CanonRider vr = vector.rider();
            if (assertFamily && vr != null && oneKind(vr) == com.legend.compiler.element.type.Type.Primitive.BOOLEAN
                    && vector.side() != null) {
                // TYPED (item 3's S4): the vector already carries the polarity; its record the host's vector judgment's
                VerdictSql.TypedRow typed = VerdictSql.typedAllOf(
                        vector.side().plan(), true);
                if (typed != null) {
                    return runTyped(fqn, typed, new com.legend.testexecutionplan.RootLoop.Report(
                            com.legend.testexecutionplan.RootLoop.Family.CONDITION, true, null, null,
                            com.legend.error.AssertKind.condition(family == com.legend.builtin.NativeFn.Verdict.ASSERT,
                                    com.legend.compiler.spec.AssertConditions.callerMessage(root)), -1), vector.on(env));
                }
            }
            // no typed form: refused by name (item 3's S4, the sentence rows' deletion, 2026-11-22)
            return unjudged(fqn, "a quantified " + (assertFamily ? "condition" : "family") + " over a vector with no"
                    + " typed form");
        }
        @Override public TypedSide sameElements(String name, List<TypedSpec> args, boolean gridPair, List<TypedSpec> letPrefix, SpecCompiler specs, BodyDriver.ExecEnv env,
                @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
            return databaseVerdict(name, true, args.get(0), args.get(1),
                    letPrefix, specs, env, hook, true, true);
        }
        @Override public TypedSide perElement(String name, TypedSpec pairs,
                com.legend.compiler.element.type.ExprType expected, com.legend.compiler.element.type.ExprType actual,
                List<TypedSpec> letPrefix, SpecCompiler specs, BodyDriver.ExecEnv env,
                @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
            // the operand pairs planned as any side the database computes (no canon over the pair itself: each
            // operand is spelled by its own kind inside the verdict); one statement, the first failing element's words
            SideRows vector = planSide(com.legend.compiler.spec.AssertConditions.judgedPairs(
                    (com.legend.compiler.spec.typed.TypedMap) pairs, twoTypes(expected.type(), actual.type(),
                            env.ctx()), specs), false, false, letPrefix, specs, env, hook);
            if (vector.side() == null) {
                return unjudged(name, java.util.Objects.requireNonNull(vector.why()));
            }
            com.legend.compiler.element.type.Type ek = expected.type();
            com.legend.compiler.element.type.Type ak = actual.type();
            if (com.legend.lowering.SideEqualities.typedClass(ek) instanceof com.legend.compiler.element.type.Type.Primitive pe && com.legend.lowering.SideEqualities.typedClass(ak) instanceof com.legend.compiler.element.type.Type.Primitive pa) {
                // TYPED (item 3's S4): each element's two operands as their kinds type them, the first failing one's
                // index and operands riding the failure; its record the host's row arm's
                VerdictSql.TypedRow typed = VerdictSql.typedPerElement(
                        vector.side().plan(), pe, pa);
                if (typed != null) {
                    return runTyped(name, typed, new com.legend.testexecutionplan.RootLoop.Report(
                            com.legend.testexecutionplan.RootLoop.Family.PER_ELEMENT, true, null, null, null, -1),
                            vector.on(env));
                }
            }
            // no typed form: refused by name (item 3's S4, the sentence rows' deletion, 2026-11-22)
            return unjudged(name, "per-element: kinds with no typed form (" + ek.typeName() + " vs " + ak.typeName()
                    + ")");
        }
        @Override public TypedSide is(String name, List<TypedSpec> args, List<TypedSpec> letPrefix, SpecCompiler specs, BodyDriver.ExecEnv env,
                @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
            KindClass ki = AssertVerdicts.kindKey(args.get(0), letPrefix, env);
            KindClass kj = AssertVerdicts.kindKey(args.get(1), letPrefix, env);
            if (ki instanceof KindClass.Enum && kj instanceof KindClass.Enum) {
                // an enum's identity IS its value: the equality statement
                // (Enumeration.NAME on both sides — bucket 1)
                return databaseVerdict(name, true, args.get(0), args.get(1),
                        letPrefix, specs, env, hook, false, false);
            }
            if (AssertVerdicts.elementTyped(args.get(0), specs) && AssertVerdicts.elementTyped(args.get(1), specs)) {
                TypedSpec cond = com.legend.resolver.ChainNormalizer.identityCondition(
                        specs.ctx(), args.get(0), args.get(1));
                return databaseCondition(name, cond, true, letPrefix, specs, env, hook,
                        com.legend.error.AssertKind.SAME_INSTANCE.record());
            }
            return unjudged(name, "is: neither an enum pair nor a tracked element pair");
        }
        @Override public TypedSide instanceOf(String name, List<TypedSpec> args, List<TypedSpec> letPrefix, SpecCompiler specs, BodyDriver.ExecEnv env,
                @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
            // bucket 5: the model's subtype relation IS instanceOf —
            // minted as the native call, judged as a condition
            TypedSpec cond = com.legend.compiler.spec.AssertConditions
                    .instanceOfCondition(args.get(0), args.get(1), specs);
            if (cond == null) {
                return unjudged(name, "instanceOf: no two-argument native in the catalog");
            }
            String type = AssertVerdicts.typeRefName(args.get(1));
            com.legend.compiler.element.type.Type vk = args.get(0).info().type();
            if (cond instanceof com.legend.compiler.spec.typed.TypedCBoolean decided && type != null
                    && (vk instanceof com.legend.compiler.element.type.Type.Primitive
                    || com.legend.compiler.element.EqualityKeys.fqnOf(vk) != null)) {
                // the value's static type decided it: the value read for upstream's message, the host's words
                SideRows side = planSide(args.get(0), false, letPrefix, specs, env, hook);
                if (side.why() != null) {
                    return unjudged(name, side.why());
                }
                // TYPED (item 3's S4): the decided verdict, the value (a primitive, or an instance carried as a
                // struct) and the type's name riding its failure, the record the host's (AssertRecords.notInstanceOf:
                // the type named by its name alone)
                var typed = VerdictSql.typedInstanceOf(java.util.Objects.requireNonNull(side.side())
                        .plan(), vk, decided.value(), type);
                return typed == null ? unjudged(name, "instanceOf: a value with no typed column") : runTyped(name, typed,
                        new com.legend.testexecutionplan.RootLoop.Report(com.legend.testexecutionplan.RootLoop.Family
                                .INSTANCE_OF, true, null, null, null, -1), side.on(env));
            }
            // TYPED (item 3's S4, the last families): the database's answer to the native (a value whose kind the
            // database decides), the value and the type's name riding its failure, as the decided form's record
            SideRows cs = planSide(cond, false, letPrefix, specs, env, hook);
            SideRows vs = type == null || cs.why() != null ? cs : planSide(args.get(0), false, letPrefix, specs, env, hook);
            BodyDriver.WrappedSide cw = cs.side();
            BodyDriver.WrappedSide vw = vs.side();
            if (type == null || cw == null || vw == null) {
                return unjudged(name, "instanceOf: " + (type == null ? "a type that is no literal reference"
                        : cs.why() != null ? cs.why() : String.valueOf(vs.why())));
            }
            var held = VerdictSql.typedInstanceOfHeld(cw.plan(), vw.plan(), vk, type);
            return held == null ? unjudged(name, "instanceOf: a value with no typed reading") : runTyped(name, held,
                    new com.legend.testexecutionplan.RootLoop.Report(vw.plan().outputs().get(0).type()
                            instanceof com.legend.sql.SqlType.Tagged
                            ? com.legend.testexecutionplan.RootLoop.Family.INSTANCE_OF_TAGGED
                            : com.legend.testexecutionplan.RootLoop.Family.INSTANCE_OF, true, null, null, null, -1),
                    cs.on(env));
        }
        @Override public TypedSide eq(String name, List<TypedSpec> args, List<TypedSpec> letPrefix, SpecCompiler specs, BodyDriver.ExecEnv env,
                @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
            // task #14 leg 2 (2026-09-21): eq over PRIMITIVES is equals — the database
            // verdict decides; a class-instance pair keeps the host's LOUD identity wall. One side a primitive: the
            // kind and the value, the database's kind-faithful canon decides (2026-11-03, the static gate's own rule)
            if (!(AssertVerdicts.classKind(args.get(0)) && AssertVerdicts.classKind(args.get(1)))) {
                return databaseVerdict(name, true, args.get(0), args.get(1),
                        letPrefix, specs, env, hook, false, false);
            }
            if (collectionKind(args.get(0)) || collectionKind(args.get(1))) {
                // a Map's or a List's eq is its identity, which no carrier holds: refused by name, the host's words
                // (PureAsserts.eqHolds; the audit of 2026-11-22, M6: a Map's eq passed here by its values)
                throw new com.legend.error.NotImplementedException("assertEq over non-primitive values: eq is INSTANCE"
                        + " identity, which is not observable on a value wire (assertEquals is the structural compare)");
            }
            if (AssertVerdicts.keylessInstances(args.get(0), args.get(1), env.ctx())) {
                // two keyless instances: identity, the database's identity canon (each construction's __id)
                return databaseVerdict(name, true, args.get(0), args.get(1),
                        letPrefix, specs, env, hook, false, false);
            }
            // no host fallback (the deep audit, 2026-11-05): a keyed pair has no identity form in SQL
            return unjudged(name, "assertEq over keyed class instances: the database judge has no form for their identity");
        }
        @Override public @com.legend.base.Nullable TypedSide tdsEquivalent(String name, List<TypedSpec> targs, List<TypedSpec> letPrefix, SpecCompiler specs, BodyDriver.ExecEnv env,
                @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
            return databaseTdsEquivalent(name, targs, letPrefix, specs, env, hook);
        }
        @Override public TypedSide size(String name, List<TypedSpec> args, List<TypedSpec> letPrefix, SpecCompiler specs, BodyDriver.ExecEnv env,
                @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
            return databaseSize(name, args, letPrefix, specs, env, hook, false);
        }
        @Override public TypedSide contains(String name, List<TypedSpec> args, List<TypedSpec> letPrefix, SpecCompiler specs, BodyDriver.ExecEnv env,
                @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
            return databaseContains(name, args.get(0), args.get(1), letPrefix, specs, env, hook);
        }
        @Override public TypedSide tolerance(String name, List<TypedSpec> args, List<TypedSpec> letPrefix, SpecCompiler specs, BodyDriver.ExecEnv env,
                @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
            return databaseTolerance(name, args, letPrefix, specs, env, hook);
        }
        @Override public TypedSide condition(String name, TypedSpec cond, boolean wantTrue, List<TypedSpec> letPrefix, SpecCompiler specs, BodyDriver.ExecEnv env,
                @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
            // the host's words (com.legend.testexec.HostJudgments.conditionOf): the catalog's, until S4 carries the record
            return databaseCondition(name, cond, wantTrue, letPrefix, specs, env, hook,
                    com.legend.error.AssertKind.condition(wantTrue, null));
        }
        @Override public TypedSide empty(String name, TypedSpec arg, boolean wantEmpty, List<TypedSpec> letPrefix, SpecCompiler specs, BodyDriver.ExecEnv env,
                @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
            return databaseEmpty(name, arg, wantEmpty, letPrefix, specs, env, hook);
        }
    };

    /** {@code assertJsonStringsEqual(golden, actual)}: the document the database built against
     * the golden's canonical text (compact, keys sorted on both sides), the engine's root
     * {@code [x] ≡ x} applied to the golden at compile time when the query root is
     * many-valued; an unsorted many-valued root is a MULTISET of root objects. */
    static TypedSide jsonStringsEqual(String name, List<TypedSpec> args,
            List<TypedSpec> letPrefix, SpecCompiler specs, BodyDriver.ExecEnv env,
            @com.legend.base.Nullable AssertVerdicts.SpliceHook hook) {
        // bucket 3: the document the database built against the
        // golden's CANONICAL text — compact, keys sorted on both
        // sides (the verdict plan's objects through JsonKeyOrder),
        // the engine's root [x] ≡ x applied to the golden at
        // compile time when the query root is many-valued; bytes
        // decide. Measured first (2026-09-19): 81 byte-equal as
        // built, 69 key order, 15 root envelope, 9 whitespace, 1
        // root order (unsorted chain — the collections leg).
        // the golden, through its let and the pretty-print natives
        // (identity up to whitespace), to the literal chain
        String goldenText = com.legend.compiler.spec.AssertConditions
                .stringToken(AssertVerdicts.chaseLets(
                        com.legend.compiler.spec.AssertConditions.throughJsonPrettyPrint(
                                AssertVerdicts.chaseLets(args.get(0), letPrefix)), letPrefix));
        if (goldenText == null) {
            return unjudged(name, "json golden is not one literal (a join of literals is the database's: not planned)");
        }
        // the golden read as strict JSON, as the host judge reads it too (json-simple, legend-engine's grammar, went
        // from every route with B3 step 2, 2026-11-24, register S144; the two-form kind's planning read had left with A4
        // of the compatibility program, 2026-11-19: the database judge plans for the product alone)
        Object goldenRead;
        try {
            goldenRead = JudgeJson.STRICT.read(goldenText);
        } catch (IllegalStateException malformed) {
            // the host judge's words for the same golden (com.legend.testexec.HostJudgments.jsonOf): a golden the rules refuse fails the test
            throw new IllegalStateException("golden JSON does not parse: " + malformed.getMessage(), malformed);
        }
        TypedSpec actualJson = com.legend.compiler.spec.AssertConditions
                .throughJsonPrettyPrint(AssertVerdicts.chaseLets(args.get(1), letPrefix));
        // TYPED (item 3's S4, the last families): the document built with its keys sorted against the golden's canonical
        // text (the user's ruling, 2026-11-03: no [x] for x -- a document serialized otherwise than the engine
        // serializes it is the serializer's to fix); a root the query does not order is a MULTISET of root objects, the
        // golden's root elements against the document's, under the host's own test (HostJudgments.jsonOf: the actual's
        // OrderView INCIDENTAL), the document as its plan writes it riding the failure
        // a literal actual is read and canonicalized at planning as the golden is (a constant folded; the audit of
        // 946d16f2: its keys were compared in their written order); a computed one the database builds keys sorted
        TypedSpec writtenActual = actualJson;
        String actualText = com.legend.compiler.spec.AssertConditions.stringToken(actualJson);
        if (actualText != null) {
            // (an actual that does not parse raises at planning, as a golden that does not parse does -- before the
            // body's earlier asserts, where the host raises at the assert's own turn: the audit of 3f2fe452, recorded)
            actualJson = com.legend.compiler.spec.AssertConditions.canonicalJsonGolden(JudgeJson.STRICT.read(actualText));
        }
        SideRows ja = planSide(actualJson, false, false, true, letPrefix, specs, env, hook);
        SideRows jw = planSide(writtenActual, false, false, false, letPrefix, specs, env, hook);
        SideRows je = planSide(com.legend.compiler.spec.AssertConditions.canonicalJsonGolden(goldenRead), true, false,
                false, letPrefix, specs, env, hook);
        boolean unordered = com.legend.compiler.spec.OrderView.of(args.get(1), letPrefix)
                == com.legend.compiler.spec.OrderView.INCIDENTAL;
        TypedSpec elements = unordered ? com.legend.compiler.spec.AssertConditions.jsonRootElements(goldenRead) : null;
        SideRows jr = elements == null ? null : planSide(elements, true, false, false, letPrefix, specs, env, hook);
        BodyDriver.WrappedSide a = ja.side();
        BodyDriver.WrappedSide w = jw.side();
        BodyDriver.WrappedSide e = je.side();
        if (a == null || w == null || e == null) {
            return unjudged(name, "json side: " + (je.why() != null ? je.why() : ja.why() != null ? ja.why() : jw.why()));
        }
        BodyDriver.WrappedSide r = jr == null ? null : jr.side();
        // THE COMPARISON IS THE PRODUCT'S (the user, 2026-11-29): the two canonical texts by its == of two Strings;
        // an unordered root's elements by its hasSameElements of two lists of Strings. An ordered root, or a golden
        // that is no array: the canonical documents compared whole
        TypedSpec eNode = com.legend.compiler.spec.AssertConditions.boundSide(
                com.legend.compiler.spec.AssertConditions.EXPECTED,
                com.legend.compiler.element.type.Type.Primitive.STRING, r != null);
        TypedSpec aNode = com.legend.compiler.spec.AssertConditions.boundSide(
                com.legend.compiler.spec.AssertConditions.ACTUAL,
                com.legend.compiler.element.type.Type.Primitive.STRING, r != null);
        TypedSpec same = r != null ? com.legend.compiler.spec.AssertConditions.sameElements(eNode, aNode, specs)
                : com.legend.compiler.spec.AssertConditions.sameSides(eNode, aNode, specs);
        VerdictSql.TypedRow typed = VerdictSql.typedJson(e.plan(), a.plan(),
                w.plan(), goldenText, r == null ? null : r.plan(),
                // SPIKE 6 (2026-12-06, scratch): the two canonical texts compared by the instruction the product's ==
                // of two Strings (hasSameElements of two lists of them) lowers to, written over the two columns --
                // the canonical texts are made in SQL by the sides' planner, with no Pure expression to plan whole;
                // nothing is bound to the lowering (Lowerer.overSides). The checker writes the instruction itself here
                (es, as) -> r != null ? new com.legend.sql.SqlExpr.Call(com.legend.sql.SqlFn.SAME_IN_ANY_ORDER,
                        List.of(es.value(), as.value(), new com.legend.sql.SqlExpr.ScalarSubquery(es.rows()),
                                new com.legend.sql.SqlExpr.ScalarSubquery(as.rows())))
                        : com.legend.sql.SqlExpr.Call.of(com.legend.sql.SqlFn.EQUAL, es.value(), as.value()));
        // (a dialect that cannot place the root's element rows refuses the body by name where it renders the row: no
        // whole-document comparison stands in for the multiset, the audit of 946d16f2)
        if (typed == null) {
            return unjudged(name, "json: a side with no typed value column");
        }
        com.legend.testexecutionplan.VerdictCensus.sqlRoute(name, "json-typed");
        return runTyped(name, typed, new com.legend.testexecutionplan.RootLoop.Report(unordered
                ? com.legend.testexecutionplan.RootLoop.Family.JSON_UNORDERED_ROOT
                : com.legend.testexecutionplan.RootLoop.Family.JSON, true, null, null, null, -1), ja.on(env));
    }
}
