// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec;

import com.legend.builtin.NativeFn;
import com.legend.compiler.spec.typed.Calls;
import com.legend.compiler.spec.typed.TypedCollection;
import com.legend.compiler.spec.typed.TypedLambda;
import com.legend.compiler.spec.typed.TypedLet;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;

import java.util.ArrayList;
import java.util.List;

/**
 * AN ORDER-DEPENDENT COMPARISON OF A RESULT WITH NO DEFINED ORDER (B3 step 4; the user, 2026-11-24: "my ideal state for
 * product is that we don't let platform devs or users write tests that do not have a sort ... But we still need
 * multi-set compare for backwards compatibility"). {@code assertEquals} and {@code assertNotEquals} compare in order; a
 * side whose order the program does not define ({@link OrderView#INCIDENTAL}: a store read or a frame read with no sort,
 * or past a grouping, a join, a union) arrives in whatever order the database chose, so the verdict would be the
 * database's luck. Lite's planner refuses it, naming the two fixes: a sort, or {@code assertSameElements} when the order
 * does not matter. Upstream's such asserts (its judge compared them as multisets) are rewritten to the explicit
 * order-free assert by the compatibility edge's test-body door before planning ({@code compat.UpstreamTestBodies}), from
 * the same walk's answer ({@link #found}: the order-dependent asserts, as data), so the door rewrites exactly what the
 * planner would refuse. (Until 2026-12-07 the walk took a callback, {@code AtAssert}, the product's refusal or the
 * door's rewrite; deleted by the one-seam goal's deletes build: the walk answers data, the product refuses, the door
 * rewrites.)
 *
 * <p>The walk's scope (step 4's review, M3, 2026-11-24): inside a lambda its parameters are values the walk cannot see
 * (never a frame read) and its own lets are read in order; an {@code assertError}'s lambda is not walked (its asserts are
 * the thing that must fail). An assert inside a helper the body calls is refused where the judges inline it
 * ({@code testplan.BodyDriver.helperAssertRoot}); the door does not reach it (none in the corpus or PCT, measured
 * 2026-11-24).
 *
 * <p>A single value picked from unordered rows ({@code at(n)}, {@code first()}, {@code head()}, {@code last()}; ruling 5
 * of 2026-12-05, S131 amended by the user, "Yes amend s131 and widen lite refusal") is refused too, in a test body
 * ({@link #refusePositionReads}): which row stands at a place is the database's choice. A product query is not
 * refused. The compatibility door makes upstream's such reads order-free where an exact form says the same
 * ({@code compat.UpstreamTestBodies.positionsOrderFree}) and leaves the rest to this refusal.
 */
public final class OrderedAsserts {

    private OrderedAsserts() {
    }

    /** An order-dependent assert the walk found: the call, its verdict, its side (0 expected, 1 actual) whose rows have
     *  no defined order, and the statements before it it is read with. */
    public record Found(TypedNativeCall call, NativeFn.Verdict fn, int side, List<TypedSpec> lets) {
        public Found {
            lets = List.copyOf(lets);
        }
    }

    /** Refuses an order-dependent {@code assertEquals} or {@code assertNotEquals} anywhere in {@code body}'s statements,
     *  each read with the statements before it as its lets. */
    public static void refuse(List<? extends TypedSpec> body) {
        List<TypedSpec> lets = new ArrayList<>();
        for (TypedSpec statement : body) {
            refuseChosen(statement, lets);
            for (Found f : found(statement, lets)) {
                refused(f);
            }
            refusePositionReads(statement, lets);
            lets.add(statement);
        }
    }

    /** Refuses an {@code assertEquals} or {@code assertNotEquals} anywhere in {@code n} one of whose sides holds more
     *  than one value and is the database's choice ({@link OrderView#chosenByTheDatabase}: which rows a limit with no
     *  sort keeps, or a group's values joined or gathered with no order), {@code lets} the statements before it; as
     *  {@link #found} walks. Its fix is a sort alone: no comparison in any order judges which rows came back. */
    public static void refuseChosen(TypedSpec n, List<TypedSpec> lets) {
        if (n instanceof TypedNativeCall call) {
            if (NativeFn.ContextOwner.of(Calls.calleeIdOf(n)).orElse(null) == NativeFn.ContextOwner.ASSERT_ERROR) {
                return;
            }
            NativeFn.Verdict fn = NativeFn.Verdict.of(Calls.calleeIdOf(n)).orElse(null);
            if ((fn == NativeFn.Verdict.ASSERT_EQUALS || fn == NativeFn.Verdict.ASSERT_NOT_EQUALS)
                    && call.args().size() >= 2) {
                int side = chosenSide(call.args().get(0), call.args().get(1), lets);
                if (side >= 0) {
                    throw chosenRefused(fn.bareName(), side == 0 ? "expected" : "actual");
                }
            }
        }
        if (n instanceof TypedLambda lambda) {
            List<TypedSpec> scope = new ArrayList<>(lets);
            for (String p : lambda.parameters()) {
                scope.add(new TypedLet(p, new TypedCollection(List.of(), lambda.info(), false, false), lambda.info()));
            }
            for (TypedSpec statement : lambda.body()) {
                refuseChosen(statement, scope);
                scope.add(statement);
            }
            return;
        }
        for (TypedSpec k : n.children()) {
            refuseChosen(k, lets);
        }
    }

    /** The side (0 the first, 1 the second) that is the database's choice ({@link OrderView#chosenByTheDatabase})
     *  while the other holds more than one value, or -1. */
    public static int chosenSide(TypedSpec first, TypedSpec second, List<TypedSpec> lets) {
        if (atMostOne(first) || atMostOne(second)) {
            return -1;
        }
        if (OrderView.chosenByTheDatabase(first, lets)) {
            return 0;
        }
        return OrderView.chosenByTheDatabase(second, lets) ? 1 : -1;
    }

    /** The refusal of a comparison whose {@code which} side is the database's choice, by {@code what}. */
    public static com.legend.error.ModelException chosenRefused(String what, String which) {
        return new com.legend.error.ModelException(com.legend.error.LegendCompileException.Phase.TYPE,
                what + " compares its " + which + " side, and what that side holds is the database's choice (a"
                        + " limit, take, drop or slice with no sort before it over rows whose order is not defined, or"
                        + " a group's values joined or gathered with no order in the aggregate): no comparison, in"
                        + " order or in any order, would judge more than the database's luck -- sort the rows before"
                        + " the limit, or order the group's values in the aggregate (sortBy before joinStrings)");
    }

    /** Refuses an assert anywhere in {@code n} one of whose arguments reads one value by position of rows whose order
     *  the program does not define ({@link #positionRead}), {@code lets} the statements before it; as {@link #found}
     *  walks: an {@code assertError}'s lambda is not walked, and a lambda's parameters are values the walk cannot
     *  see. */
    public static void refusePositionReads(TypedSpec n, List<TypedSpec> lets) {
        if (n instanceof TypedNativeCall call) {
            if (NativeFn.ContextOwner.of(Calls.calleeIdOf(n)).orElse(null) == NativeFn.ContextOwner.ASSERT_ERROR) {
                return;
            }
            NativeFn.Verdict fn = NativeFn.Verdict.of(Calls.calleeIdOf(n)).orElse(null);
            if (fn != null) {
                for (TypedSpec arg : call.args()) {
                    TypedNativeCall read = positionRead(arg, lets);
                    if (read != null) {
                        throw new com.legend.error.ModelException(com.legend.error.LegendCompileException.Phase.TYPE,
                                fn.bareName() + " reads one value by its place (" + read.callee().qualifiedName()
                                        .substring(read.callee().qualifiedName().lastIndexOf(':') + 1)
                                        + ") of rows whose order is not defined (a store or frame read with no sort,"
                                        + " or past a grouping, a join or a union): which row stands there is the"
                                        + " database's choice -- sort the rows, or ask whether some row holds the"
                                        + " condition (->filter(r | ...)->size() >= 1, or assertSameElements of the"
                                        + " whole rows)");
                    }
                }
            }
        }
        if (n instanceof TypedLambda lambda) {
            List<TypedSpec> scope = new ArrayList<>(lets);
            for (String p : lambda.parameters()) {
                scope.add(new TypedLet(p, new TypedCollection(List.of(), lambda.info(), false, false), lambda.info()));
            }
            for (TypedSpec statement : lambda.body()) {
                refusePositionReads(statement, scope);
                scope.add(statement);
            }
            return;
        }
        for (TypedSpec k : n.children()) {
            refusePositionReads(k, lets);
        }
    }

    /** Each order-dependent {@code assertEquals}, {@code assertNotEquals} or {@code assert($a == $b)} in {@code n}, in
     *  the walk's order, {@code lets} the statements before it: the one walk the planner's refusal and the door's
     *  rewrite share. An assert found is not walked into; an {@code assertError}'s lambda is not walked. */
    public static List<Found> found(TypedSpec n, List<TypedSpec> lets) {
        List<Found> out = new ArrayList<>();
        walk(n, lets, out);
        return out;
    }

    private static void walk(TypedSpec n, List<TypedSpec> lets, List<Found> out) {
        if (n instanceof TypedNativeCall call) {
            if (NativeFn.ContextOwner.of(Calls.calleeIdOf(n)).orElse(null) == NativeFn.ContextOwner.ASSERT_ERROR) {
                return;
            }
            NativeFn.Verdict fn = NativeFn.Verdict.of(Calls.calleeIdOf(n)).orElse(null);
            if ((fn == NativeFn.Verdict.ASSERT_EQUALS || fn == NativeFn.Verdict.ASSERT_NOT_EQUALS)
                    && call.args().size() >= 2) {
                int side = unorderedSide(call.args().get(0), call.args().get(1), lets);
                if (side >= 0) {
                    out.add(new Found(call, fn, side, lets));
                    return;
                }
            }
            // assert($a == $b): the comparison assertEquals makes, written with the operator (the user, 2026-11-27:
            // "Assert( == ) only if it's simple/easy"). A door's to rewrite as it rewrites assertEquals; the product
            // leaves it to =='s own refusal where it is planned (refused, below)
            if (fn == NativeFn.Verdict.ASSERT && !call.args().isEmpty()
                    && call.args().get(0) instanceof TypedNativeCall equal && equal.args().size() == 2
                    && com.legend.builtin.Comparisons.EQUAL.contains(equal.callee().id())
                    // (two TABLES under == are compared by identity in legend-pure, register S430: never read as
                    // an any-order assert of their rows -- the code audit of the closing batch, S5)
                    && !com.legend.compiler.element.type.Type.isRelation(equal.args().get(0).info().type())
                    && !com.legend.compiler.element.type.Type.isRelation(equal.args().get(1).info().type())) {
                int side = unorderedSide(equal.args().get(0), equal.args().get(1), lets);
                if (side >= 0) {
                    out.add(new Found(call, fn, side, lets));
                    return;
                }
            }
        }
        if (n instanceof TypedLambda lambda) {
            List<TypedSpec> scope = new ArrayList<>(lets);
            for (String p : lambda.parameters()) {
                // a parameter is a value the walk cannot see: read as a literal (DEFINED), never as a frame
                scope.add(new TypedLet(p, new TypedCollection(List.of(), lambda.info(), false, false), lambda.info()));
            }
            for (TypedSpec statement : lambda.body()) {
                walk(statement, scope, out);
                scope.add(statement);
            }
            return;
        }
        for (TypedSpec k : n.children()) {
            walk(k, lets, out);
        }
    }

    /** The side (0 expected, 1 actual) whose rows have no defined order while the other side holds more than one value,
     *  or -1: with at most one value on either side, an ordered and an order-free comparison agree (step 4's review,
     *  M2). */
    public static int unorderedSide(TypedSpec expected, TypedSpec actual, List<TypedSpec> lets) {
        if (atMostOne(expected) || atMostOne(actual)) {
            return -1;
        }
        if (unorderedRows(expected, lets)) {
            return 0;
        }
        return unorderedRows(actual, lets) ? 1 : -1;
    }

    /** The lets the order rule reads for a comparison planned outside any body walk: {@code parameters}, each a
     *  value its caller gives in the caller's order ({@link OrderView#unseen}); {@code bound}, the lets an
     *  environment seeds, each its value; then the statement's own {@code lets}. */
    public static List<TypedSpec> scope(java.util.Collection<String> parameters,
            java.util.Map<String, TypedSpec> bound, List<TypedSpec> lets, TypedSpec at) {
        List<TypedSpec> out = new ArrayList<>();
        for (String parameter : parameters) {
            out.add(OrderView.unseen(parameter, at));
        }
        bound.forEach((name, value) -> out.add(new TypedLet(name, value, value.info())));
        out.addAll(lets);
        return out;
    }

    /** Whether {@code side} is rows whose order the program does not define: a relation or a collection (not one
     *  value) whose order view is {@link OrderView#INCIDENTAL}. A printed or joined text is the lift's and the join
     *  rewrite's; the same rule for a text that prints or joins such rows is deferred (B3 step 4's measurement,
     *  2026-11-24: 30 corpus tests a lane -- for the user's word). */
    public static boolean unorderedRows(TypedSpec side, List<TypedSpec> lets) {
        return rows(side) && OrderView.of(side, lets) == OrderView.INCIDENTAL;
    }

    private static boolean rows(TypedSpec side) {
        com.legend.compiler.element.type.ExprType info = side.info();
        boolean toOne = info.multiplicity() instanceof com.legend.compiler.element.type.Multiplicity.Bounded b
                && Integer.valueOf(1).equals(b.upper());
        return !toOne || com.legend.compiler.element.type.Type.isRelation(info.type());
    }

    /** Whether {@code side} holds at most one value: a to-one or zero-to-one value that is not a relation, or a literal
     *  list of at most one element. */
    private static boolean atMostOne(TypedSpec side) {
        if (side instanceof TypedCollection c) {
            return c.elements().size() <= 1;
        }
        com.legend.compiler.element.type.ExprType info = side.info();
        return info.multiplicity() instanceof com.legend.compiler.element.type.Multiplicity.Bounded b
                && b.upper() != null && b.upper() <= 1
                && !com.legend.compiler.element.type.Type.isRelation(info.type());
    }

    /** The single-position reads ({@code at}, {@code first}, {@code head}, {@code last}) a test assert must not make of
     *  rows whose order the program does not define (ruling 5 of 2026-12-05, S131 amended: where the database is free
     *  to choose the order, a test passes if some order the database may return would pass it). */
    private static final java.util.Set<String> POSITION = java.util.Set.of(
            com.legend.builtin.Pure.AT__T_MANY__INTEGER_1.qualifiedName(),
            com.legend.builtin.Pure.FIRST__T_MANY.qualifiedName(),
            com.legend.builtin.Pure.HEAD__T_MANY.qualifiedName(),
            com.legend.builtin.Pure.LAST__T_MANY.qualifiedName());

    /** Whether {@code n} is a single-position read ({@link #POSITION}) of more than one value whose order the program
     *  does not define. Not one: a read of a list holding one result -- a relation, or a TDS, an execution envelope's
     *  {@code values} for a relation's query -- and a read of an execution's {@code activities} (filtered or cast too),
     *  which are in the order they ran; and a read of a raw SQL text's rows ({@link #readsARawGrid}). */
    static boolean isPositionRead(TypedSpec n, List<TypedSpec> lets) {
        if (!(n instanceof TypedNativeCall c) || !POSITION.contains(c.callee().qualifiedName()) || c.args().isEmpty()) {
            return false;
        }
        TypedSpec source = c.args().get(0);
        com.legend.compiler.element.type.Type t = source.info().type();
        if (com.legend.compiler.element.type.Type.isRelation(t)
                || t instanceof com.legend.compiler.element.type.Type.ClassType ct
                        && com.legend.compiler.element.type.PlatformTypes.TABULAR_DATA_SET.equals(ct.fqn())
                || readsActivities(source) || readsARawGrid(source, lets, 0) || aPlansEnvelope(source, lets)
                || assertedOne(source, lets)) {
            return false;
        }
        return !atMostOne(source) && unorderedRows(source, lets);
    }

    /** Whether a statement-root assert of {@code lets} holds {@code source} to exactly one row ({@code assertSize(S, 1)},
     *  {@code assertEquals(1, S->size())}): past it the body runs only where there is one, so its place is no choice
     *  (the audit's fixes, 2026-12-06: the corpus's getter::testGetterTwice and isempty::testIsolationOfInputToIsEmpty
     *  read their one row by at(0) through a let). */
    private static boolean assertedOne(TypedSpec source, List<TypedSpec> lets) {
        for (TypedSpec st : lets) {
            if (!(st instanceof TypedNativeCall c) || c.args().size() < 2) {
                continue;
            }
            NativeFn.Verdict fn = NativeFn.Verdict.of(Calls.calleeIdOf(st)).orElse(null);
            List<TypedSpec> a = c.args();
            if (fn == NativeFn.Verdict.ASSERT_SIZE && one(a.get(1)) && java.util.Objects.equals(a.get(0), source)
                    || fn == NativeFn.Verdict.ASSERT_EQUALS && (one(a.get(0)) && sizeOf(a.get(1), source)
                            || one(a.get(1)) && sizeOf(a.get(0), source))) {
                return true;
            }
        }
        return false;
    }

    private static boolean one(TypedSpec n) {
        return n instanceof com.legend.compiler.spec.typed.TypedCInteger i && i.value().longValue() == 1L;
    }

    private static boolean sizeOf(TypedSpec n, TypedSpec source) {
        return n instanceof TypedNativeCall c
                && com.legend.builtin.Pure.AT_COLLECTION_SIZE.contains(c.callee().id())
                && c.args().size() == 1 && java.util.Objects.equals(c.args().get(0), source);
    }

    /** Whether {@code s} reads the rows of a raw SQL text run on a connection ({@code executeInDb},
     *  {@code executeInDbToTDS}) or the texts the test-data generator writes ({@code generateTestData}), followed down through the property reads, the calls that keep their first argument's order and the
     *  lets that carry them: not read as rows whose order the program leaves free (the orchestrator's ruling 5
     *  follow-up, 2026-12-05: a raw grid's rows are the text's, as its database returns them, and its cells are not the
     *  product's typed rows to compare one by one). */
    private static boolean readsARawGrid(TypedSpec s, List<TypedSpec> lets, int depth) {
        if (depth > 32) {
            return false;
        }
        if (s instanceof com.legend.compiler.spec.typed.TypedRawSqlRelation
                || s instanceof com.legend.compiler.spec.typed.TypedCatalogGrid) {
            // executeInDb(sql, ...) as the type-checker types it: the rows of one raw statement; a catalog's grid
            // (fetchDbPrimaryKeysMetaData and its kin) is the database's own metadata rows read so (the audit's fixes,
            // 2026-12-06)
            return true;
        }
        if (s instanceof TypedNativeCall c) {
            String fqn = c.callee().qualifiedName();
            // executeInDb by its effect, so legend-engine's own (ruling 7) is one too (the final audit, 2026-12-06)
            if (NativeFn.Effect.of(c.callee().id()).orElse(null) == NativeFn.Effect.EXECUTE_IN_DB
                    || fqn.equals(com.legend.builtin.Pure.EXECUTE_IN_DB_TO_TDS__STRING_1__FN_1.qualifiedName())
                    // the test-data generator's texts, in the order it writes them (its tables', then its rows')
                    || fqn.equals(com.legend.builtin.Pure
                            .GENERATE_TEST_DATA__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__TABLE_ROW_IDENTIFIERS_MANY__EXTENSION_MANY
                            .qualifiedName())) {
                return true;
            }
            // a call that keeps its first argument's order (OrderView's exact identities); a call that mixes rows of
            // another source in (concatenate($rs.rows, X.all())) is not a raw grid's (the second audit's fix 3,
            // 2026-12-06)
            return OrderView.ORDER_PRESERVING.contains(fqn) && !c.args().isEmpty()
                    && readsARawGrid(c.args().get(0), lets, depth + 1);
        }
        if (s instanceof com.legend.compiler.spec.typed.TypedVariable v) {
            for (int i = lets.size() - 1; i >= 0; i--) {
                if (lets.get(i) instanceof com.legend.compiler.spec.typed.TypedLet l && l.name().equals(v.name())) {
                    return readsARawGrid(l.value(), lets.subList(0, i), depth + 1);
                }
            }
            return false;
        }
        // a property read, a filter, a cast, a map, a limit, a slice: what it reads is its source
        TypedSpec source = s instanceof com.legend.compiler.spec.typed.TypedPropertyAccess pa ? pa.source()
                : s instanceof com.legend.compiler.spec.typed.TypedFilter f ? f.source()
                : s instanceof com.legend.compiler.spec.typed.TypedCast cast ? cast.source()
                : s instanceof com.legend.compiler.spec.typed.TypedMap m ? m.source()
                : s instanceof com.legend.compiler.spec.typed.TypedLimit lim ? lim.source()
                : s instanceof com.legend.compiler.spec.typed.TypedSlice sl ? sl.source() : null;
        return source != null && readsARawGrid(source, lets, depth + 1);
    }

    /** Whether {@code s} is the {@code values} of a plan's execute ({@code $plan->execute(...)}, directly or through
     *  the let that binds it) whose plan was built from a query of a relation or a TDS: an envelope that holds the one
     *  result of its plan's query, as a TDS envelope's {@code values} does (ruling 5's follow-up, 2026-12-05: upstream's
     *  {@code loadAndTestExecution} reads it by {@code at(0)}). A plan of a class query holds its objects, in the order
     *  the rows arrive, and is no such envelope (the second audit's MUST-FIX 1, 2026-12-06). */
    private static boolean aPlansEnvelope(TypedSpec s, List<TypedSpec> lets) {
        if (!(s instanceof com.legend.compiler.spec.typed.TypedPropertyAccess pa) || !pa.property().equals("values")) {
            return false;
        }
        TypedSpec envelope = pa.source();
        if (envelope instanceof com.legend.compiler.spec.typed.TypedVariable v) {
            for (int i = lets.size() - 1; i >= 0; i--) {
                if (lets.get(i) instanceof com.legend.compiler.spec.typed.TypedLet l && l.name().equals(v.name())) {
                    envelope = l.value();
                    break;
                }
            }
        }
        if (!(envelope instanceof TypedNativeCall c) || !com.legend.compiler.element.type.PlatformTypes
                .EXECUTION_PLAN_EXECUTE.equals(c.callee().qualifiedName()) || c.args().isEmpty()) {
            return false;
        }
        // the plan the execute runs, and the query lambda it was built from (FramePlanner.executedBuild's and
        // relationRooted's shape, read here without the planner)
        TypedSpec build = bound(c.args().get(0), lets);
        if (!(build instanceof TypedNativeCall b) || !com.legend.compiler.element.type.PlatformTypes.EXECUTION_PLAN
                .equals(b.callee().qualifiedName()) || b.args().isEmpty()
                || !(bound(b.args().get(0), lets) instanceof TypedLambda query) || query.body().isEmpty()) {
            return false;
        }
        com.legend.compiler.element.type.Type root = query.body().get(query.body().size() - 1).info().type();
        return com.legend.compiler.element.type.Type.isRelation(root)
                || com.legend.compiler.element.type.PlatformTypes.isTdsType(root);
    }

    /** {@code s}, or the value of the let of {@code lets} that binds it where it is a variable. */
    private static TypedSpec bound(TypedSpec s, List<TypedSpec> lets) {
        if (s instanceof com.legend.compiler.spec.typed.TypedVariable v) {
            for (int i = lets.size() - 1; i >= 0; i--) {
                if (lets.get(i) instanceof TypedLet l && l.name().equals(v.name())) {
                    return l.value();
                }
            }
        }
        return s;
    }

    /** Whether {@code s} is an execution's {@code activities}, read directly or through the calls that keep their
     *  order (a filter, a cast: each call's first argument is followed down). */
    private static boolean readsActivities(TypedSpec s) {
        if (s instanceof com.legend.compiler.spec.typed.TypedPropertyAccess pa) {
            return pa.property().equals("activities");
        }
        return s instanceof com.legend.compiler.spec.typed.TypedFilter f ? readsActivities(f.source())
                : s instanceof com.legend.compiler.spec.typed.TypedCast cast ? readsActivities(cast.source())
                : s instanceof TypedNativeCall c && !c.args().isEmpty() && readsActivities(c.args().get(0));
    }

    /** The first single-position read under {@code side} ({@link #isPositionRead}), or null. A lambda's body is its own
     *  (its parameters are values the walk cannot see), and an {@code assertError}'s is not walked; a variable is followed
     *  to the let of {@code lets} that binds it. */
    public static @com.legend.base.Nullable TypedNativeCall positionRead(TypedSpec side, List<TypedSpec> lets) {
        if (NativeFn.ContextOwner.of(Calls.calleeIdOf(side)).orElse(null) == NativeFn.ContextOwner.ASSERT_ERROR) {
            // an assertError's lambda: its asserts are the thing that must fail
            return null;
        }
        if (isPositionRead(side, lets)) {
            return (TypedNativeCall) side;
        }
        if (side instanceof TypedLambda) {
            return null;
        }
        if (side instanceof com.legend.compiler.spec.typed.TypedVariable v) {
            // a read bound by a let the side reads (the audit's MUST-FIX 4, 2026-12-06: |let r = X.all()->at(0);
            // assertEquals(1, $r.n) escaped), its value read with the lets before it, as OrderView follows a let
            for (int i = lets.size() - 1; i >= 0; i--) {
                if (lets.get(i) instanceof TypedLet l && l.name().equals(v.name())) {
                    TypedNativeCall read = positionRead(l.value(), lets.subList(0, i));
                    // (a read of a to-many navigation from an object already picked -- $firm.employees, firm one row --
                    // is left to the judge's road, as on main: its exact form waits on TypedFrom being substitutable;
                    // the orchestrator's option (c), 2026-12-06; the pick it starts from is still read, the confirming
                    // audit's fix 2, the same day: let f = X.all()->at(0); let e = $f.items->at(0) is X.all()->at(0))
                    return read != null && fromAPick(read.args().get(0), lets.subList(0, i), 0)
                            ? positionRead(read.args().get(0), lets.subList(0, i)) : read;
                }
            }
            return null;
        }
        for (TypedSpec k : side.children()) {
            TypedNativeCall r = positionRead(k, lets);
            if (r != null) {
                return r;
            }
        }
        return null;
    }

    /** Whether {@code s} navigates from an object a read by place picked ({@code $firm.employees}, {@code firm} bound to
     *  {@code $rows->at(0)}): its properties and the lets that carry it followed down. */
    private static boolean fromAPick(TypedSpec s, List<TypedSpec> lets, int depth) {
        if (depth > 32) {
            return false;
        }
        if (s instanceof com.legend.compiler.spec.typed.TypedPropertyAccess pa) {
            return fromAPick(pa.source(), lets, depth + 1);
        }
        if (s instanceof com.legend.compiler.spec.typed.TypedVariable v) {
            for (int i = lets.size() - 1; i >= 0; i--) {
                if (lets.get(i) instanceof TypedLet l && l.name().equals(v.name())) {
                    return fromAPick(l.value(), lets.subList(0, i), depth + 1);
                }
            }
            return false;
        }
        return s instanceof TypedNativeCall c && POSITION.contains(c.callee().qualifiedName());
    }

    /** The planner's answer at an order-dependent assert: a TYPE-phase refusal naming the two fixes. */
    private static void refused(Found f) {
        NativeFn.Verdict fn = f.fn();
        int side = f.side();
        if (fn == NativeFn.Verdict.ASSERT) {
            // assert($a == $b): the product's == refuses an unordered side itself, by its own words, where the
            // comparison is planned (planner.RootComparison)
            return;
        }
        throw new com.legend.error.ModelException(com.legend.error.LegendCompileException.Phase.TYPE,
                fn.bareName() + " compares in order, and its " + (side == 0 ? "expected" : "actual")
                        + " side's order is not defined (a store or frame read with no sort, or past a grouping, a"
                        + " join or a union): the database's arrival order would decide the verdict -- sort it, or"
                        + " say assertSameElements when the order does not matter");
    }
}
