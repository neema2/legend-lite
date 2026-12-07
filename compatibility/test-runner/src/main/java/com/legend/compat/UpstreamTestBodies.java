// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.edge.EngineComparisons;
import com.legend.edge.PureComparisons;

import com.legend.builtin.NativeFn;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.Calls;
import com.legend.compiler.spec.typed.TypedSpec;

import java.util.List;

/**
 * THE TEST-BODY DOOR (B3 step 2 of the compatibility program; the plan of record of 2026-11-20, its E0 = A: upstream's
 * looseness lives at the doors, the run reads lite's rules alone). A harness that runs upstream's tests on lite -- PCT's
 * channel B under the compatibility rules, the relational corpus, the edge's own tests -- passes each typed body through
 * {@link #admitted} once, after typing and before planning; the test planner and the test runner then plan and judge
 * it by lite's rules, with no compatibility form asked. A body's rewrites, each a register row:
 * <ul>
 *   <li>S137 (the user's ruling of 2026-11-05): upstream's {@code assertSize}, {@code assertEmpty} and
 *   {@code assertNotEmpty} take a collection ({@code Any[*]}), so over a relation they count the relation itself, ONE
 *   value -- {@code assertSize($rel, n)} holds only for {@code n == 1}, failing with {@code expected size: n, actual size: 1};
 *   {@code assertNotEmpty($rel)} always holds. The relation is replaced by one value and both judges plan the rewritten
 *   call. {@code assertEmpty($rel)} always fails upstream with {@code '%s is not empty'} printing the relation itself,
 *   a text lite does not spell: refused by name (the verdict is a failure either way). Until B3 the test planner asked
 *   the plan style's two-form {@code RelationCounting} for this (census C1, 2026-11-17); the product's form, which
 *   refuses them over a relation ({@code assertNotSize} too, since 2026-11-26), is now the planner's only one
 *   ({@code testplan.RelationCountAsserts}).</li>
 *   <li>S144 (the user's ruling of 2026-11-07, option 2; the plan of record of 2026-11-20: "lite stays strict JSON. The
 *   compatibility door cleans the two goldens' expected JSON literals ... before planning"): upstream's
 *   {@code assertJsonStringsEqual} parses both texts with json-simple 1.1.1, which reads an unterminated string at the
 *   very end of a text as its end; two of legend-engine's milestoned graph-fetch goldens end in such a stray quote
 *   ({@code ...]"}). An expected text written as String literals (one, or joined by {@code +}) that strict JSON refuses
 *   and reads once its one trailing {@code "} is dropped has that quote dropped from its last literal; the judge then
 *   reads both texts as strict JSON, lite's own grammar. Any other text strict JSON refuses is refused by the judge by
 *   name, as in lite's own runs (measured 2026-11-07 on the corpus, both databases: only these two goldens read
 *   differently). Until B3 the run's hearing answered json-simple's grammar, ported ({@code JsonSimpleGrammar}).</li>
 * </ul>
 * The body itself where nothing is rewritten.
 */
public final class UpstreamTestBodies {

    private UpstreamTestBodies() {
    }

    /** {@code typed} as legend-pure's own tests read it (PCT's channel B): each comparison across types answered as
     *  legend-pure answers it ({@link PureComparisons}, B3 step 5), the body's rewrites (above). Not the lineage
     *  tree's: lineage is legend-engine's alone, none in legend-pure (defect F10 of the one-edition program's census,
     *  fixed in its L4, 2026-12-03, on the user's answer of 2026-12-02 to item 22 (8): "lineage doesn't exist in pure
     *  and engine?"; until then this door made it too, where it never fired). */
    public static com.legend.TypedQuery admittedForPure(com.legend.TypedQuery given) {
        com.legend.TypedQuery typed = PureComparisons.asPures(given);
        return withBody(typed, rewritten(typed, typed.body()));
    }

    /** {@code typed} as legend-engine's runners read it: each comparison across types the database's
     *  ({@link EngineComparisons}, B3 step 5), a lineage tree's golden read as lines ({@link #lineageGoldensAsLines}),
     *  then the body's rewrites (above). */
    public static com.legend.TypedQuery admitted(com.legend.TypedQuery given) {
        com.legend.TypedQuery typed = EngineComparisons.asTheDatabases(given);
        return withBody(typed, rewritten(typed, lineageGoldensAsLines(typed, typed.body())));
    }

    /** {@code body}, of a query typed under its audience's comparison setting, with the body's rewrites (above); itself
     *  where nothing is rewritten. */
    private static List<TypedSpec> rewritten(com.legend.TypedQuery typed, List<TypedSpec> body) {
        return rowsOrderFree(typed, joinsOrderFree(typed, jsonGoldensCleaned(countedAsOne(
                positionsOrderFree(typed, body)))));
    }

    /**
     * POSITION READS OF ROWS WITH NO DEFINED ORDER, made order-free EXACTLY (ruling 5 of 2026-12-05, S131 amended by
     * the user, "Yes amend s131 and widen lite refusal": where the database is free to choose the order, a test passes if
     * some order the database may return would pass it). The statement-root asserts of the body that read one source
     * {@code S} by position ({@code S->at(i)}, {@code first()}, {@code head()}, {@code last()};
     * {@code compiler.spec.OrderedAsserts.isPositionRead}, the walk lite's refusal shares) are grouped by index, each
     * index's asserts read as the conditions they mean ({@code AssertConditions.assertAsPredicate}) over one row:
     * <ul>
     *   <li>one index: {@code assert(S->filter(r | <every condition at that index>)->size() >= 1)} -- some order puts a
     *       row there that holds them all, exactly when one such row exists;</li>
     *   <li>several indices, each an equality of the same projections of the row with values that read no row: rows
     *       equal on those projections are interchangeable, so some order passes exactly when, for each distinct tuple of
     *       values written {@code c} times, {@code S->filter(r | <its equalities>)->size() >= c} (one written: the
     *       form above). With a size asserted and every index read, the counts add up to it: the multiset
     *       equality of the rows;</li>
     *   <li>anything else (an index read inside a statement that reads another, an index not a whole-number literal,
     *       predicates that are no equalities of the same projections, an effect between the asserts, an assert with no
     *       condition form): left as written -- the residue lite's refusal names.</li>
     * </ul>
     * The group's asserts are replaced by the new ones where its last stood. Each is typed by the type-checker from a
     * skeleton ({@code assert($s->filter(r | $p)->size() >= 1)}) whose source and condition are the body's own typed nodes.
     */
    static List<TypedSpec> positionsOrderFree(com.legend.TypedQuery typed, List<TypedSpec> body) {
        // a let whose value is a read by place, read by the asserts after it: those asserts read it in place, so its
        // exact form is the asserts' (the audit's fixes, 2026-12-06: lite's refusal follows such a let)
        List<TypedSpec> inPlace = letReadsInPlace(body);
        if (inPlace != body) {
            List<TypedSpec> rewritten = positionsOrderFree(typed, inPlace);
            if (rewritten != inPlace) {
                return rewritten;
            }
        }
        List<TypedSpec> unfolded = helpersUnfolded(typed, body);
        if (unfolded != body) {
            // a helper's own asserts read by position: unfolded only where that makes them order-free
            List<TypedSpec> rewritten = positionsOrderFreeIn(typed, unfolded);
            return rewritten == unfolded ? positionsOrderFreeIn(typed, body) : rewritten;
        }
        return positionsOrderFreeIn(typed, body);
    }

    /** {@code body} with each {@code $x} a later statement reads, where {@code let x = S->at(i)} (its value one read by
     *  place) binds it, read in place: the let's value where the variable stood (a value let's meaning, the product's
     *  own: a let is spliced where it is read). A lambda that binds the name again keeps its own; a later let of the
     *  name ends the substitution. The body itself where no such let is read. */
    private static List<TypedSpec> letReadsInPlace(List<TypedSpec> body) {
        List<TypedSpec> out = new java.util.ArrayList<>(body);
        List<TypedSpec> lets = new java.util.ArrayList<>();
        boolean changed = false;
        for (int i = 0; i < out.size(); i++) {
            List<TypedSpec> withLet = new java.util.ArrayList<>(lets);
            withLet.add(out.get(i));
            // (asked through the variable, as an assert reads it: the order rule's answer for a let-bound read, which
            // leaves a navigation from a picked object to the judge's road)
            if (out.get(i) instanceof com.legend.compiler.spec.typed.TypedLet let
                    && com.legend.compiler.spec.OrderedAsserts.positionRead(
                            new com.legend.compiler.spec.typed.TypedVariable(let.name(), let.value().info()), withLet)
                            == let.value()) {
                for (int j = i + 1; j < out.size(); j++) {
                    if (out.get(j) instanceof com.legend.compiler.spec.typed.TypedLet again
                            && again.name().equals(let.name())) {
                        break;
                    }
                    TypedSpec in = inPlace(out.get(j), let.name(), let.value());
                    changed |= in != out.get(j);
                    out.set(j, in);
                }
            }
            lets.add(out.get(i));
        }
        return changed ? out : body;
    }

    private static TypedSpec inPlace(TypedSpec n, String name, TypedSpec value) {
        if (n instanceof com.legend.compiler.spec.typed.TypedVariable v && v.name().equals(name)) {
            return value;
        }
        if (n instanceof com.legend.compiler.spec.typed.TypedLambda lambda && lambda.parameters().contains(name)) {
            return n;
        }
        return n.mapChildren(k -> inPlace(k, name, value));
    }

    /**
     * {@code body} with each {@code let x = helper(args)} whose helper's own statements hold a statement-root assert
     * reading rows by position ({@code OrderedAsserts.positionRead}) unfolded into the body: {@code let p = arg} for
     * each parameter, the helper's statements, and {@code let x = <its last>} (left out where its last is {@code $x}).
     * The corpus's {@code forced::filter} tests (ruling 5 (c), 2026-12-05) read their rows in such a helper. Only where
     * no name the helper binds is bound by the body elsewhere; else the body itself.
     */
    private static List<TypedSpec> helpersUnfolded(com.legend.TypedQuery typed, List<TypedSpec> body) {
        java.util.Set<String> bodyNames = new java.util.HashSet<>();
        for (TypedSpec st : body) {
            if (st instanceof com.legend.compiler.spec.typed.TypedLet l) {
                bodyNames.add(l.name());
            }
        }
        List<TypedSpec> out = new java.util.ArrayList<>();
        boolean changed = false;
        for (TypedSpec st : body) {
            List<TypedSpec> inner = st instanceof com.legend.compiler.spec.typed.TypedLet l
                    && l.value() instanceof com.legend.compiler.spec.typed.TypedUserCall call
                    ? unfolded(typed, l, call, bodyNames) : null;
            if (inner == null) {
                out.add(st);
            } else {
                out.addAll(inner);
                changed = true;
            }
        }
        return changed ? out : body;
    }

    private static @com.legend.base.Nullable List<TypedSpec> unfolded(com.legend.TypedQuery typed,
            com.legend.compiler.spec.typed.TypedLet let, com.legend.compiler.spec.typed.TypedUserCall call,
            java.util.Set<String> bodyNames) {
        if (call.callee().body().isEmpty() || call.callee().body().get().size() < 2
                || call.callee().body().get().stream().noneMatch(UpstreamTestBodies::anAssertCall)) {
            return null;
        }
        List<TypedSpec> statements = typed.specs().compile(call.callee()).body();
        if (statements.size() < 2) {
            return null;
        }
        java.util.Set<String> names = new java.util.HashSet<>();
        call.callee().parameters().forEach(p -> names.add(p.name()));
        boolean reads = false;
        List<TypedSpec> lets = new java.util.ArrayList<>();
        for (TypedSpec st : statements) {
            if (st instanceof com.legend.compiler.spec.typed.TypedLet l) {
                names.add(l.name());
            }
            reads |= st instanceof com.legend.compiler.spec.typed.TypedNativeCall c
                    && NativeFn.Verdict.of(Calls.calleeIdOf(st)).isPresent()
                    && com.legend.compiler.spec.OrderedAsserts.positionRead(c, lets) != null;
            lets.add(st);
        }
        TypedSpec last = statements.get(statements.size() - 1);
        boolean lastIsTheLet = last instanceof com.legend.compiler.spec.typed.TypedVariable v
                && v.name().equals(let.name());
        java.util.Set<String> others = new java.util.HashSet<>(bodyNames);
        others.remove(let.name());
        if (!reads || !java.util.Collections.disjoint(names, others) || names.contains(let.name()) && !lastIsTheLet
                || last instanceof com.legend.compiler.spec.typed.TypedLet) {
            return null;
        }
        List<TypedSpec> out = new java.util.ArrayList<>();
        for (int i = 0; i < call.args().size(); i++) {
            TypedSpec arg = call.args().get(i);
            out.add(new com.legend.compiler.spec.typed.TypedLet(call.callee().parameters().get(i).name(), arg,
                    arg.info()));
        }
        out.addAll(statements.subList(0, statements.size() - 1));
        if (!lastIsTheLet) {
            out.add(new com.legend.compiler.spec.typed.TypedLet(let.name(), last, let.info()));
        }
        return out;
    }

    /** Whether {@code v}, a statement as written, calls an assert at its root (read before the helper is compiled). */
    private static boolean anAssertCall(com.legend.protocol.spec.ValueSpecification v) {
        if (!(v instanceof com.legend.protocol.spec.AppliedFunction f)) {
            return false;
        }
        String name = f.function().substring(f.function().lastIndexOf(':') + 1);
        return name.startsWith("assert");
    }

    private static List<TypedSpec> positionsOrderFreeIn(com.legend.TypedQuery typed, List<TypedSpec> body) {
        com.legend.compiler.spec.SpecCompiler specs = typed.specs();
        // each statement-root assert's one position read, by statement
        java.util.Map<Integer, com.legend.compiler.spec.typed.TypedNativeCall> readAt = new java.util.LinkedHashMap<>();
        List<TypedSpec> lets = new java.util.ArrayList<>();
        java.util.Map<TypedSpec, List<Integer>> bySource = new java.util.LinkedHashMap<>();
        java.util.Set<TypedSpec> broken = new java.util.HashSet<>();
        for (int i = 0; i < body.size(); i++) {
            TypedSpec statement = body.get(i);
            com.legend.compiler.spec.typed.TypedNativeCall read = statement
                    instanceof com.legend.compiler.spec.typed.TypedNativeCall call
                    && NativeFn.Verdict.of(Calls.calleeIdOf(statement)).isPresent()
                    ? com.legend.compiler.spec.OrderedAsserts.positionRead(call, lets) : null;
            if (read != null) {
                TypedSpec source = read.args().get(0);
                readAt.put(i, read);
                bySource.computeIfAbsent(source, k -> new java.util.ArrayList<>()).add(i);
                // one statement, one (source, index), read once or more: a read of another index or source keeps the
                // group as written
                if (new java.util.HashSet<>(reads(statement, lets)).size() != 1) {
                    broken.add(source);
                }
            }
            lets.add(statement);
        }
        if (readAt.isEmpty()) {
            return body;
        }
        List<TypedSpec> out = new java.util.ArrayList<>(body);
        java.util.Set<Integer> dropped = new java.util.HashSet<>();
        java.util.Map<Integer, List<TypedSpec>> placed = new java.util.HashMap<>();
        for (var group : bySource.entrySet()) {
            if (broken.contains(group.getKey())) {
                continue;
            }
            List<TypedSpec> replaced = exactForms(specs, group.getKey(), group.getValue(), readAt, body);
            if (replaced == null) {
                continue;
            }
            List<Integer> at = group.getValue();
            dropped.addAll(at);
            placed.put(at.get(at.size() - 1), replaced);
        }
        if (placed.isEmpty()) {
            return body;
        }
        List<TypedSpec> rewritten = new java.util.ArrayList<>();
        for (int i = 0; i < out.size(); i++) {
            if (placed.containsKey(i)) {
                rewritten.addAll(placed.get(i));
            } else if (!dropped.contains(i)) {
                rewritten.add(out.get(i));
            }
        }
        return rewritten;
    }

    /** Every position read ({@code OrderedAsserts.positionRead}, of which {@code n} is one where it answers {@code n})
     *  under {@code n}, outside lambdas. */
    private static List<TypedSpec> reads(TypedSpec n, List<TypedSpec> lets) {
        List<TypedSpec> out = new java.util.ArrayList<>();
        if (com.legend.compiler.spec.OrderedAsserts.positionRead(n, lets) == n) {
            out.add(n);
            return out;
        }
        if (n instanceof com.legend.compiler.spec.typed.TypedLambda) {
            return out;
        }
        for (TypedSpec k : n.children()) {
            out.addAll(reads(k, lets));
        }
        return out;
    }

    /** The index a position read reads: {@code at}'s whole-number literal, 0 for {@code first} and {@code head}, -1 for
     *  {@code last}; null where it is not a literal. */
    private static @com.legend.base.Nullable Long indexOf(com.legend.compiler.spec.typed.TypedNativeCall read) {
        String fqn = read.callee().qualifiedName();
        if (fqn.equals(com.legend.builtin.Pure.AT__T_MANY__INTEGER_1.qualifiedName())) {
            return read.args().size() == 2 && read.args().get(1) instanceof com.legend.compiler.spec.typed.TypedCInteger i
                    && !(i.value() instanceof java.math.BigInteger) ? i.value().longValue() : null;
        }
        return fqn.equals(LAST) ? -1L : 0L;
    }

    private static final String LAST = "meta::pure::functions::collection::last";

    /** Whether {@code a} and {@code b} are the same typed node, by value. */
    private static boolean same(@com.legend.base.Nullable Object a, @com.legend.base.Nullable Object b) {
        return java.util.Objects.equals(a, b);
    }

    /** The asserts that replace the group {@code at} of position reads of {@code source}, or null where no exact form
     *  holds (see {@link #positionsOrderFree}). */
    private static @com.legend.base.Nullable List<TypedSpec> exactForms(com.legend.compiler.spec.SpecCompiler specs,
            TypedSpec source, List<Integer> at,
            java.util.Map<Integer, com.legend.compiler.spec.typed.TypedNativeCall> readAt, List<TypedSpec> body) {
        // no effect between the group's first and last assert: the new asserts stand where the last one stood
        for (int i = at.get(0); i <= at.get(at.size() - 1); i++) {
            if (!at.contains(i) && com.legend.compiler.spec.StatementEffects.containsEffect(body.get(i), specs,
                    new java.util.HashMap<>())) {
                return null;
            }
        }
        Type rowType = source.info().type();
        com.legend.compiler.spec.typed.TypedVariable row = new com.legend.compiler.spec.typed.TypedVariable(ROW,
                com.legend.compiler.element.type.ExprType.one(rowType));
        // each index's conditions over one row
        java.util.Map<Long, List<TypedSpec>> conditions = new java.util.LinkedHashMap<>();
        java.util.Map<Long, List<TypedSpec>> projections = new java.util.LinkedHashMap<>();
        java.util.Map<Long, List<TypedSpec>> values = new java.util.LinkedHashMap<>();
        boolean equalities = true;
        for (int i : at) {
            com.legend.compiler.spec.typed.TypedNativeCall read = java.util.Objects.requireNonNull(readAt.get(i));
            Long index = indexOf(read);
            if (index == null || !contains(body.get(i), read)) {
                // (a read a let binds, not the assert's own: left as written, the refusal's)
                return null;
            }
            List<TypedSpec> args = Calls.argsOf(body.get(i));
            // assertSize(S->at(i), 1): S has a value at i -- some row, the condition true
            TypedSpec condition = NativeFn.Verdict.of(Calls.calleeIdOf(body.get(i))).orElse(null)
                    == NativeFn.Verdict.ASSERT_SIZE && args.size() == 2
                    && same(args.get(0), read)
                    && args.get(1) instanceof com.legend.compiler.spec.typed.TypedCInteger one && one.value().longValue() == 1L
                    ? new com.legend.compiler.spec.typed.TypedCBoolean(true,
                            com.legend.compiler.element.type.ExprType.one(Type.Primitive.BOOLEAN))
                    : com.legend.compiler.spec.AssertConditions.assertAsPredicate(body.get(i), specs);
            if (condition == null) {
                condition = oneValueCondition(specs, body.get(i), read, row);
            }
            if (condition == null) {
                return null;
            }
            // an equality of a projection of the row with a value that reads no row
            boolean assertEquals = com.legend.compiler.element.type.PlatformTypes.ASSERT_EQUALS
                    .equals(Calls.calleeOf(body.get(i))) && args.size() == 2;
            int side = !assertEquals ? -1 : contains(args.get(1), read) && !contains(args.get(0), read) ? 1
                    : contains(args.get(0), read) && !contains(args.get(1), read) ? 0 : -1;
            if (side >= 0 && rowType instanceof Type.RelationType && same(replace(args.get(side), read, row), row)) {
                // a TDS row's cells against a written list: the database compares a row column by column
                condition = cellByCell(specs, rowType, args.get(1 - side));
                if (condition == null) {
                    return null;
                }
            } else if (side >= 0 && args.get(1 - side) instanceof com.legend.compiler.spec.typed.TypedCollection written
                    && oneRow(replace(args.get(side), read, row), row)
                            instanceof com.legend.compiler.spec.typed.TypedCollection projected) {
                // a written list against a list of the row's values: element by element
                condition = elementByElement(specs, written, projected);
                if (condition == null) {
                    return null;
                }
            } else {
                condition = oneRow(replace(condition, read, row), row);
            }
            conditions.computeIfAbsent(index, k -> new java.util.ArrayList<>()).add(condition);
            if (side < 0) {
                equalities = false;
            } else {
                projections.computeIfAbsent(index, k -> new java.util.ArrayList<>()).add(replace(args.get(side), read,
                        row));
                values.computeIfAbsent(index, k -> new java.util.ArrayList<>()).add(args.get(1 - side));
            }
        }
        if (conditions.size() > 1 && conditions.containsKey(-1L)) {
            // the last row beside rows at other places: their places are relative to each other
            return null;
        }
        // a read at place i holds only where the rows reach i: Pure's at(i) over fewer rows fails (the audit, 2026-12-06)
        long furthest = conditions.keySet().stream().mapToLong(Long::longValue).max().orElse(0L);
        List<TypedSpec> reach = furthest >= 1 ? List.of(sizeAtLeast(specs, source, furthest + 1)) : List.of();
        if (conditions.size() == 1) {
            List<TypedSpec> all = conditions.values().iterator().next();
            List<TypedSpec> out = new java.util.ArrayList<>(reach);
            out.add(atLeast(specs, source, all, 1));
            return out;
        }
        if (!equalities) {
            return null;
        }
        // several indices: equalities of the same projections, in the same order, at every index
        Object first = valueKey(projections.values().iterator().next());
        for (List<TypedSpec> p : projections.values()) {
            if (!same(valueKey(p), first)) {
                return null;
            }
        }
        // each distinct tuple of written values (by value: where a value was written is not part of it), and how many
        // indices wrote it
        java.util.Map<Object, List<Long>> tuples = new java.util.LinkedHashMap<>();
        for (var e : values.entrySet()) {
            tuples.computeIfAbsent(valueKey(e.getValue()), k -> new java.util.ArrayList<>()).add(e.getKey());
        }
        List<TypedSpec> out = new java.util.ArrayList<>(reach);
        for (var tuple : tuples.entrySet()) {
            List<TypedSpec> held = java.util.Objects.requireNonNull(conditions.get(tuple.getValue().get(0)));
            int count = tuple.getValue().size();
            out.add(atLeast(specs, source, held, count));
        }
        return out;
    }

    /** {@code n} as a value, without where it was written: a native call by its function and its arguments' values, a
     *  list by its elements', {@code ^TDSNull()} as one value (its construction's place set aside), anything else as it
     *  is (a literal's record is its value). */
    private static Object valueKey(Object n) {
        if (n instanceof List<?> list) {
            return list.stream().map(UpstreamTestBodies::valueKey).toList();
        }
        if (n instanceof com.legend.compiler.spec.typed.TypedNativeCall c) {
            return List.of("call", c.callee().qualifiedName(), valueKey(c.args()));
        }
        if (n instanceof com.legend.compiler.spec.typed.TypedCollection c) {
            return List.of("list", valueKey(c.elements()));
        }
        if (n instanceof com.legend.compiler.spec.typed.TypedNewInstance && n instanceof TypedSpec t
                && t.info().type() instanceof Type.ClassType ct
                && ct.fqn().equals(com.legend.compiler.element.type.PlatformTypes.TDS_NULL_FQN)) {
            return "TDSNull";
        }
        return n;
    }

    /** {@code assert($source->size() >= count)}. */
    private static TypedSpec sizeAtLeast(com.legend.compiler.spec.SpecCompiler specs, TypedSpec source, long count) {
        java.util.Map<String, com.legend.compiler.element.type.ExprType> bindings = new java.util.LinkedHashMap<>();
        bindings.put("lite__rows", source.info());
        return typedTemplate(specs, "assert($lite__rows->size() >= " + count + ")", bindings,
                java.util.Map.of("lite__rows", source));
    }

    /** The name the row a position read stands for is bound to in the conditions. */
    private static final String ROW = "lite__row";

    /** {@code assert($source->filter(row | <conditions, and-ed>)->size() >= count)}, typed by the type-checker: with a
     *  count of one, "some row holds them" (written as a filter, the product's own reading of rows by a condition,
     *  rather than {@code exists}, which the product plans over a list's values alone). */
    private static TypedSpec atLeast(com.legend.compiler.spec.SpecCompiler specs, TypedSpec source,
            List<TypedSpec> conditions, int count) {
        java.util.Map<String, com.legend.compiler.element.type.ExprType> bindings = new java.util.LinkedHashMap<>();
        bindings.put("lite__rows", source.info());
        java.util.Map<String, TypedSpec> nodes = new java.util.HashMap<>();
        nodes.put("lite__rows", source);
        List<String> held = new java.util.ArrayList<>();
        for (int i = 0; i < conditions.size(); i++) {
            bindings.put("lite__holds" + i, com.legend.compiler.element.type.ExprType.one(Type.Primitive.BOOLEAN));
            nodes.put("lite__holds" + i, conditions.get(i));
            held.add("$lite__holds" + i);
        }
        return typedTemplate(specs, "assert($lite__rows->filter(" + ROW + " | " + String.join(" && ", held)
                + ")->size() >= " + count + ")", bindings, nodes);
    }

    /** {@code text}, a template over named values, read through the parse door the product's queries take
     *  ({@code Compiler.parseQuery}, then its names resolved, {@code Compiler.resolveQuery}), typed by the type-checker
     *  with {@code bindings}, then given the body's own typed nodes in their places ({@code nodes}). */
    private static TypedSpec typedTemplate(com.legend.compiler.spec.SpecCompiler specs, String text,
            java.util.Map<String, com.legend.compiler.element.type.ExprType> bindings,
            java.util.Map<String, TypedSpec> nodes) {
        com.legend.protocol.spec.ValueSpecification resolved = com.legend.Compiler.resolveQuery(
                List.of(com.legend.Compiler.parseQuery(text)), new com.legend.model.ImportScope(List.of()), specs.ctx());
        // the resolver answers the statement as a lambda's body: typed as that lambda, its one statement read back
        if (!(specs.typeExpression(resolved, bindings) instanceof com.legend.compiler.spec.typed.TypedLambda lambda)
                || lambda.body().size() != 1) {
            throw new IllegalStateException("a door's template is one statement: " + text);
        }
        return substituted(lambda.body().get(0), nodes);
    }

    /** The condition of an assert about one value read by position that {@code AssertConditions.assertAsPredicate}
     *  does not read: {@code assertEq(a, b)} as {@code eq(a, b)}; {@code assertSameElements(a, b)} where the read side is
     *  one value and the other one value or a list of one, as {@code a == b} (two lists of one element are the same
     *  elements exactly when the elements are equal). Null for any other assert. */
    private static @com.legend.base.Nullable TypedSpec oneValueCondition(com.legend.compiler.spec.SpecCompiler specs,
            TypedSpec statement, TypedSpec read, com.legend.compiler.spec.typed.TypedVariable row) {
        String callee = Calls.calleeOf(statement);
        List<TypedSpec> args = Calls.argsOf(statement);
        if (callee != null && args.size() == 1
                && (callee.equals(com.legend.compiler.element.type.PlatformTypes.ASSERTS_PACKAGE + "assertEmpty")
                        || callee.equals(com.legend.compiler.element.type.PlatformTypes.ASSERTS_PACKAGE + "assertNotEmpty"))) {
            // assertEmpty(v) as isEmpty(v), assertNotEmpty(v) as isNotEmpty(v)
            java.util.Map<String, com.legend.compiler.element.type.ExprType> bindings = new java.util.LinkedHashMap<>();
            bindings.put("lite__a", args.get(0).info());
            TypedSpec typedCondition = typedTemplate(specs, (callee.endsWith("assertEmpty") ? "isEmpty" : "isNotEmpty")
                    + "($lite__a)", bindings, java.util.Map.of("lite__a", args.get(0)));
            return oneRow(replace(typedCondition, read, row), row);
        }
        if (callee == null || args.size() != 2) {
            return null;
        }
        String operator;
        if (callee.equals(com.legend.compiler.element.type.PlatformTypes.ASSERTS_PACKAGE + "assertEq")) {
            operator = "eq";
        } else if (callee.equals(com.legend.compiler.element.type.PlatformTypes.ASSERTS_PACKAGE + "assertSameElements")) {
            operator = "equal";
        } else {
            return null;
        }
        TypedSpec a = args.get(0);
        TypedSpec b = args.get(1);
        if (operator.equals("equal")) {
            a = oneOf(a);
            b = oneOf(b);
            if (a == null || b == null) {
                return null;
            }
        }
        java.util.Map<String, com.legend.compiler.element.type.ExprType> bindings = new java.util.LinkedHashMap<>();
        bindings.put("lite__a", a.info());
        bindings.put("lite__b", b.info());
        // typed with the read in its place, then the row in the read's place
        TypedSpec typedCondition = typedTemplate(specs, operator + "($lite__a, $lite__b)", bindings,
                java.util.Map.of("lite__a", a, "lite__b", b));
        return oneRow(replace(typedCondition, read, row), row);
    }

    /** {@code v} as one value: itself where it is at most one, the element of a literal list of one; else null. */
    private static @com.legend.base.Nullable TypedSpec oneOf(TypedSpec v) {
        if (v instanceof com.legend.compiler.spec.typed.TypedCollection c) {
            return c.elements().size() == 1 ? oneOf(c.elements().get(0)) : null;
        }
        return v.info().multiplicity() instanceof com.legend.compiler.element.type.Multiplicity.Bounded b
                && b.upper() != null && b.upper() <= 1 ? v : null;
    }

    /** {@code [w0, w1, ...] == [p0, p1, ...]} as {@code w0 == p0 && w1 == p1 && ...}: exact where the lists are of
     *  one length, each written element one value and each projected one at most one (a list with an empty element is
     *  shorter, and equal to no written list of the length; an empty element is equal to no written value). Null
     *  otherwise. */
    private static @com.legend.base.Nullable TypedSpec elementByElement(com.legend.compiler.spec.SpecCompiler specs,
            com.legend.compiler.spec.typed.TypedCollection written,
            com.legend.compiler.spec.typed.TypedCollection projected) {
        if (written.elements().size() != projected.elements().size() || written.elements().isEmpty()) {
            return null;
        }
        List<String> equalities = new java.util.ArrayList<>();
        java.util.Map<String, com.legend.compiler.element.type.ExprType> bindings = new java.util.LinkedHashMap<>();
        java.util.Map<String, TypedSpec> nodes = new java.util.HashMap<>();
        for (int j = 0; j < written.elements().size(); j++) {
            TypedSpec w = written.elements().get(j);
            TypedSpec p = projected.elements().get(j);
            if (!com.legend.compiler.element.type.Multiplicity.Bounded.ONE.equals(w.info().multiplicity())
                    || !(p.info().multiplicity() instanceof com.legend.compiler.element.type.Multiplicity.Bounded b)
                    || b.upper() == null || b.upper() > 1) {
                return null;
            }
            equalities.add("$lite__w" + j + " == $lite__p" + j);
            bindings.put("lite__w" + j, w.info());
            bindings.put("lite__p" + j, p.info());
            nodes.put("lite__w" + j, w);
            nodes.put("lite__p" + j, p);
        }
        return typedTemplate(specs, String.join(" && ", equalities), bindings, nodes);
    }

    /** A row's cells equal to a written list, column by column: {@code $row.c0 == v0 && $row.c1->isEmpty() && ...}
     *  ({@code ^TDSNull()} written for a column with no value), typed by the type-checker. Null (the read left as
     *  written) unless the list has one element a column, each one value (of its column's type, or compared as written,
     *  Any, by its run-time type). */
    private static @com.legend.base.Nullable TypedSpec cellByCell(com.legend.compiler.spec.SpecCompiler specs,
            Type rowType, TypedSpec written) {
        if (!(rowType instanceof Type.RelationType rel) || !rel.dynamicColumns().isEmpty()) {
            return null;
        }
        // one value written for a row of one column: a list of it
        List<TypedSpec> cells = written instanceof com.legend.compiler.spec.typed.TypedCollection list ? list.elements()
                : rel.columns().size() == 1 ? List.of(written) : List.of();
        if (cells.size() != rel.columns().size()) {
            return null;
        }
        List<String> conditions = new java.util.ArrayList<>();
        java.util.Map<String, com.legend.compiler.element.type.ExprType> bindings = new java.util.LinkedHashMap<>();
        java.util.Map<String, TypedSpec> nodes = new java.util.HashMap<>();
        bindings.put(ROW, com.legend.compiler.element.type.ExprType.one(rowType));
        for (int j = 0; j < cells.size(); j++) {
            Type.Column column = rel.columns().get(j);
            TypedSpec cell = cells.get(j);
            String cellOfRow = "$" + ROW + "." + (column.name().matches("[A-Za-z_][A-Za-z0-9_]*") ? column.name()
                    : "'" + column.name().replace("\\", "\\\\").replace("'", "\\'") + "'");
            if (cell instanceof com.legend.compiler.spec.typed.TypedNewInstance
                    && cell.info().type() instanceof Type.ClassType tdsNull
                    && tdsNull.fqn().equals(com.legend.compiler.element.type.PlatformTypes.TDS_NULL_FQN)) {
                conditions.add(cellOfRow + "->isEmpty()");
            } else if (cell.info().type().equals(column.type())
                    && com.legend.compiler.element.type.Multiplicity.Bounded.ONE.equals(cell.info().multiplicity())) {
                conditions.add(cellOfRow + " == $lite__cell" + j);
                bindings.put("lite__cell" + j, cell.info());
                nodes.put("lite__cell" + j, cell);
            } else if (com.legend.compiler.element.type.Multiplicity.Bounded.ONE.equals(cell.info().multiplicity())) {
                // a cell of another type than its column's -- a String property mapped to an INT column, written as the
                // Integer the database returns: the row's value as written (Any), compared by its run-time type and
                // value (the orchestrator's form, 2026-12-05; the corpus's tree::testJoinIsolationDeeper x2 pass so on
                // both lanes. Compared at the column's declared String, legend-engine's equality outside a store query
                // is legend-pure's and a String against an Integer is false: measured the same day)
                conditions.add(cellOfRow + "->cast(@meta::pure::metamodel::type::Any) == $lite__cell" + j);
                bindings.put("lite__cell" + j, cell.info());
                nodes.put("lite__cell" + j, cell);
            } else {
                return null;
            }
        }
        return typedTemplate(specs, String.join(" && ", conditions), bindings, nodes);
    }

    /** {@code n} with each {@code $row->toOne()} as {@code $row}: the read it stood for was one value, and the row
     *  is one. */
    private static TypedSpec oneRow(TypedSpec n, com.legend.compiler.spec.typed.TypedVariable row) {
        TypedSpec kids = n.mapChildren(k -> oneRow(k, row));
        return kids instanceof com.legend.compiler.spec.typed.TypedNativeCall c
                && ONE_OF.contains(c.callee().qualifiedName())
                && c.args().size() == 1 && same(c.args().get(0), row) ? row : kids;
    }

    /** {@code toOne}, and legend-engine's {@code toOneAsTheDatabase} its edition types it to. */
    private static final java.util.Set<String> ONE_OF = java.util.Set.of(
            com.legend.builtin.Pure.TO_ONE__T_MANY.qualifiedName(),
            com.legend.builtin.Pure.Lite.TO_ONE_AS_THE_DATABASE);

    /** {@code n} with each variable {@code nodes} names replaced by its node. */
    private static TypedSpec substituted(TypedSpec n, java.util.Map<String, TypedSpec> nodes) {
        if (n instanceof com.legend.compiler.spec.typed.TypedVariable v && nodes.containsKey(v.name())) {
            return nodes.get(v.name());
        }
        return n.mapChildren(k -> substituted(k, nodes));
    }

    /** {@code n} with every subtree equal to {@code target} replaced by {@code with}. */
    private static TypedSpec replace(TypedSpec n, TypedSpec target, TypedSpec with) {
        if (same(n, target)) {
            return with;
        }
        return n.mapChildren(k -> replace(k, target, with));
    }

    /** Whether {@code target} occurs under {@code n}. */
    private static boolean contains(TypedSpec n, TypedSpec target) {
        if (same(n, target)) {
            return true;
        }
        for (TypedSpec k : n.children()) {
            if (contains(k, target)) {
                return true;
            }
        }
        return false;
    }

    private static com.legend.TypedQuery withBody(com.legend.TypedQuery typed, List<TypedSpec> read) {
        return read == typed.body() ? typed : typed.withBody(read);
    }

    /** {@code body} with each statement-root {@code assertEquals} of a lineage tree's print against its golden
     *  ({@link LineageTreeLines}: legend-engine's print, its join labels its SQL's decorated aliases) as the same
     *  assert over the golden's lines and the prelude's own lines, judged as any collection equality. The test
     *  planner's verdict seam made this rewrite at each assert until step 9's S10 (2026-11-30); a legend-engine golden
     *  is the door's. The body itself where nothing is rewritten. */
    static List<TypedSpec> lineageGoldensAsLines(com.legend.TypedQuery typed, List<TypedSpec> body) {
        List<TypedSpec> out = new java.util.ArrayList<>(body.size());
        List<TypedSpec> lets = new java.util.ArrayList<>();
        boolean changed = false;
        for (TypedSpec statement : body) {
            TypedSpec lines = LineageTreeLines.asLines(statement, lets, typed.context());
            TypedSpec r = lines != null ? lines : statement;
            changed |= r != statement;
            out.add(r);
            lets.add(r);
        }
        return changed ? out : body;
    }

    /** {@code body} with each {@code assertEquals} one of whose sides has no defined order ({@code OrderView.INCIDENTAL}:
     *  a store or frame read with no sort, or past a grouping, a join, a union) made {@code assertSameElements} of the
     *  same two sides (B3 step 4, 2026-11-24: the user's "we still need multi-set compare for backwards compatibility",
     *  made explicit at the door; until now the judges compared such a pair as a multiset on their own, register S131's
     *  rows and grids). Lite's planner refuses the order-dependent form ({@code compiler.spec.OrderedAsserts}). A
     *  printed or joined text is the lift's and {@link #joinsOrderFree}'s, which run first. The body itself where
     *  nothing is rewritten. */
    static List<TypedSpec> rowsOrderFree(com.legend.TypedQuery typed, List<TypedSpec> body) {
        List<TypedSpec> out = new java.util.ArrayList<>(body.size());
        List<TypedSpec> lets = new java.util.ArrayList<>();
        boolean changed = false;
        for (TypedSpec statement : body) {
            // the planner's own walk (OrderedAsserts.found): the door rewrites exactly the asserts lite would refuse
            // (lets read by the order rule through a user call that answers an execution's envelope: piece 2A's spike,
            // round 2 -- OrderView sees no user function's body, so a let bound to executeInternal(|q) read as one value,
            // its order DEFINED, and S131's rewrite missed the frame's unsorted rows)
            java.util.Map<TypedSpec, TypedSpec> rewritten = new java.util.IdentityHashMap<>();
            for (com.legend.compiler.spec.OrderedAsserts.Found f
                    : com.legend.compiler.spec.OrderedAsserts.found(statement, frameLetsSeen(typed, lets))) {
                rewritten.putIfAbsent(f.call(), orderFree(typed, f));
            }
            TypedSpec r = rewritten.isEmpty() ? statement : replaced(statement, rewritten);
            changed |= r != statement;
            out.add(r);
            lets.add(r);
        }
        return changed ? out : body;
    }

    /** An order-dependent assert's order-free form (S131): an {@code assertEquals} its {@code assertSameElements} twin,
     *  or a TDS's flattened cells against a literal golden compared as rows ({@link #asRows}); an
     *  {@code assert($a == $b)} the same twin; an {@code assertNotEquals}, which has no order-free twin in Pure, left as
     *  written, so lite's planner refuses it by name (none in the corpus or PCT, measured 2026-11-24). */
    private static TypedSpec orderFree(com.legend.TypedQuery typed, com.legend.compiler.spec.OrderedAsserts.Found f) {
        com.legend.compiler.spec.typed.TypedNativeCall call = f.call();
        return f.fn() == NativeFn.Verdict.ASSERT_EQUALS
                // a TDS's flattened cells against a literal golden: compared as rows (asRows); otherwise each
                // assertEquals overload its assertSameElements twin (the message, the formatted message, the message
                // function: step 4's review, M1), the typer choosing it
                ? java.util.Objects.requireNonNullElseGet(asRows(typed, call, f.side(), f.lets()),
                        () -> EngineSubstitutes.call(typed.context(),
                                com.legend.builtin.Pure.AT_ASSERTS_ASSERT_SAME_ELEMENTS, call.args(), call.pos()))
                : f.fn() == NativeFn.Verdict.ASSERT ? assertOfEqualsOrderFree(typed, call)
                : call;
    }

    /** {@code n} with each node of {@code by} (by identity) replaced by its value: a typed tree's generic replace. */
    private static TypedSpec replaced(TypedSpec n, java.util.Map<TypedSpec, TypedSpec> by) {
        TypedSpec r = by.get(n);
        return r != null ? r : n.mapChildren(k -> replaced(k, by));
    }

    /**
     * {@code lets} as the order rule reads them (piece 2A's spike, round 2): a let that answers an execution's envelope
     * ({@code Result}) and calls a user function anywhere in it (the corpus's {@code executeInternal(|firmProjected())},
     * inlined by the door to {@code execute(|eval(|firmGetAll()->project(...)))}) is read with its user calls inlined,
     * so its frame's query is in sight ({@code OrderView}'s execute rule) -- a user function is otherwise one value or a
     * call with no input to the rule, its order DEFINED, whatever its query reads. Every other let as it is. The lets the door's rewrite answers are never these:
     * they serve the order rule's decision alone (S131).
     */
    private static List<TypedSpec> frameLetsSeen(com.legend.TypedQuery typed, List<TypedSpec> lets) {
        List<TypedSpec> out = null;
        for (int i = 0; i < lets.size(); i++) {
            TypedSpec let = lets.get(i);
            if (let instanceof com.legend.compiler.spec.typed.TypedLet l
                    && answersAnEnvelope(l.value().info().type()) && callsAUserFunction(l.value())) {
                List<TypedSpec> inlined = new com.legend.compiler.spec.UserCallInliner(typed.specs())
                        .inlineBody(List.of(l.value()));
                if (out == null) {
                    out = new java.util.ArrayList<>(lets.subList(0, i));
                }
                out.add(new com.legend.compiler.spec.typed.TypedLet(l.name(), inlined.get(inlined.size() - 1),
                        l.info()));
            } else if (out != null) {
                out.add(let);
            }
        }
        return out == null ? lets : out;
    }

    /** Whether {@code n} calls a user function anywhere under it (a frame's query written through one). */
    private static boolean callsAUserFunction(TypedSpec n) {
        if (n instanceof com.legend.compiler.spec.typed.TypedUserCall) {
            return true;
        }
        for (TypedSpec c : n.children()) {
            if (callsAUserFunction(c)) {
                return true;
            }
        }
        return false;
    }

    /** Whether {@code t} is an execution's envelope, {@code Result}. */
    private static boolean answersAnEnvelope(Type t) {
        String result = com.legend.compiler.element.type.PlatformTypes.RESULT;
        return t instanceof Type.GenericType g && g.rawFqn().equals(result)
                || t instanceof Type.ClassType c && c.fqn().equals(result);
    }

    /** {@code assert($a == $b, ...)} one of whose sides has no defined order, as {@code assertSameElements($a, $b,
     *  ...)}: the comparison {@code assertEquals} makes, written with the operator, so the door reads it as it reads
     *  that assert (the user, 2026-11-27: "what I meant to ask about upstream is that when there is no sort order in
     *  upstream, we want to check multiset", then "Assert( == ) only if it's simple/easy"). The message's form is
     *  carried as it is (none, a text, a format and its values, a function): {@code assert} and
     *  {@code assertSameElements} take the same four, the typer choosing the twin. Only a {@code ==} standing
     *  directly in a test body's {@code assert}: a {@code ==} in a query keeps upstream's ordered meaning. */
    private static TypedSpec assertOfEqualsOrderFree(com.legend.TypedQuery typed,
            com.legend.compiler.spec.typed.TypedNativeCall call) {
        com.legend.compiler.spec.typed.TypedNativeCall equal =
                (com.legend.compiler.spec.typed.TypedNativeCall) call.args().get(0);
        List<TypedSpec> args = new java.util.ArrayList<>(equal.args());
        args.addAll(call.args().subList(1, call.args().size()));
        return EngineSubstitutes.call(typed.context(), com.legend.builtin.Pure.AT_ASSERTS_ASSERT_SAME_ELEMENTS, args,
                call.pos());
    }

    /** Upstream's {@code assertEquals} of a golden list and a TDS's flattened cells ({@code X.rows.values}, or
     *  {@code X.rows->map(r | $r.values)}) with no defined order, compared as ROWS (the user, 2026-11-25: "should we
     *  somehow tuple compare? Even if no real tuple type?" -- the table's row is the tuple): the golden's literal cells
     *  cut every {@code width} into a table literal of {@code X}'s columns, and the two tables compared as a multiset of
     *  rows with their columns checked ({@code assertSameElements} of two grids, the grid pair's arm). A cell moved
     *  between the rows of a wrong answer fails, where a pool of loose cells held. Each cell is re-spelled as it is
     *  written (a Float its written digits, a Decimal its plain text, a date its own text), never computed. Null --
     *  the pool of cells, Pure's element multiset -- where the shape does not hold: the golden not literal cells, not a
     *  whole number of rows, a cell whose type is not its column's, a String a table literal would read as null. */
    static com.legend.compiler.spec.typed.@com.legend.base.Nullable TypedSpec asRows(com.legend.TypedQuery typed,
            com.legend.compiler.spec.typed.TypedNativeCall call, int side, List<TypedSpec> lets) {
        TypedSpec relation = flattened(com.legend.compiler.spec.typed.Lets.bound(call.args().get(side), lets));
        if (relation == null || !(com.legend.compiler.spec.typed.Lets.bound(call.args().get(1 - side), lets)
                instanceof com.legend.compiler.spec.typed.TypedCollection golden)) {
            return null;
        }
        Type.RelationType schema = Type.schemaView(relation.info().type());
        if (schema == null || schema.columns().isEmpty() || !schema.dynamicColumns().isEmpty()) {
            return null;
        }
        int width = schema.columns().size();
        List<TypedSpec> cells = golden.elements();
        if (cells.isEmpty() || cells.size() % width != 0) {
            return null;
        }
        List<List<String>> rows = new java.util.ArrayList<>();
        boolean[] nullable = new boolean[width];
        for (int i = 0; i < cells.size(); i += width) {
            List<String> row = new java.util.ArrayList<>(width);
            for (int c = 0; c < width; c++) {
                String text = cellText(cells.get(i + c), schema.columns().get(c).type());
                if (text == null) {
                    return null;
                }
                nullable[c] |= text.isEmpty();
                row.add(text);
            }
            rows.add(row);
        }
        List<Type.Column> columns = new java.util.ArrayList<>(width);
        for (int c = 0; c < width; c++) {
            Type.Column col = schema.columns().get(c);
            columns.add(new Type.Column(col.name(), col.type(), nullable[c]
                    ? com.legend.compiler.element.type.Multiplicity.Bounded.ZERO_ONE
                    : com.legend.compiler.element.type.Multiplicity.Bounded.ONE));
        }
        TypedSpec table = new com.legend.compiler.spec.typed.TypedTds(rows, com.legend.compiler.element.type.ExprType.one(
                new Type.GenericType(com.legend.compiler.element.type.PlatformTypes.TDS_RELATION_CLASS,
                        List.of(new Type.RelationType(columns)))));
        List<TypedSpec> args = new java.util.ArrayList<>(call.args());
        args.set(side, relation);
        args.set(1 - side, table);
        return EngineSubstitutes.call(typed.context(), com.legend.builtin.Pure.AT_ASSERTS_ASSERT_SAME_ELEMENTS, args,
                call.pos());
    }

    /** The relation whose rows' cells {@code side} flattens, or null: {@code X.rows.values} is typed as the rows'
     *  access itself (the row type, many: the cells read row by row), or a {@code values} read over it, or
     *  {@code X.rows->map(r | $r.values)}. */
    private static com.legend.compiler.spec.typed.@com.legend.base.Nullable TypedSpec flattened(TypedSpec side) {
        if (side instanceof com.legend.compiler.spec.typed.TypedPropertyAccess rows && rows.property().equals("rows")
                && rows.info().type() instanceof Type.RelationType
                && !(rows.info().multiplicity() instanceof com.legend.compiler.element.type.Multiplicity.Bounded b
                        && b.upper() != null && b.upper() <= 1)) {
            return rows.source();
        }
        if (side instanceof com.legend.compiler.spec.typed.TypedPropertyAccess values && values.property().equals("values")
                && values.source() instanceof com.legend.compiler.spec.typed.TypedPropertyAccess rows
                && rows.property().equals("rows")) {
            return rows.source();
        }
        if (side instanceof com.legend.compiler.spec.typed.TypedMap map
                && map.source() instanceof com.legend.compiler.spec.typed.TypedPropertyAccess rows
                && rows.property().equals("rows") && map.mapper().parameters().size() == 1
                && !map.mapper().body().isEmpty()
                && map.mapper().body().get(map.mapper().body().size() - 1)
                        instanceof com.legend.compiler.spec.typed.TypedPropertyAccess values
                && values.property().equals("values")
                && values.source() instanceof com.legend.compiler.spec.typed.TypedVariable row
                && row.name().equals(map.mapper().parameters().get(0))) {
            return rows.source();
        }
        return null;
    }

    /** Whether a date literal is of a column's own kind: a day for a StrictDate column, a date-time (to the minute or
     *  finer) for a DateTime column, either for an abstract Date column. */
    private static boolean dateFits(com.legend.values.PureDateLiteral value, Type type) {
        boolean day = value instanceof com.legend.values.PureDateLiteral.StrictDate;
        boolean dateTime = value instanceof com.legend.values.PureDateLiteral.DateWithMinute
                || value instanceof com.legend.values.PureDateLiteral.DateWithSecond
                || value instanceof com.legend.values.PureDateLiteral.DateWithSubsecond;
        return type == Type.Primitive.STRICT_DATE ? day
                : type == Type.Primitive.DATE_TIME ? dateTime
                : type == Type.Primitive.DATE && (day || dateTime);
    }

    private static final java.util.regex.Pattern ISO_CELL = java.util.regex.Pattern.compile(
            "\\d{4}-\\d{2}-\\d{2}(T\\d{2}:\\d{2}(:\\d{2}(\\.\\d{1,6})?)?)?([+-]\\d{4}|Z)?");

    /** {@code cell}'s text in a table literal's column of {@code type}, as it is written; empty for a null cell; null
     *  where the cell is not a literal of the column's type or its text would read otherwise. */
    private static @com.legend.base.Nullable String cellText(TypedSpec cell, Type type) {
        return switch (cell) {
            case com.legend.compiler.spec.typed.TypedCString s -> type == Type.Primitive.STRING && !s.value().isEmpty()
                    && !s.value().equals("null") && !s.value().equals("TDSNull") ? s.value() : null;
            case com.legend.compiler.spec.typed.TypedCInteger i -> type == Type.Primitive.INTEGER
                    && !(i.value() instanceof java.math.BigInteger) ? i.value().toString() : null;
            case com.legend.compiler.spec.typed.TypedCFloat f -> type == Type.Primitive.FLOAT
                    ? (f.exact() != null ? f.exact().toPlainString() : Double.toString(f.value())) : null;
            case com.legend.compiler.spec.typed.TypedCDecimal d -> type == Type.Primitive.DECIMAL
                    || type instanceof Type.PrecisionDecimal ? d.value().toPlainString() : null;
            case com.legend.compiler.spec.typed.TypedCBoolean b -> type == Type.Primitive.BOOLEAN
                    ? Boolean.toString(b.value()) : null;
            // a date of the column's own kind (step 5a's review, H1, 2026-11-25): a day in a StrictDate column, a
            // date-time in a DateTime column, either in an abstract Date one -- a day is never a date-time (S399)
            case com.legend.compiler.spec.typed.TypedCDate d -> dateFits(d.value(), type)
                    && ISO_CELL.matcher(d.value().canonicalText()).matches() ? d.value().canonicalText() : null;
            default -> null;
        };
    }

    /** {@code body} with each order-dependent comparison of a golden text and a join of a list whose order the program
     *  does not define made explicitly order-free (B3 step 4's joins, pulled in with step 2b's deletion of S131's
     *  hidden multiset, 2026-11-24): an {@code assertEquals} or {@code assertSameElements} whose one side is a golden
     *  written as String literals (or a one-element list of one) and whose other is {@code L->joinStrings(sep)} or
     *  {@code L->makeString(sep)} with a literal separator, {@code L} a list of Strings with no defined order (a store or
     *  frame read with no sort: {@code OrderView.INCIDENTAL}), becomes {@code assertSameElements} of the golden's pieces
     *  between separators and {@code L} itself. Upstream's judge compared the two texts' tokens as a multiset there
     *  (register S131's "a join's tokens"); lite's judge compares the two lists. The body itself where nothing is
     *  rewritten. */
    static List<TypedSpec> joinsOrderFree(com.legend.TypedQuery typed, List<TypedSpec> body) {
        List<TypedSpec> out = new java.util.ArrayList<>(body.size());
        List<TypedSpec> lets = new java.util.ArrayList<>();
        boolean changed = false;
        for (TypedSpec statement : body) {
            TypedSpec r = joinOrderFree(typed, statement, lets);
            changed |= r != statement;
            out.add(r);
            lets.add(r);
        }
        return changed ? out : body;
    }

    private static TypedSpec joinOrderFree(com.legend.TypedQuery typed, TypedSpec n, List<TypedSpec> lets) {
        if (n instanceof com.legend.compiler.spec.typed.TypedNativeCall call && call.args().size() == 2) {
            NativeFn.Verdict fn = NativeFn.Verdict.of(Calls.calleeIdOf(n)).orElse(null);
            if (fn == NativeFn.Verdict.ASSERT_EQUALS || fn == NativeFn.Verdict.ASSERT_SAME_ELEMENTS) {
                for (int side = 0; side < 2; side++) {
                    String golden = literalText(com.legend.compiler.spec.typed.Lets.bound(call.args().get(1 - side), lets));
                    // the join where it stands, or the let it is bound to (`let res = L->makeString(','); assertEquals(
                    // golden, $res)`: the corpus's testQualifierWithForkAndOrWithInline)
                    TypedSpec joined = com.legend.compiler.spec.typed.Lets.bound(call.args().get(side), lets);
                    TypedSpec list = unorderedJoined(joined, lets);
                    // an empty golden is left as written (an empty list joins to '' but '' splits to one piece); a
                    // list moved from its let to the assert is never moved past a write (the review of step 2b's M2,
                    // 2026-11-24). A separator inside a value is a known narrowing: the golden's pieces are compared
                    // with the list's values, where upstream split both texts
                    if (golden == null || list == null || golden.isEmpty()
                            || joined != call.args().get(side) && writesSince(call.args().get(side), lets, typed)) {
                        continue;
                    }
                    String sep = ((com.legend.compiler.spec.typed.TypedCString)
                            ((com.legend.compiler.spec.typed.TypedNativeCall) joined).writtenArgs().get(1)).value();
                    if (sep.isEmpty()) {
                        continue;
                    }
                    List<com.legend.protocol.spec.ValueSpecification> pieces = new java.util.ArrayList<>();
                    for (String piece : golden.split(java.util.regex.Pattern.quote(sep), -1)) {
                        pieces.add(new com.legend.protocol.spec.CString(piece));
                    }
                    TypedSpec tokens = typed.specs().typeExpression(new com.legend.protocol.spec.PureCollection(pieces));
                    List<TypedSpec> args = side == 0 ? List.of(list, tokens) : List.of(tokens, list);
                    return EngineSubstitutes.call(typed.context(), List.of(com.legend.model.FunctionId.of(
                            com.legend.builtin.Pure.ASSERT_SAME_ELEMENTS__ANY_MANY__ANY_MANY)), args, call.pos());
                }
            }
        }
        List<TypedSpec> kids = n.children();
        List<TypedSpec> rebuilt = new java.util.ArrayList<>(kids.size());
        boolean changed = false;
        for (TypedSpec k : kids) {
            TypedSpec r = joinOrderFree(typed, k, lets);
            changed |= r != k;
            rebuilt.add(r);
        }
        return changed ? n.withChildren(rebuilt) : n;
    }

    /** Whether {@code list} maps a table's rows each to a bare cell read -- {@code $t.rows->map(r | <r's column>)}, the
     *  typed form of {@code columnValues} and of a getter with a literal column name: the column read itself, the read
     *  under the cell's {@code trustOne}, or the TDSNull-if-empty guard ({@code TdsDesugars}' three forms). A computed
     *  element ({@code $r.getString('a') + ' ' + ...}) is not one. */
    private static boolean cellReads(TypedSpec list) {
        if (!(list instanceof com.legend.compiler.spec.typed.TypedMap map)
                || !(map.source() instanceof com.legend.compiler.spec.typed.TypedPropertyAccess rows)
                || !rows.property().equals("rows")
                || !(map.mapper() instanceof com.legend.compiler.spec.typed.TypedLambda fn) || fn.body().isEmpty()
                || fn.parameters().size() != 1) {
            return false;
        }
        TypedSpec cell = fn.body().get(fn.body().size() - 1);
        if (cell instanceof com.legend.compiler.spec.typed.TypedIf) {
            return true;   // the TDSNull-if-empty guard over the cell
        }
        // the cell under its trustOne or its text, as written: an edition's word argument dropped (legend-engine's
        // edition writes a cell's text as cellTextWritingEmpty(cell, word), L4 of the one-edition program)
        if (cell instanceof com.legend.compiler.spec.typed.TypedNativeCall c && c.writtenArgs().size() == 1) {
            cell = c.writtenArgs().get(0);
        }
        return cell instanceof com.legend.compiler.spec.typed.TypedPropertyAccess pa
                && pa.source() instanceof com.legend.compiler.spec.typed.TypedVariable row
                && row.name().equals(fn.parameters().get(0));
    }

    /** Whether a statement after the let {@code variable} is bound to (and before the assert) writes. */
    private static boolean writesSince(TypedSpec variable, List<TypedSpec> lets, com.legend.TypedQuery typed) {
        if (!(variable instanceof com.legend.compiler.spec.typed.TypedVariable v)) {
            return false;
        }
        int at = -1;
        for (int i = lets.size() - 1; i >= 0 && at < 0; i--) {
            if (lets.get(i) instanceof com.legend.compiler.spec.typed.TypedLet l && l.name().equals(v.name())) {
                at = i;
            }
        }
        java.util.Map<com.legend.model.FunctionId, Boolean> memo = new java.util.HashMap<>();
        for (int i = at + 1; i < lets.size(); i++) {
            if (com.legend.compiler.spec.StatementEffects.containsEffect(lets.get(i), typed.specs(), memo)) {
                return true;
            }
        }
        return false;
    }

    /** The list {@code e} joins -- {@code L->joinStrings(sep)} or {@code L->makeString(sep)}, a literal separator, a
     *  list of Strings whose order the program does not define -- or null. */
    private static @com.legend.base.Nullable TypedSpec unorderedJoined(TypedSpec e, List<TypedSpec> lets) {
        // as the code wrote it: legend-engine's edition writes L->makeString(sep) as makeStringWritingEmpty(L, sep,
        // word) (L4 of the one-edition program, 2026-12-02; until 2026-12-03 this read the call's own name and
        // arguments, so the rewrite stopped firing at legend-engine's door and 48 of the corpus's asserts went back to
        // comparing a join's text in order -- the corpus's edge golden net, PR #148's CI)
        if (!(e instanceof com.legend.compiler.spec.typed.TypedNativeCall j) || j.writtenArgs().size() != 2
                || !(j.writtenArgs().get(1) instanceof com.legend.compiler.spec.typed.TypedCString)) {
            return null;
        }
        String name = j.writtenName();
        if (!name.equals(com.legend.compiler.element.type.PlatformTypes.STRING_JOIN_STRINGS)
                && !name.equals(com.legend.compiler.element.type.PlatformTypes.STRING_MAKE_STRING)) {
            return null;
        }
        TypedSpec list = j.writtenArgs().get(0);
        // a list of bare table-cell reads ({@code columnValues}, {@code rows->map(r | $r.get('c'))}) is left as written:
        // a cell may be TDSNull, which a join writes as its text and a list holds as no value (the corpus's
        // testProjectionWithEnumQualifierParameter)
        boolean strings = list.info().type() == Type.Primitive.STRING && !cellReads(list);
        return strings && com.legend.compiler.spec.OrderView.of(list, lets) == com.legend.compiler.spec.OrderView.INCIDENTAL
                ? list : null;
    }

    /** {@code body} with each relation an {@code assertSize} or {@code assertNotEmpty} counts replaced by ONE value
     *  (S137); the body itself where nothing is rewritten. */
    static List<TypedSpec> countedAsOne(List<TypedSpec> body) {
        List<TypedSpec> out = new java.util.ArrayList<>(body.size());
        boolean changed = false;
        for (TypedSpec statement : body) {
            TypedSpec r = asOne(statement);
            changed |= r != statement;
            out.add(r);
        }
        return changed ? out : body;
    }

    /** {@code body} with each {@code assertJsonStringsEqual}'s expected text cleaned of json-simple's stray trailing
     *  quote (S144, above); the body itself where nothing is rewritten. */
    static List<TypedSpec> jsonGoldensCleaned(List<TypedSpec> body) {
        List<TypedSpec> out = new java.util.ArrayList<>(body.size());
        boolean changed = false;
        for (TypedSpec statement : body) {
            TypedSpec r = cleaned(statement);
            changed |= r != statement;
            out.add(r);
        }
        return changed ? out : body;
    }

    private static TypedSpec cleaned(TypedSpec n) {
        List<TypedSpec> kids = n.children();
        List<TypedSpec> rebuilt = new java.util.ArrayList<>(kids.size());
        boolean changed = false;
        for (TypedSpec k : kids) {
            TypedSpec r = cleaned(k);
            changed |= r != k;
            rebuilt.add(r);
        }
        TypedSpec node = changed ? n.withChildren(rebuilt) : n;
        if (node instanceof com.legend.compiler.spec.typed.TypedNativeCall call
                && NativeFn.Verdict.of(Calls.calleeIdOf(node)).orElse(null) == NativeFn.Verdict.ASSERT_JSON_STRINGS_EQUAL
                && !call.args().isEmpty()) {
            TypedSpec expected = call.args().get(0);
            List<com.legend.compiler.spec.typed.TypedCString> pieces = new java.util.ArrayList<>();
            if (!literalPieces(expected, pieces) || pieces.isEmpty()) {
                return node;   // not written as literals: the judge reads it as it is
            }
            StringBuilder text = new StringBuilder();
            pieces.forEach(p -> text.append(p.value()));
            if (text.isEmpty() || text.charAt(text.length() - 1) != '"' || strict(text.toString())
                    || !strict(text.substring(0, text.length() - 1))) {
                return node;   // strict JSON reads it, or the quote is not the only difference: the judge decides
            }
            // the piece that holds the text's last character: the last one that is not empty (the review of B3 step
            // 2's L1, 2026-11-24: a trailing '' was trimmed past its start)
            com.legend.compiler.spec.typed.TypedCString last = null;
            for (int i = pieces.size() - 1; i >= 0 && last == null; i--) {
                if (!pieces.get(i).value().isEmpty()) {
                    last = pieces.get(i);
                }
            }
            if (last == null) {
                return node;
            }
            com.legend.compiler.spec.typed.TypedCString trimmed = new com.legend.compiler.spec.typed.TypedCString(
                    last.value().substring(0, last.value().length() - 1), last.info());
            List<TypedSpec> args = new java.util.ArrayList<>(call.args());
            args.set(0, replaced(expected, last, trimmed));
            return call.withChildren(args);
        }
        return node;
    }

    /** {@code e}'s text where it is written as String literals -- one, or joined by {@code +}, or a one-element list
     *  of such -- else null (the lift's golden, {@link UpstreamPrints}). */
    static @com.legend.base.Nullable String literalText(TypedSpec e) {
        TypedSpec s = e instanceof com.legend.compiler.spec.typed.TypedCollection c && c.children().size() == 1
                ? c.children().get(0) : e;
        List<com.legend.compiler.spec.typed.TypedCString> pieces = new java.util.ArrayList<>();
        if (s instanceof com.legend.compiler.spec.typed.TypedCollection || !literalPieces(s, pieces)) {
            return null;
        }
        StringBuilder text = new StringBuilder();
        pieces.forEach(p -> text.append(p.value()));
        return text.toString();
    }

    /** Whether {@code e} is String literals alone -- one, or joined by {@code +} -- each added to {@code pieces} in
     *  order. */
    private static boolean literalPieces(TypedSpec e, List<com.legend.compiler.spec.typed.TypedCString> pieces) {
        if (e instanceof com.legend.compiler.spec.typed.TypedCString s) {
            pieces.add(s);
            return true;
        }
        boolean joins = e instanceof com.legend.compiler.spec.typed.TypedNativeCall n
                && com.legend.compiler.element.type.PlatformTypes.isPlus(n.callee().qualifiedName());
        if (!joins && !(e instanceof com.legend.compiler.spec.typed.TypedCollection)) {
            return false;
        }
        for (TypedSpec k : e.children()) {
            if (!literalPieces(k, pieces)) {
                return false;
            }
        }
        return true;
    }

    /** {@code e} with the literal {@code old} (by identity) replaced by {@code now}. */
    private static TypedSpec replaced(TypedSpec e, TypedSpec old, TypedSpec now) {
        if (e == old) {
            return now;
        }
        List<TypedSpec> kids = e.children();
        List<TypedSpec> rebuilt = new java.util.ArrayList<>(kids.size());
        boolean changed = false;
        for (TypedSpec k : kids) {
            TypedSpec r = replaced(k, old, now);
            changed |= r != k;
            rebuilt.add(r);
        }
        return changed ? e.withChildren(rebuilt) : e;
    }

    /** Whether strict JSON, lite's own grammar, reads {@code text}. */
    private static boolean strict(String text) {
        try {
            com.legend.testexecutionplan.JudgeJson.STRICT.read(text);
            return true;
        } catch (IllegalStateException refused) {
            return false;
        }
    }

    private static TypedSpec asOne(TypedSpec n) {
        List<TypedSpec> kids = n.children();
        List<TypedSpec> rebuilt = new java.util.ArrayList<>(kids.size());
        boolean changed = false;
        for (TypedSpec k : kids) {
            TypedSpec r = asOne(k);
            changed |= r != k;
            rebuilt.add(r);
        }
        TypedSpec node = changed ? n.withChildren(rebuilt) : n;
        NativeFn.Verdict fn = NativeFn.Verdict.of(Calls.calleeIdOf(node)).orElse(null);
        if (node instanceof com.legend.compiler.spec.typed.TypedNativeCall call
                && (fn == NativeFn.Verdict.ASSERT_SIZE || fn == NativeFn.Verdict.ASSERT_NOT_SIZE
                        || fn == NativeFn.Verdict.ASSERT_EMPTY || fn == NativeFn.Verdict.ASSERT_NOT_EMPTY)
                && !call.args().isEmpty() && Type.isRelation(call.args().get(0).info().type())) {
            if (!com.legend.compiler.element.type.Multiplicity.Bounded.ONE.equals(call.args().get(0).info().multiplicity())) {
                // upstream counts each relation the collection holds: one relation is one value; any other
                // multiplicity is refused by name, never rewritten to a count it does not have (the review of B3 step
                // 2's L2, 2026-11-24)
                throw new com.legend.error.ModelException(com.legend.error.LegendCompileException.Phase.TYPE,
                        fn.bareName() + " over a collection of relations ("
                                + call.args().get(0).info().multiplicity().text() + "): upstream counts the relations it"
                                + " holds, which the compatibility door does not rewrite; say what the test means with"
                                + " size()");
            }
            if (fn == NativeFn.Verdict.ASSERT_EMPTY) {
                throw new com.legend.error.ModelException(com.legend.error.LegendCompileException.Phase.TYPE,
                        "assertEmpty over a relation: upstream counts the relation as ONE value, so it fails with a"
                                + " message printing the relation itself, which lite does not spell; say"
                                + " assertEquals(0, $relation->size())");
            }
            List<TypedSpec> args = new java.util.ArrayList<>(call.args());
            args.set(0, new com.legend.compiler.spec.typed.TypedCInteger(1L,
                    com.legend.compiler.element.type.ExprType.one(Type.Primitive.INTEGER)));
            return call.withChildren(args);
        }
        return node;
    }
}
