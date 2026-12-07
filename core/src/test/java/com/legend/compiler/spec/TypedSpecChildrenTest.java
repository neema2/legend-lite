package com.legend.compiler.spec;

import com.legend.compiler.element.type.ExprType;
import com.legend.Compiler;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.element.TypedFunction;
import com.legend.compiler.element.type.Multiplicity;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.FoldStrategy;
import com.legend.compiler.spec.typed.TypedAggCol;
import com.legend.compiler.spec.typed.TypedEnumValue;
import com.legend.compiler.spec.typed.TypedFuncCol;
import com.legend.compiler.spec.typed.TypedGraphTree;
import com.legend.compiler.spec.typed.TypedGroupBy;
import com.legend.compiler.spec.typed.TypedLambda;
import com.legend.compiler.spec.typed.TypedOver;
import com.legend.compiler.spec.typed.TypedPackageableRef;
import com.legend.compiler.spec.typed.TypedRename;
import com.legend.compiler.spec.typed.TypedSort;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedVariable;
import com.legend.values.PureDateLiteral;
import com.legend.values.PureTimeLiteral;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Constructor;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.RecordComponent;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code TypedSpec.children()} completeness: for EVERY permitted HIR node, every
 * {@code TypedSpec} reachable through its record components (directly, through
 * {@code List}/{@code Optional}, or through the composite carriers
 * {@code TypedFuncCol}/{@code TypedAggCol}/{@code GroupKey}) must appear in
 * {@code children()}. This is the residual risk the abstract method can't catch:
 * the compiler forces every node to IMPLEMENT {@code children()}, but a node that
 * forgets one of its own sub-expressions would silently break every traversal
 * (callee collection, future lowering walks). Built by reflection so a NEW node
 * is covered automatically.
 */
class TypedSpecChildrenTest {

    private static final ModelContext CTX = Compiler.compileModel("");

    /** Every node type: TypedSpec's permitted subclasses, flattened through its
     *  sealed sub-interfaces (TypedRelationOp) — an interface is a KIND of node,
     *  its records are the nodes, and none may drop out of these checks. */
    static final List<Class<?>> NODES = nodes(TypedSpec.class);

    private static List<Class<?>> nodes(Class<?> sealed) {
        List<Class<?>> out = new ArrayList<>();
        for (Class<?> c : sealed.getPermittedSubclasses()) {
            if (c.isInterface()) {
                out.addAll(nodes(c));
            } else {
                out.add(c);
            }
        }
        return out;
    }

    @Test
    void everyNodeIsARecordReachedOnce() {
        // the flattening loses and duplicates nothing
        assertTrue(NODES.stream().allMatch(Class::isRecord), "a TypedSpec node that is not a record");
        assertTrue(NODES.size() == new java.util.HashSet<>(NODES).size(), "a node reached twice");
    }

    /**
     * The components a node carries and deliberately does not walk, by node and component name. RULED by the user 2026-12-04, "Hmm okay" (piece 1's batch 2, B1, B6, B7, said after "Sounds like we didn't build the referee correctly?"; the referee is one item of the list of record)
     * (the one-seam program's build 1, 2026-12-04: a new entry, the list was empty): an assert a compatibility door
     * hands to its edge ({@code TypedJudgedAtEdge}) carries the sides the edge reads at the verdict and the lets written
     * for them alone, and they are not its children -- the orchestrator's amendment 2 to build 1 ("a generic node,
     * carried sides not walked"), measured by spike E's stage 3c: walked, a query the assert's rows read read as the
     * statement's own and 21 bodies' class changed. Its compared sides are its children and are checked here.
     */
    static final java.util.Map<String, java.util.Set<String>> NOT_WALKED = java.util.Map.of(
            "TypedJudgedAtEdge", java.util.Set.of("carried", "carriedLets"));

    @Test
    void everyNodesChildrenCoverItsTypedSpecComponents() throws Exception {
        List<String> failures = new ArrayList<>();
        for (Class<?> node : NODES) {
            TypedSpec instance = (TypedSpec) build(node);
            var expected = new ArrayList<TypedSpec>();
            for (RecordComponent rc : node.getRecordComponents()) {
                if (NOT_WALKED.getOrDefault(node.getSimpleName(), java.util.Set.of()).contains(rc.getName())) {
                    continue;
                }
                collectTypedSpecs(rc.getAccessor().invoke(instance), expected);
            }
            var children = new IdentityHashMap<TypedSpec, Boolean>();
            instance.children().forEach(c -> children.put(c, true));
            for (TypedSpec want : expected) {
                if (!children.containsKey(want)) {
                    failures.add(node.getSimpleName() + " omits a "
                            + want.getClass().getSimpleName() + " component from children()");
                }
            }
        }
        assertTrue(failures.isEmpty(), String.join("\n", failures));
    }

    @Test
    void withChildrenRoundTripsEveryVariant() throws Exception {
        // T2.1: withChildren is children()'s exact inverse — rebuilding a
        // node from its own children yields an EQUAL node, for every
        // variant the sealed interface permits.
        List<String> failures = new ArrayList<>();
        for (Class<?> node : NODES) {
            TypedSpec instance = (TypedSpec) build(node);
            TypedSpec rebuilt = instance.withChildren(instance.children());
            if (!instance.equals(rebuilt)) {
                failures.add(node.getSimpleName()
                        + " withChildren(children()) != this:\n  was "
                        + instance + "\n  got " + rebuilt);
            }
        }
        assertTrue(failures.isEmpty(), String.join("\n", failures));
    }

    /** A checked constraint with no {@code ~message} contributes its predicate alone (stage B's B2b S3, 2026-11-24):
     *  constraints with and without one, mixed, rebuild each lambda in its own place. */
    @Test
    void aCheckedConstraintWithNoMessageContributesItsPredicateAlone() throws Exception {
        java.util.function.Function<String, TypedFuncCol> col =
                v -> new TypedFuncCol(v, new TypedLambda(List.of(v), List.of(leaf()), one()));
        var graph = new com.legend.compiler.spec.typed.TypedSerializeGraph(leaf(), "r", List.of(), List.of(), false,
                false, null, one(), false, List.of(), List.of(), null, false, List.of(
                        new com.legend.compiler.spec.typed.TypedSerializeGraph.CheckedConstraint("c1", col.apply("p1"),
                                col.apply("m1"), "Error", "t::C"),
                        new com.legend.compiler.spec.typed.TypedSerializeGraph.CheckedConstraint("c2", col.apply("p2"),
                                null, "Error", "t::C"),
                        new com.legend.compiler.spec.typed.TypedSerializeGraph.CheckedConstraint("c3", col.apply("p3"),
                                col.apply("m3"), "Warn", "t::C")));
        List<TypedSpec> kids = graph.children();
        // the source, then c1's predicate and message, c2's predicate, c3's predicate and message
        org.junit.jupiter.api.Assertions.assertEquals(6, kids.size());
        org.junit.jupiter.api.Assertions.assertEquals(graph, graph.withChildren(kids));
        List<TypedSpec> moved = new ArrayList<>(kids);
        TypedLambda other = new TypedLambda(List.of("z"), List.of(leaf()), one());
        moved.set(5, other);
        var rebuilt = (com.legend.compiler.spec.typed.TypedSerializeGraph) graph.withChildren(moved);
        var constraints = java.util.Objects.requireNonNull(rebuilt.checkedConstraints());
        org.junit.jupiter.api.Assertions.assertNull(constraints.get(1).message());
        org.junit.jupiter.api.Assertions.assertEquals(other,
                java.util.Objects.requireNonNull(constraints.get(2).message()).fn());
    }

    @Test
    void withChildrenRejectsArityDrift() throws Exception {
        // a dropped or extra child must throw, never rebuild skewed.
        // VARIABLE-ARITY variants are exempt BY DESIGN: their children ARE
        // the whole list (call args, collection elements, lambda body,
        // milestoning dates) and a count change is a legitimate rewrite.
        var variableArity = java.util.Set.of("TypedNativeCall", "TypedUserCall",
                "TypedCollection", "TypedLambda", "TypedGetAll");
        List<String> silent = new ArrayList<>();
        for (Class<?> node : NODES) {
            if (variableArity.contains(node.getSimpleName())) {
                continue;
            }
            TypedSpec instance = (TypedSpec) build(node);
            var kids = new ArrayList<TypedSpec>(instance.children());
            kids.add(instance);   // one extra child
            try {
                instance.withChildren(kids);
                silent.add(node.getSimpleName());
            } catch (RuntimeException expected) {
                // loud is the contract — guard or cast, never silence
            }
        }
        assertTrue(silent.isEmpty(),
                "variants that silently accepted arity drift: " + silent);
    }

    /** Flatten a component value into the TypedSpecs it carries. */
    private static void collectTypedSpecs(Object value, List<TypedSpec> out) {
        switch (value) {
            case null -> { }
            case TypedSpec ts -> out.add(ts);
            case List<?> l -> l.forEach(e -> collectTypedSpecs(e, out));
            case Optional<?> o -> o.ifPresent(e -> collectTypedSpecs(e, out));
            case java.util.Map<?, ?> m -> m.values().forEach(e -> collectTypedSpecs(e, out));
            case TypedFuncCol fc -> out.add(fc.fn());
            case TypedAggCol ac -> {
                out.add(ac.map());
                out.add(ac.reduce());
            }
            case TypedGroupBy.GroupKey gk -> gk.fn().ifPresent(out::add);
            case FoldStrategy.MapReduce mr -> {
                out.add(mr.transform());
                out.add(mr.reducer());
            }
            default -> { }   // names, types, flags, info — not expression children
        }
    }

    // ==================== generic dummy-instance builder ====================

    private static Object build(Class<?> record) throws Exception {
        RecordComponent[] rcs = record.getRecordComponents();
        Class<?>[] types = new Class<?>[rcs.length];
        Object[] args = new Object[rcs.length];
        for (int i = 0; i < rcs.length; i++) {
            types[i] = rcs[i].getType();
            args[i] = dummy(rcs[i].getType(), rcs[i].getGenericType());
        }
        Constructor<?> ctor = record.getDeclaredConstructor(types);
        ctor.setAccessible(true);
        return ctor.newInstance(args);
    }

    private static Object dummy(Class<?> type, java.lang.reflect.Type generic) throws Exception {
        if (type == List.class) {
            return List.of(dummyOfGenericArg(generic, 0));
        }
        if (type == Optional.class) {
            return Optional.of(dummyOfGenericArg(generic, 0));
        }
        if (type == java.util.Map.class) {
            return java.util.Map.of("k", dummyOfGenericArg(generic, 1));
        }
        if (type == java.util.Set.class) {
            return java.util.Set.of(dummyOfGenericArg(generic, 0));
        }
        if (type == TypedSpec.class) {
            return leaf();
        }
        if (type == TypedFunction.class) {
            return CTX.findFunction("meta::pure::functions::collection::size").get(0);   // any real native signature
        }
        if (type == TypedLambda.class) {
            return new TypedLambda(List.of("x"), List.of(leaf()), one());
        }
        if (type == TypedEnumValue.class) {
            return new TypedEnumValue("test::E", "V", one());
        }
        if (type == TypedPackageableRef.class) {
            return new TypedPackageableRef("test::P", one());
        }
        if (type == TypedOver.class) {
            return new TypedOver(List.of("c"), List.of(), Optional.empty(), one());
        }
        if (type == TypedFuncCol.class) {
            return new TypedFuncCol("c", (TypedLambda) dummy(TypedLambda.class, null));
        }
        // the store writes (2026-10-18, the writes design's leg 2): the table a write names, the columns an update
        // sets and the keys a merge reads, each a typed child of its node
        if (type == com.legend.compiler.spec.typed.TypedTableReference.class) {
            return new com.legend.compiler.spec.typed.TypedTableReference("test::DB", "T", one());
        }
        if (type == com.legend.compiler.spec.typed.TypedFuncColSpecArray.class) {
            return new com.legend.compiler.spec.typed.TypedFuncColSpecArray(
                    List.of((TypedFuncCol) dummy(TypedFuncCol.class, null)), one());
        }
        if (type == com.legend.compiler.spec.typed.TypedColSpecArray.class) {
            return new com.legend.compiler.spec.typed.TypedColSpecArray(List.of("c"), one());
        }
        if (type == com.legend.compiler.spec.typed
                .TypedSerializeGraph.SubTypePatch.class) {
            // patch leaves + member witness surface through children()
            return new com.legend.compiler.spec.typed.TypedSerializeGraph
                    .SubTypePatch("t::Sub",
                            java.util.List.of((TypedFuncCol) dummy(
                                    TypedFuncCol.class, null)),
                            (TypedFuncCol) dummy(TypedFuncCol.class, null),
                            java.util.List.of(
                                    (com.legend.compiler.spec.typed
                                            .TypedSerializeGraph.Child)
                                    dummy(com.legend.compiler.spec.typed
                                            .TypedSerializeGraph.Child.class,
                                            null)));
        }
        if (type == com.legend.compiler.spec.typed.TypedSerializeGraph.Child.class) {
            // The child's envelope IS a TypedSpec — surfaced through
            // children() via c.node(); the coverage walk sees it there.
            return new com.legend.compiler.spec.typed.TypedSerializeGraph.Child("p",
                    new com.legend.compiler.spec.typed.TypedSerializeGraph(
                            (com.legend.compiler.spec.typed.TypedSpec) dummy(
                                    com.legend.compiler.spec.typed.TypedSpec.class, null),
                            "r", java.util.List.of(), java.util.List.of(), false, one()));
        }
        if (type == com.legend.compiler.spec.typed
                .TypedSerializeGraph.CheckedConstraint.class) {
            // predicate + message lambdas surface through children()
            return new com.legend.compiler.spec.typed.TypedSerializeGraph
                    .CheckedConstraint("c",
                            (TypedFuncCol) dummy(TypedFuncCol.class, null),
                            (TypedFuncCol) dummy(TypedFuncCol.class, null),
                            "Error", "t::C");
        }
        if (type == TypedAggCol.class) {
            return new TypedAggCol("c", (TypedLambda) dummy(TypedLambda.class, null),
                    (TypedLambda) dummy(TypedLambda.class, null), java.util.List.of());
        }
        if (type == TypedGroupBy.GroupKey.class) {
            return new TypedGroupBy.GroupKey("c",
                    Optional.of((TypedLambda) dummy(TypedLambda.class, null)));
        }
        if (type == TypedSort.TypedSortKey.class) {
            return new TypedSort.TypedSortKey("c", true, null);
        }
        if (type == TypedRename.ColRename.class) {
            return new TypedRename.ColRename("a", "b");
        }
        if (type == TypedGraphTree.class) {
            return new TypedGraphTree("p", List.of());
        }
        if (type == FoldStrategy.class) {
            return new FoldStrategy.MapReduce(dummyLambda(), dummyLambda());
        }
        if (type == PureDateLiteral.class) {
            return new PureDateLiteral.StrictDate(2020, 1, 1);
        }
        if (type == com.legend.compiler.spec.typed.WindowFrame.class) {
            return new com.legend.compiler.spec.typed.WindowFrame(
                    com.legend.compiler.spec.typed.WindowFrame.Kind.ROWS,
                    new com.legend.compiler.spec.typed.WindowFrame.Bound
                            .UnboundedPreceding(),
                    new com.legend.compiler.spec.typed.WindowFrame.Bound
                            .CurrentRow());
        }
        if (type == PureTimeLiteral.class) {
            return new PureTimeLiteral.TimeWithMinute(10, 30);
        }
        if (type == ExprType.class) {
            return one();
        }
        if (type == com.legend.compiler.spec.typed.Evaluation.class) {
            return com.legend.compiler.spec.typed.Evaluation.synthesized();
        }
        if (type == Object.class) {
            // a node's source node (TypedUserCall.origin), compared by identity
            return new Object();
        }
        if (type == Type.class) {
            return Type.Primitive.INTEGER;
        }
        if (type == Multiplicity.class) {
            return Multiplicity.Bounded.ONE;
        }
        if (type == String.class) {
            return "x";
        }
        if (type == BigDecimal.class) {
            return BigDecimal.ONE;
        }
        if (type.isEnum()) {
            return type.getEnumConstants()[0];
        }
        if (type == boolean.class || type == Boolean.class) {
            return true;
        }
        if (type == long.class || type == Long.class || type == Number.class) {
            return 1L;
        }
        if (type == int.class || type == Integer.class) {
            return 1;
        }
        if (type == double.class || type == Double.class) {
            return 1.0;
        }
        if (type == com.legend.compiler.spec.typed.TypedMatchRuntime.Arm.class) {
            return new com.legend.compiler.spec.typed.TypedMatchRuntime.Arm(
                    "test::T", "p", leaf());
        }
        if (type == com.legend.compiler.spec.typed.ExecutionContext.CsvSetup.class) {
            return new com.legend.compiler.spec.typed.ExecutionContext.CsvSetup("csv", null);
        }
        if (type == com.legend.compiler.spec.typed.ExecutionContext.class) {
            return com.legend.compiler.spec.typed.ExecutionContext.NONE;
        }
        if (type == com.legend.compiler.spec.typed.TypedNavigate.Route.class) {
            // legacy routes as composition: a route's target, rows and
            // condition are expression children (children() carries them)
            return new com.legend.compiler.spec.typed.TypedNavigate.Route(leaf(), leaf(),
                    (com.legend.compiler.spec.typed.TypedLambda) dummy(
                            com.legend.compiler.spec.typed.TypedLambda.class, null),
                    List.of("COL"), List.of("__route0_0"));
        }
        if (type == com.legend.protocol.SourceInfo.class) {
            // the span component (TypedNativeCall.pos — Phase 4)
            return new com.legend.protocol.SourceInfo("test.pure", 1, 1, 1, 2);
        }
        if (type == com.legend.protocol.spec.ValueSpecification.class) {
            // TypedTestDataGen.params (TDG lane S2): captured PROTOCOL
            // arguments — opaque payload, not typed children
            return new com.legend.protocol.spec.CString("d", null, false);
        }
        if (type == com.legend.protocol.spec.LambdaFunction.class) {
            // TypedCsvCensus.query (TDG lane S1): the carrier's captured
            // PROTOCOL lambda — opaque payload, not a typed child
            return new com.legend.protocol.spec.LambdaFunction(
                    java.util.List.of(), java.util.List.of(), null);
        }
        // a format the type-checker writes on a node (TypedTestDataGen#timestampText, 2026-12-03: the one-seam audit, a
        // boolean until then)
        if (type == com.legend.sql.DateFmt.class) {
            return com.legend.sql.DateFmt.Part.YEAR4;
        }
        if (type == com.legend.sql.SqlQuery.class) {
            // TypedFrameRef.plan (leg 3.4 step 2): the planned frame's SQL —
            // a lowered artifact the reference carries, not a typed child
            return com.legend.sql.SqlSelect.starOf(
                    new com.legend.sql.SqlSource.Table("T", "t0", List.of(), false, java.util.Map.of(), com.legend.sql.NameQuoting.BARE));
        }
        if (type == com.legend.sql.SqlDdl.ColumnType.class) {
            // TypedTableReference.storedTypes (store types, step 3): a column's
            // declared store type — a value, not a typed child
            return new com.legend.sql.SqlDdl.ColumnType.Plain(com.legend.sql.SqlDdl.ColumnType.Kind.OTHER);
        }
        if (type == com.legend.compiler.spec.typed.TypedTds.Parameter.class) {
            // TypedTds.parameters (the test-is-the-product plan's M3f, 2026-10-31): a cell bound when the plan runs --
            // a value, not a typed child
            return new com.legend.compiler.spec.typed.TypedTds.Parameter(0, 0, "#stamp0");
        }
        if (type == com.legend.compiler.spec.typed.TypedPrinted.Print.class) {
            // TypedPrinted.print (the edition program's step 8, part A, 2026-11-30): the door's record of a print, the
            // edge's data the compiler carries and never reads -- a value, not a typed child
            return new com.legend.compiler.spec.typed.TypedPrinted.Print() { };
        }
        if (type == com.legend.compiler.spec.typed.TypedJudgedAtEdge.Judgment.class) {
            // TypedJudgedAtEdge.judgment (the one-seam program's build 1, 2026-12-04): the door's record of an assert
            // it hands to its edge, which the compiler and the planners carry and never read -- a value, not a typed
            // child
            return new com.legend.compiler.spec.typed.TypedJudgedAtEdge.Judgment() { };
        }
        if (type == com.legend.model.FunctionId.class) {
            // TypedSlice.function (the one-edition program's L4, 2026-12-02): the slice function the node means, a name
            // the type-checker chose -- a value, not a typed child
            return com.legend.compiler.spec.typed.TypedSlice.OF_A_LIST;
        }
        if (type == com.legend.compiler.spec.typed.TypedNativeCall.Written.class) {
            // TypedNativeCall.written (2026-12-03): what an edition swapped, provenance for the reference lane -- a value,
            // not a typed child
            return new com.legend.compiler.spec.typed.TypedNativeCall.Written(
                    (com.legend.compiler.element.TypedFunction) dummy(com.legend.compiler.element.TypedFunction.class,
                            null), 1);
        }
        if (type == com.legend.compiler.spec.typed.TypedNativeCall.Notes.class) {
            // TypedNativeCall.notes (the placement-pass build, 2026-12-07): what its code wrote and, placed outside a store
            // query, that placement with a comparison's two types -- values, not typed children
            return new com.legend.compiler.spec.typed.TypedNativeCall.Placed(
                    (com.legend.compiler.spec.typed.TypedNativeCall.Written) dummy(
                            com.legend.compiler.spec.typed.TypedNativeCall.Written.class, null),
                    new com.legend.compiler.spec.typed.TypedNativeCall.Across(
                            com.legend.compiler.spec.typed.TypedCrossTypeComparison.Kind.EQUALITY, "==",
                            com.legend.compiler.element.type.Type.Primitive.INTEGER,
                            com.legend.compiler.element.type.Type.Primitive.FLOAT), false);
        }
        throw new IllegalStateException("TypedSpecChildrenTest needs a dummy rule for "
                + type.getName() + " — add one when introducing new node component types");
    }

    private static Object dummyOfGenericArg(java.lang.reflect.Type generic, int i) throws Exception {
        if (generic instanceof ParameterizedType pt) {
            java.lang.reflect.Type arg = pt.getActualTypeArguments()[i];
            if (arg instanceof Class<?> c) {
                return dummy(c, null);
            }
            if (arg instanceof ParameterizedType nested) {
                return dummy((Class<?>) nested.getRawType(), nested);
            }
        }
        throw new IllegalStateException("cannot determine element type of " + generic);
    }

    private static TypedSpec leaf() {
        return new TypedVariable("v", one());
    }

    private static com.legend.compiler.spec.typed.TypedLambda dummyLambda() {
        return new com.legend.compiler.spec.typed.TypedLambda(
                java.util.List.of("x"), java.util.List.of(leaf()), one());
    }

    private static ExprType one() {
        return ExprType.one(Type.Primitive.INTEGER);
    }
}
