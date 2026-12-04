// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.Compiler;
import com.legend.TypedQuery;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.ResultEnvelopeSplice;
import com.legend.compiler.spec.typed.TypedFrom;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedPropertyAccess;
import com.legend.compiler.spec.typed.TypedSerialize;
import com.legend.compiler.spec.typed.TypedSerializeGraph;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedVariable;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import com.legend.sql.SqlQuery;
import com.legend.sql.SqlSelect;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A serialize read as {@code execute(...).values} at a graph ROOT: the result-envelope splice marks it and the resolver
 * carries the mark to its graph, and the lowering writes lite's own root, the array, on EVERY door (the executeValues
 * spike, 2026-12-02: until then the edge's lowering folded it in SQL by legend-engine's JsonBuilder cardinality rule,
 * exactly one object bare; that fold is a format, printed in Java at the edge where a test's assert reads the values,
 * compat.PrintedSides.oneBare). The streaming root writes one object per row. Planning only: no database is opened.
 */
class ReadThroughExecuteValuesTest {

    private static final String MODEL = """
            Class s::Item { id: Integer[1]; name: String[0..1]; }
            ###Relational
            Database s::DB ( Table T ( ID INTEGER PRIMARY KEY, NAME VARCHAR(20) ) )
            ###Mapping
            Mapping s::M ( *s::Item: Relational { ~mainTable [s::DB] T
                id: [s::DB] T.ID, name: [s::DB] T.NAME } )
            ###Connection
            RelationalDatabaseConnection s::Conn { store: s::DB; type: H2; specification: LocalH2 { }; auth: DefaultH2; }
            ###Runtime
            Runtime s::RT { mappings: [s::M]; connections: [ s::DB: [ c1: s::Conn ] ]; }
            """;

    private static final String GRAPH = "|s::Item.all()->graphFetch(#{s::Item{id, name}}#)"
            + "->serialize(#{s::Item{id, name}}#)";

    @Test
    void aGraphReadAsAnExecutesValuesIsLitesArrayOnEveryDoor() {
        ModelContext ctx = Compiler.compileModel(MODEL);
        TypedQuery q = Compiler.query(ctx, GRAPH);
        TypedSpec chain = q.body().get(q.body().size() - 1);
        assertFalse(serialize(chain).readThroughExecuteValues(), "lite's own serialize is never marked");

        // lite's own root: the array aggregate, unmarked
        Compiler.LoweredQuery own = com.legend.planner.Lowered.lower(q, "s::RT", false);
        assertFalse(graph(own.root()).readThroughExecuteValues());
        assertInstanceOf(SqlExpr.JsonArrayAgg.class, top(own.plan()));

        // the same chain as the values of an engine execute(...): the splice marks it, the resolver carries the mark
        // to the graph; the root is lite's array in the product's style and at the edge alike (the executeValues spike,
        // 2026-12-02: until then the edge's style folded it, LoweringForms#executeValues)
        TypedSpec spliced = valuesRead(chain);
        assertTrue(serialize(spliced).readThroughExecuteValues(), "the splice marks the execute()'s serialize");
        Compiler.LoweredQuery product = com.legend.planner.Lowered.lower(q.withBody(List.of(spliced)), "s::RT", false);
        assertTrue(graph(product.root()).readThroughExecuteValues(), "the resolver carries the mark to its graph");
        assertInstanceOf(SqlExpr.JsonArrayAgg.class, top(product.plan()), "the product's root stays lite's array");
        // (the edge's plan of it: the query typed under the setting of the style it is planned in, as that door
        // types it -- a query typed under one setting and planned in another's style is refused)
        TypedQuery edge = Compiler.query(ctx, GRAPH).inEdition(com.legend.compiler.spec.edition.Edition.PURE);
        TypedSpec edgeSpliced = valuesRead(edge.body().get(edge.body().size() - 1));
        Compiler.LoweredQuery compat = com.legend.planner.Lowered.lower(edge.withBody(List.of(edgeSpliced)), "s::RT",
                false, com.legend.edge.PureText.EDGE_CONNECTION);
        SqlExpr atTheEdge = top(compat.plan());
        assertInstanceOf(SqlExpr.JsonArrayAgg.class, atTheEdge, "the edge's root is lite's array too");
        assertFalse(foldOverTheArray(atTheEdge), "no fold is written in SQL: the edge prints it in Java");

        // the streaming root (one object per row) never folds
        SqlExpr streamed = top(com.legend.planner.Lowered.lower(edge.withBody(List.of(edgeSpliced)), "s::RT", true,
                com.legend.edge.PureText.EDGE_CONNECTION).plan());
        assertFalse(foldOverTheArray(streamed));
        assertFalse(streamed instanceof SqlExpr.JsonArrayAgg);
    }

    /** One chain, both read as an execute()'s values and serialized directly (the orchestrator's ruling of 2026-11-18,
     *  train 17 item 1: the fact is the node's, so the two uses cannot be confused, as identity keys could confuse
     *  them): at the edge both are lite's array -- the same chain, the same fetch tree, one answer (the executeValues
     *  spike, 2026-12-02: until then the values read folded; the fold is the edge's print, compat.PrintedSides). */
    @Test
    void oneChainReadAsValuesAndSerializedDirectly_eachComesOutRight() {
        ModelContext ctx = Compiler.compileModel(MODEL);
        // (typed under the setting of the style both uses are planned in, as that door types it)
        TypedQuery q = Compiler.query(ctx, GRAPH).inEdition(com.legend.compiler.spec.edition.Edition.PURE);
        TypedSpec chain = q.body().get(q.body().size() - 1);
        TypedSpec spliced = valuesRead(chain);
        assertSame(serialize(chain).tree(), serialize(spliced).tree(), "one fetch tree, shared by both uses");
        assertFalse(serialize(chain).readThroughExecuteValues(), "the direct serialize is the program's own");
        SqlExpr direct = top(com.legend.planner.Lowered.lower(q.withBody(List.of(chain)), "s::RT", false,
                com.legend.edge.PureText.EDGE_CONNECTION).plan());
        assertInstanceOf(SqlExpr.JsonArrayAgg.class, direct, "the direct serialize keeps the array at the edge");
        SqlExpr values = top(com.legend.planner.Lowered.lower(q.withBody(List.of(spliced)), "s::RT", false,
                com.legend.edge.PureText.EDGE_CONNECTION).plan());
        assertInstanceOf(SqlExpr.JsonArrayAgg.class, values, "the values read is lite's array at the edge too");
    }

    @Test
    void theSpliceMarksOnlyASerializeUnderItsFromEnvelopes() {
        ModelContext ctx = Compiler.compileModel(MODEL);
        TypedSpec chain = Compiler.query(ctx, GRAPH).body().get(0);
        TypedSpec framed = new TypedFrom(chain, Optional.empty(), Optional.empty(), chain.info());
        TypedFrom read = assertInstanceOf(TypedFrom.class, valuesRead(framed));
        assertTrue(read.executedExtent(), "the from() envelope is kept as the splice made it");
        assertTrue(assertInstanceOf(TypedSerialize.class, read.source()).readThroughExecuteValues());
        // any other chain stands as it is: the same instance
        TypedSpec relation = Compiler.query(ctx, "|#>{s::DB.T}#->select(~[ID])").body().get(0);
        assertSame(relation, ResultEnvelopeSplice.hook(frames(relation, true))
                .apply(values(relation), Set.of()));
    }

    /** {@code $r.values} over a frame {@code r} whose chain is {@code chain}, through the splice. */
    private static TypedSpec valuesRead(TypedSpec chain) {
        return ResultEnvelopeSplice.hook(frames(chain, false)).apply(values(chain), Set.of());
    }

    private static TypedSpec values(TypedSpec chain) {
        return new TypedPropertyAccess(new TypedVariable("r", chain.info()), "values", chain.info());
    }

    private static ResultEnvelopeSplice.Frames frames(TypedSpec chain, boolean relationRooted) {
        return new ResultEnvelopeSplice.Frames() {
            @Override
            public ResultEnvelopeSplice.@com.legend.base.Nullable View frame(String name) {
                return "r".equals(name) ? new ResultEnvelopeSplice.View(chain, relationRooted, null) : null;
            }

            @Override
            public ResultEnvelopeSplice.View inlineExecute(TypedNativeCall ec, boolean eager) {
                throw new AssertionError("no inline execute in this test");
            }

            @Override
            public @com.legend.base.Nullable String relationalActivitySql(String frameName, long activityNumber) {
                return null;
            }

            @Override
            public @com.legend.base.Nullable String relationalActivitySql(TypedNativeCall ec) {
                return null;
            }

            @Override
            public ResultEnvelopeSplice.@com.legend.base.Nullable Frames readingAsCte(java.util.Set<String> pastedTwice) {
                return null;
            }
        };
    }

    private static TypedSerialize serialize(TypedSpec n) {
        while (n instanceof TypedFrom f) {
            n = f.source();
        }
        return assertInstanceOf(TypedSerialize.class, n);
    }

    private static TypedSerializeGraph graph(TypedSpec n) {
        while (n instanceof TypedFrom f) {
            n = f.source();
        }
        return assertInstanceOf(TypedSerializeGraph.class, n);
    }

    /** The root's one projection, under the egress casts (and an empty-array COALESCE, as VerdictSql reads it). */
    private static SqlExpr top(SqlQuery plan) {
        SqlSelect s = assertInstanceOf(SqlSelect.class, plan);
        SqlExpr e = s.projections().get(0).expr();
        while (true) {
            if (e instanceof SqlExpr.Cast c) {
                e = c.value();
            } else if (e instanceof SqlExpr.Call k && k.fn() == SqlFn.COALESCE && !k.args().isEmpty()) {
                e = k.args().get(0);
            } else {
                return e;
            }
        }
    }

    /** The edge's singleton fold as it was written in SQL (edge.EdgeLoweringForms.oneBare until the executeValues spike,
     *  2026-12-02): a choice whose otherwise is the rows' array aggregate -- seen in no plan now. */
    private static boolean foldOverTheArray(SqlExpr e) {
        return e instanceof SqlExpr.Case c && c.otherwise() instanceof SqlExpr.JsonArrayAgg;
    }
}
