// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testdatagen;

import com.legend.compiler.element.ModelContext;

/** A view's own fetch for a test of the generator's planning: the planner's ({@code BodyPlanner.viewFetch}) over the
 *  model, on a runtime or none, no session -- what the test planner hands the generator (B2d.3). */
final class PlannerViews {

    private PlannerViews() {
    }

    /** The user's query lowered as the test planner lowers it for a seed ({@code GeneratedTestData.seed}): planned as a
     *  product query on {@code runtime}, read through {@code mapping} ({@link TestDataPlanner#underMapping}). */
    static com.legend.sql.SqlQuery lowered(ModelContext ctx, com.legend.protocol.spec.LambdaFunction q, String mapping,
            String runtime) {
        return com.legend.planner.ProductStatements.lowerTestDataSeed(com.legend.Compiler.query(ctx,
                TestDataPlanner.underMapping(q, mapping, runtime, com.legend.Compiler::parseQuery)), runtime);
    }

    /** The seed of {@code q} as its callers take it: its one root, the query lowered, the seed. */
    static TestDataPlanner.Seed seed(ModelContext ctx, com.legend.protocol.spec.LambdaFunction q, String mapping,
            String runtime) {
        return TestDataPlanner.seed(ctx, TestDataPlanner.seedRoot(ctx, q, mapping), lowered(ctx, q, mapping, runtime));
    }

    /** No view to fetch: a model whose queries read none. */
    static TestDataPlanner.Views of(ModelContext ctx) {
        return (db, view, reads, tables) -> {
            throw new IllegalStateException("a view's fetch where the test reads no view: " + view);
        };
    }

    /** The planner's view fetch on {@code runtime}'s connections, written in {@code dialect} (a query over a view
     *  plans against its runtime, in the body's dialect). */
    static TestDataPlanner.Views of(ModelContext ctx, String runtime, com.legend.sql.dialect.SqlDialect dialect) {
        com.legend.compiler.spec.SpecCompiler specs = new com.legend.compiler.spec.SpecCompiler(ctx);
        com.legend.planner.PlanEnv env = com.legend.planner.PlanEnv.of(ctx, runtime, dialect,
                java.util.Set.of());
        return (db, view, reads, tables) -> com.legend.planner.BodyPlanner.viewFetch(db, view, reads, tables, specs,
                env);
    }
}
