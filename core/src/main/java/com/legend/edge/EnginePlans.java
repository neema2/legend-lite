// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.planner.AfterInlining;
import com.legend.planner.PlanEnv;

import com.legend.compiler.spec.typed.TypedSpec;

/**
 * legend-engine's DDL TEXT AND SEED SQL FOR ITS TESTS: what the tests' harness's step after inlining answers -- a
 * deprecated {@code toDDL} generator's text, a String literal in the call's place ({@link #AFTER_INLINING}, statement to
 * statement, writing nothing into the planner's environment) -- and a seed's setup SQL in legend-engine's text
 * ({@link #engineSeedSql}). Every one is a function of the model over a {@link PlanEnv}: no session, nothing run.
 *
 * <p>Until build 3 of the one-edition program (2026-12-04, the user's ruling "Okay we can delete the second PlanGen")
 * this class also wrote legend-engine's plan and SQL texts for tests and answered plan handles with their rows; that
 * generator is deleted, and where to find it is {@code docs/records/engine-plan-generator-NOTE-2026-12-04.md}. A plan
 * text, an SQL text or a plan handle a body still calls is refused by name ({@code StepAfterInlining.refusal},
 * register S427), at every door.
 */
public final class EnginePlans {

    /** legend-engine's deprecated toDDL string generators (toDDL.pure's 1-/3-arg forms; testDDL.pure:42-45), read from
     *  the NativeFn catalog -- moved from the product's PlatformTypes, 2026-11-18, the edge audit's J40. */
    private static final String DROP_SCHEMA_STATEMENT = com.legend.builtin.NativeFn.DdlStatement.DROP_SCHEMA_STATEMENT.fqn(), CREATE_SCHEMA_STATEMENT = com.legend.builtin.NativeFn.DdlStatement.CREATE_SCHEMA_STATEMENT.fqn(), DROP_TABLE_STATEMENT = com.legend.builtin.NativeFn.DdlStatement.DROP_TABLE_STATEMENT.fqn();

    private EnginePlans() {
    }

    /**
     * LEGEND-ENGINE'S DDL TEXT AFTER INLINING (census C07a of the one-edition program; the user's ruling of 2026-12-03,
     * plan of record item 35; left with the DDL text alone by build 3, 2026-12-04): the step the planner hands each
     * statement of a body to, inlined and unrolled ({@code planner.AfterInlining}), for the deprecated {@code toDDL}
     * generators, whose text the core does not compute -- each a String literal in the call's place. Installed only by
     * the doors that run legend-engine's and legend-pure's own tests ({@code compat.HarnessDoor} and
     * {@code compat.EngineProjectAudience}), through the test runner's options ({@code compat.EnginePlanTexts}).
     */
    public static final AfterInlining AFTER_INLINING = EnginePlans::answered;

    private static TypedSpec answered(TypedSpec statement, java.util.List<TypedSpec> letPrefix,
            com.legend.compiler.spec.SpecCompiler specs, PlanEnv env) {
        return ddlAnswered(statement, env);
    }

    /** {@code n} with each deprecated {@code toDDL} generator's call in it replaced by its text, a String literal of the
     *  call's type; a call that owns its arguments' evaluation context (assertError's catch) is left whole, as the
     *  step's refusal leaves it (StepAfterInlining). */
    private static TypedSpec ddlAnswered(TypedSpec n, PlanEnv env) {
        if (n instanceof com.legend.compiler.spec.typed.TypedNativeCall co
                && com.legend.builtin.NativeFn.ContextOwner.of(co.callee().id()).isPresent()) {
            return n;
        }
        TypedSpec mapped = n.mapChildren(c -> ddlAnswered(c, env));
        if (mapped instanceof com.legend.compiler.spec.typed.TypedNativeCall ds
                && com.legend.builtin.NativeFn.DdlStatement.of(ds.callee().id()).isPresent()) {
            return new com.legend.compiler.spec.typed.TypedCString(ddlText(ds, env), ds.info());
        }
        return mapped;
    }

    /** legend-engine's setup SQL for a seed's CSV on its test database ({@code setUpDataSqls}): the DDL and the inserts
     *  as its text prints them (Phase 6's A, 2026-11-17). For the tests' harness ({@code compat.EnginePlanTexts}). */
    public static java.util.List<String> engineSeedSql(String csv, com.legend.model.DatabaseDefinition db,
            java.util.function.Function<String, java.util.Optional<com.legend.model.DatabaseDefinition>> lookup) {
        return EngineSeedText.setUpDataSqlsText(csv, db, lookup, PureText.dialect(EngineText.ENGINE_TEST_DATABASE));
    }

    /** {@link #engineSeedSql} for a seed written as records. */
    public static java.util.List<String> engineSeedSqlFromRecords(java.util.List<java.util.List<String>> records,
            com.legend.model.DatabaseDefinition db,
            java.util.function.Function<String, java.util.Optional<com.legend.model.DatabaseDefinition>> lookup) {
        return EngineSeedText.setUpDataSqlsTextFromRecords(records, db, lookup,
                PureText.dialect(EngineText.ENGINE_TEST_DATABASE));
    }

    /** A DDL text generator's text ({@code toDDL}'s deprecated forms, D30: a plan-time value): the engine walks its
     *  Database metamodel, we render from the compiled store model in the engine's text (the shared preparation,
     *  2026-10-31: the body driver's prelude wrote it until then). */
    public static String ddlText(
            com.legend.compiler.spec.typed.TypedNativeCall ds, PlanEnv env) {
        String fqn = ds.callee().qualifiedName();
        if (DROP_SCHEMA_STATEMENT.equals(fqn)
                || CREATE_SCHEMA_STATEMENT.equals(fqn)) {
            if (!(ds.args().get(0)
                    instanceof com.legend.compiler.spec.typed.TypedCString sc)) {
                throw new IllegalStateException(fqn + ": only literal schema"
                        + " names are supported, got "
                        + ds.args().get(0).getClass().getSimpleName());
            }
            // the engine text renders the IR's schema DDL, as the table statements below
            // (the dialect program's Phase 3, 2026-10-16: until then the text was written here)
            return PureText.dialect(EngineText.ENGINE_TEST_DATABASE).render(DROP_SCHEMA_STATEMENT.equals(fqn)
                    ? new com.legend.sql.SqlDdl.DropSchema(sc.value(), false)
                    : new com.legend.sql.SqlDdl.CreateSchema(sc.value(), false));
        }
        // 2-arg forms default the schema (toDDL.pure:34-42)
        boolean twoArg = ds.args().size() == 2;
        if (!(ds.args().get(0)
                instanceof com.legend.compiler.spec.typed.TypedPackageableRef db)
                || !(ds.args().get(twoArg ? 1 : 1)
                        instanceof com.legend.compiler.spec.typed.TypedCString a1)
                || (!twoArg && !(ds.args().get(2)
                        instanceof com.legend.compiler.spec.typed.TypedCString))) {
            throw new IllegalStateException(fqn + ": literal"
                    + " (database, ['schema',] 'table') arguments required");
        }
        String sch = twoArg ? "default" : a1.value();
        String tbl = twoArg ? a1.value()
                : ((com.legend.compiler.spec.typed.TypedCString)
                        ds.args().get(2)).value();
        String lookup = "default".equals(sch) ? tbl : sch + "." + tbl;
        var declared = env.ctx().findTableDefinition(db.fullPath(), lookup);
        if (DROP_TABLE_STATEMENT.equals(fqn)) {
            // the table named as its store declared it, as the create statement names it (A2, 2026-11-19: legend-engine's
            // printer spelled every name bare, so its two texts agreed; a table the store does not declare, bare)
            return PureText.dialect(EngineText.ENGINE_TEST_DATABASE).render(declared.map(d -> com.legend.setup.Ddl
                    .dropDeclaredTable(d, sch)).orElseGet(() -> com.legend.setup.Ddl.dropTable(sch, tbl)));
        }
        com.legend.model.DatabaseDefinition.TableDefinition def = declared.orElseThrow(() -> new IllegalStateException(
                "createTableStatement: no table '" + lookup + "' in store " + db.fullPath()));
        // the ENGINE_TEXT flavor of the ONE generator (NOT NULL /
        // PRIMARY KEY constraints) — the EXECUTION flavors stay
        // constraint-free for DuckDB re-seeds
        return PureText.dialect(EngineText.ENGINE_TEST_DATABASE).render(com.legend.setup.Ddl.createTable(def, sch));
    }
}
