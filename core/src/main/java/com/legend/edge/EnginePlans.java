// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

/**
 * legend-engine's DDL TEXT AND SEED SQL FOR ITS TESTS: a deprecated {@code toDDL} generator's text, which a
 * compatibility door writes in a body's place before it is planned ({@code compat.UpstreamDdlTexts}), and a seed's
 * setup SQL in legend-engine's text ({@link #engineSeedSql}). Every one is a function of the compiled model: no
 * session, nothing run.
 *
 * <p>Until build 3 of the one-edition program (2026-12-04, the user's ruling "Okay we can delete the second PlanGen")
 * this class also wrote legend-engine's plan and SQL texts for tests and answered plan handles with their rows; that
 * generator is deleted, and where to find it is {@code docs/records/engine-plan-generator-NOTE-2026-12-04.md}. A plan
 * text, an SQL text or a plan handle a body still calls is refused by name ({@code StepAfterInlining.refusal},
 * register S427), at every door. Its commit Z moved the DDL text from the planner's step after inlining, deleted with
 * it, to the door's input.
 */
public final class EnginePlans {

    /** legend-engine's deprecated toDDL string generators (toDDL.pure's 1-/3-arg forms; testDDL.pure:42-45), read from
     *  the NativeFn catalog -- moved from the product's PlatformTypes, 2026-11-18, the edge audit's J40. */
    private static final String DROP_SCHEMA_STATEMENT = com.legend.builtin.NativeFn.DdlStatement.DROP_SCHEMA_STATEMENT.fqn(), CREATE_SCHEMA_STATEMENT = com.legend.builtin.NativeFn.DdlStatement.CREATE_SCHEMA_STATEMENT.fqn(), DROP_TABLE_STATEMENT = com.legend.builtin.NativeFn.DdlStatement.DROP_TABLE_STATEMENT.fqn();

    private EnginePlans() {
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

    /** A DDL text generator's text ({@code toDDL}'s deprecated forms, D30): the engine walks its Database metamodel, we
     *  render from the compiled store model in the engine's text. Written at a compatibility door's input
     *  ({@code compat.UpstreamDdlTexts}, build 3 of the one-edition program's commit Z, 2026-12-04: the planner's step
     *  after inlining until then); a call whose arguments are not written literally is refused by name. */
    public static String ddlText(
            com.legend.compiler.spec.typed.TypedNativeCall ds, com.legend.compiler.element.ModelContext ctx) {
        String fqn = ds.callee().qualifiedName();
        if (DROP_SCHEMA_STATEMENT.equals(fqn)
                || CREATE_SCHEMA_STATEMENT.equals(fqn)) {
            if (!(ds.args().get(0)
                    instanceof com.legend.compiler.spec.typed.TypedCString sc)) {
                throw unreadable(fqn, "(schema)");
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
            throw unreadable(fqn, "(database, ['schema',] 'table')");
        }
        String sch = twoArg ? "default" : a1.value();
        String tbl = twoArg ? a1.value()
                : ((com.legend.compiler.spec.typed.TypedCString)
                        ds.args().get(2)).value();
        String lookup = "default".equals(sch) ? tbl : sch + "." + tbl;
        var declared = ctx.findTableDefinition(db.fullPath(), lookup);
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

    /** The refusal by name of a generator whose arguments the door cannot read where they are written. */
    private static com.legend.error.NotImplementedException unreadable(String fqn, String arguments) {
        return new com.legend.error.NotImplementedException(fqn + ": legend-engine's deprecated toDDL text is written at"
                + " the compatibility door from the store where its arguments " + arguments + " are written literally;"
                + " these are computed");
    }
}
