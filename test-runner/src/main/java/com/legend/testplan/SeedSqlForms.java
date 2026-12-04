// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.testexecutionplan.TypedSide;

/**
 * The TWO faces of {@code setUpDataSQLs} (engine toDDL.pure): the
 * ASSERT surface carries the engine's H2 statement TEXT verbatim
 * ({@code edge.EngineSeedText.setUpDataSqlsText}, the edge's since J32, 2026-11-18); the EXECUTION surface
 * keeps the DuckDB-safe {@link com.legend.setup.CsvSeed} forms — the
 * engine runs its text on EPHEMERAL per-connection H2 dbs, while our
 * DuckDB catalog is SHARED across a family's seeds, where the text's
 * schema cascades would destroy sibling seeds.
 */
final class SeedSqlForms {

    private SeedSqlForms() {
    }


    /** The ENGINE-TEXT statement list (golden-asserted); a database argument that does not resolve refused by name. */
    static TypedSide assertForm(java.util.List<TypedSpec> body,
            com.legend.compiler.spec.typed.TypedNativeCall gen,
            BodyDriver.ExecEnv env) {
        java.util.List<java.util.List<String>> records =
                recordsArg(gen.args().get(0));
        if (records != null) {
            String dbFqn2 = gen.args().get(1)
                    instanceof com.legend.compiler.spec.typed.TypedPackageableRef p2
                    ? p2.fullPath() : null;
            var seedDb = dbFqn2 == null ? null
                    : env.ctx().findDatabase(dbFqn2).orElse(null);
            if (seedDb != null) {
                return new TypedSide.Collection(new java.util.ArrayList<>(
                        upstream(env).engineSeedSqlFromRecords(records, seedDb, f -> env.ctx().findDatabase(f))),
                        "String");
            }
        }
        String csv = BodyDriver.evalStringArg(body, gen.args().get(0), env);
        String dbFqn = gen.args().get(1)
                instanceof com.legend.compiler.spec.typed.TypedPackageableRef pr
                ? pr.fullPath() : null;
        var dbDef = dbFqn == null ? null
                : env.ctx().findDatabase(dbFqn).orElse(null);
        if (dbDef == null) {
            // no fallback to the product's own seed text (AGENTS invariant 4; the second independent audit of 2026-12-03,
            // F11: a side that answered one text or the other by whether the database resolved)
            throw new com.legend.error.NotImplementedException("setUpDataSQLs: the database "
                    + (dbFqn == null ? "argument is not a reference" : dbFqn + " is not in the model")
                    + "; its setup SQL text is written from the database's own definition");
        }
        return new TypedSide.Collection(new java.util.ArrayList<>(
                upstream(env).engineSeedSql(csv, dbDef, f -> env.ctx().findDatabase(f))), "String");
    }

    /** The run's plan text ({@link PlanningOptions#upstreamPlans}): the tests' harness's, or the product's, which refuses
     *  by name (census C07b, 2026-12-03: until then the plan style's facet). */
    private static UpstreamPlans upstream(BodyDriver.ExecEnv env) {
        return env.options().upstreamPlans();
    }

    /** The literal records shape — a collection of {@code list([...])}
     *  calls over string literals; null for anything else (the string
     *  form takes over). */
    private static java.util.@com.legend.base.Nullable List<java.util.List<String>>
            recordsArg(TypedSpec arg) {
        java.util.List<TypedSpec> els =
                arg instanceof com.legend.compiler.spec.typed.TypedCollection tc
                        ? tc.elements() : java.util.List.of(arg);
        java.util.List<java.util.List<String>> out = new java.util.ArrayList<>();
        for (TypedSpec el : els) {
            if (!(el instanceof com.legend.compiler.spec.typed.TypedNativeCall lc)
                    || !"meta::pure::functions::collection::list"
                            .equals(lc.callee().qualifiedName())
                    || lc.args().size() != 1) {
                return null;
            }
            TypedSpec v = lc.args().get(0);
            java.util.List<TypedSpec> cells =
                    v instanceof com.legend.compiler.spec.typed.TypedCollection vc
                            ? vc.elements() : java.util.List.of(v);
            java.util.List<String> row = new java.util.ArrayList<>();
            for (TypedSpec c : cells) {
                if (!(c instanceof com.legend.compiler.spec.typed.TypedCString cs)) {
                    return null;
                }
                row.add(cs.value());
            }
            out.add(row);
        }
        return out;
    }

}
