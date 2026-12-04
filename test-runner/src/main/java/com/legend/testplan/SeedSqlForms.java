// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.testexecutionplan.TypedSide;

/**
 * The TWO faces of {@code setUpDataSQLs} (engine toDDL.pure): the
 * ASSERT surface carries the engine's H2 statement TEXT verbatim, answered
 * by the tests' harness's step after inlining where the call is a statement's
 * value ({@code edge.EnginePlans}; this arm's until the one-seam program's
 * build B, 2026-12-04); the EXECUTION surface keeps the DuckDB-safe
 * {@link com.legend.setup.CsvSeed} forms — the
 * engine runs its text on EPHEMERAL per-connection H2 dbs, while our
 * DuckDB catalog is SHARED across a family's seeds, where the text's
 * schema cascades would destroy sibling seeds. What reaches this arm no step
 * answered: refused, by the reason that stops it or by name (register S427).
 */
final class SeedSqlForms {

    private SeedSqlForms() {
    }


    /** A seed's setup SQL no step after inlining answered, refused: a CSV that does not fold, or a database argument that
     *  does not resolve, by that reason; any other by the plan-text functions' refusal ({@code
     *  StepAfterInlining.refusal}, register S427: the product's door). */
    static TypedSide assertForm(java.util.List<TypedSpec> body,
            com.legend.compiler.spec.typed.TypedNativeCall gen,
            BodyDriver.ExecEnv env) {
        java.util.List<java.util.List<String>> records =
                com.legend.compiler.spec.typed.Literals.records(gen.args().get(0));
        if (records != null) {
            String dbFqn2 = gen.args().get(1)
                    instanceof com.legend.compiler.spec.typed.TypedPackageableRef p2
                    ? p2.fullPath() : null;
            var seedDb = dbFqn2 == null ? null
                    : env.ctx().findDatabase(dbFqn2).orElse(null);
            if (seedDb != null) {
                // the tests' harness's step after inlining answers this call as legend-engine's text before it is
                // planned (the one-seam program's build B, 2026-12-04); met here, no step answered it: the product's
                // refusal by name
                throw com.legend.planner.StepAfterInlining.refusal();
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
        // the tests' harness's step after inlining answers this call as legend-engine's text before it is planned
        // (the one-seam program's build B, 2026-12-04); met here, no step answered it: the product's refusal by name
        throw com.legend.planner.StepAfterInlining.refusal();
    }

    // (recordsArg, the literal records shape: Literals.records since the one-seam program's build B, 2026-12-04 -- one
    // reading for the harness's step after inlining and this arm)
}
