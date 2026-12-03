// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.TypedQuery;
import com.legend.base.Nullable;
import com.legend.compiler.spec.typed.ExecutionContext;
import com.legend.compiler.spec.typed.TypedFrom;
import com.legend.compiler.spec.typed.TypedRawSqlRelation;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.sql.RawSql;

import java.util.ArrayList;
import java.util.List;

/**
 * THE SETUP TEXTS OF A BODY, TRANSLATED BY THE TEST PLANNER BEFORE THE CORE PLANS IT (census C04 of the one-edition
 * program; its map of 2026-12-03, piece C). A body's written connections carry setup SQL the type-checker folded from
 * their written text ({@code ExecutionContext.sqlSetups}), and an {@code executeInDb} grid read as a relation carries
 * its statement ({@link TypedRawSqlRelation}); each is written for the database its connection declares. Where the
 * tests' harness installed a translator ({@link SetupText}), each text is translated here for the database the body runs
 * on, statement by statement, and the core runs it as written: no core SQL writer translates anything (until
 * 2026-12-03 the harness's own subclasses of the product's DuckDB and Postgres dialects did, {@code SqlDialect.raw}).
 */
final class SetupTextStage {

    private SetupTextStage() {
    }

    /** {@code typed} with every setup text translated by {@code text} for {@code session}; unchanged where no translator
     *  is installed. */
    static TypedQuery staged(TypedQuery typed, @Nullable SetupText text, @Nullable DatabaseType session) {
        if (text == null) {
            return typed;
        }
        List<TypedSpec> body = typed.body();
        List<TypedSpec> out = new ArrayList<>(body.size());
        boolean changed = false;
        java.util.Map<com.legend.model.FunctionId, Boolean> memo = new java.util.HashMap<>();
        for (int i = 0; i < body.size(); i++) {
            TypedSpec statement = body.get(i);
            TypedSpec read = throughHelpers(statement, List.copyOf(out), i, typed.specs(), memo);
            TypedSpec staged = staged(read, text, session, true);
            if (staged == read) {
                staged = statement;
            }
            changed |= staged != statement;
            out.add(staged);
        }
        return changed ? typed.withBody(out) : typed;
    }

    /** An assert's side, inlined by its judge, with every setup text in it translated, where the tests' harness
     *  installed a translator: an assert's sides are left by the body's stage ({@link #staged(TypedQuery, SetupText,
     *  DatabaseType)}) to where its judge plans them, after inlining, as the plan-text stage leaves them
     *  ({@link PlanTextStage#stagedSide}), so a text a helper writes is met and none is translated twice. */
    static List<TypedSpec> stagedSide(List<TypedSpec> inlined, @Nullable SetupText text,
            @Nullable DatabaseType session) {
        if (text == null) {
            return inlined;
        }
        inlined.replaceAll(s -> staged(s, text, session, false));
        return inlined;
    }

    /** {@code statement} as the planner plans it where it reaches a setup text only through a helper of the test's own
     *  outside an assert's sides ({@link ThroughHelpers}: asked in the form the planner reads, handed in the form read
     *  alone); else as written. */
    private static TypedSpec throughHelpers(TypedSpec statement, List<TypedSpec> before, int at,
            com.legend.compiler.spec.SpecCompiler specs, java.util.Map<com.legend.model.FunctionId, Boolean> memo) {
        TypedSpec value = statement instanceof com.legend.compiler.spec.typed.TypedLet let ? let.value() : statement;
        if (PlanTextStage.judged(value) || !com.legend.compiler.spec.StatementEffects.reaches(value,
                SetupTextStage::isSetupText, specs, memo) || holdsOutsideHelpers(value)) {
            return statement;
        }
        TypedSpec asPlanned = ThroughHelpers.asPlanned(statement, before, at, specs);
        if (asPlanned == null || !holdsOutsideHelpers(asPlanned)) {
            return statement;
        }
        TypedSpec alone = ThroughHelpers.alone(statement, at, specs);
        return alone == null ? statement : alone;
    }

    private static boolean holdsOutsideHelpers(TypedSpec s) {
        if (PlanTextStage.judged(s)) {
            return false;
        }
        if (isSetupText(s)) {
            return true;
        }
        for (TypedSpec c : s.children()) {
            if (holdsOutsideHelpers(c)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isSetupText(TypedSpec s) {
        return s instanceof TypedRawSqlRelation raw && raw.database() != null
                || s instanceof TypedFrom from && !from.context().sqlSetups().isEmpty();
    }

    /** {@code s} with every setup text translated; an assert's sides left to its judge where {@code skipJudged}. */
    private static TypedSpec staged(TypedSpec s, SetupText text, @Nullable DatabaseType session, boolean skipJudged) {
        if (skipJudged && PlanTextStage.judged(s)) {
            return s;
        }
        if (s instanceof TypedRawSqlRelation raw && raw.database() != null) {
            String translated = text.translated(raw.sql(), raw.database(), session);
            return translated.equals(raw.sql()) ? raw : new TypedRawSqlRelation(translated, raw.database(), raw.info());
        }
        TypedSpec mapped = s.mapChildren(c -> staged(c, text, session, skipJudged));
        if (mapped instanceof TypedFrom from && !from.context().sqlSetups().isEmpty()) {
            ExecutionContext c = from.context();
            String writtenFor = c.rawLanguage();
            List<String> setups = new ArrayList<>(c.sqlSetups().size());
            for (String blob : c.sqlSetups()) {
                List<String> statements = new ArrayList<>();
                for (String statement : RawSql.splitStatements(blob)) {
                    statements.add(text.translated(statement, writtenFor, session));
                }
                setups.add(String.join(";\n", statements));
            }
            if (!setups.equals(c.sqlSetups())) {
                // the canonical constructor, as the harness's SQL-text arm builds a context (no wither of the core's
                // for a harness alone)
                return from.withContext(new ExecutionContext(c.mapping(), c.runtime(), c.chainMappings(),
                        c.jsonSources(), setups, c.csvSetups(), c.connectionName(), c.quoteIdentifiers(), c.timeZone(),
                        c.databaseType(), c.connectionInstance(), c.storeFqn(), c.driverTablePk(),
                        c.importDataFlowColumns(), c.postProcessors(), c.features()));
            }
        }
        return mapped;
    }
}
