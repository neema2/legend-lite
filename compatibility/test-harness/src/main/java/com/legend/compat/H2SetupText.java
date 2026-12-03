// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.builtin.NativeFn;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.typed.ExecutionContext;
import com.legend.compiler.spec.typed.Lets;
import com.legend.compiler.spec.typed.Literals;
import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedFrom;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedRawSqlRelation;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.planner.PlanEnv;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.UnaryOperator;

/**
 * LEGEND-ENGINE'S H2 TEXT TRANSLATED AT THE STEP AFTER INLINING (the one-seam program's spike A, 2026-12-03; throwaway).
 * The corpus's tests write their setup SQL, their {@code executeInDb} text and their raw reads for the H2 their
 * connections declare; a lane on DuckDB or Postgres runs it translated ({@link RawSqlBoundary#translated}). Until this
 * spike the harness subclassed the product's two SQL writers to translate it where the core sent it ({@code
 * SqlDialect.raw}, from {@code setup.CsvSeed}, {@code testplan.EffectPlanner} and a raw read's source); here the
 * harness's step after inlining rewrites the statement it is handed, and the core runs every raw statement as written:
 * <ul>
 *   <li>an {@code executeInDb} call's text over a connection declaring H2, folded as the effect planner folds it
 *       ({@link Literals#joined}), each statement translated;</li>
 *   <li>a raw read's text ({@link TypedRawSqlRelation}) written for H2;</li>
 *   <li>the setup SQL an execution context declaring H2 carries ({@link TypedFrom}, through the one core entry
 *       {@link ExecutionContext#withSqlSetups}).</li>
 * </ul>
 * The referee's ledger records the text as its author wrote it: each translated statement's authored text is kept here
 * ({@link #authored}), and the edge records that ({@link CompatEdge}).
 */
public final class H2SetupText {

    private H2SetupText() {
    }

    /** The corpus's plan texts: legend-engine's, then its H2 text translated for the session's database. */
    public static final com.legend.testplan.UpstreamPlans PLANS = EnginePlanTexts.with(H2SetupText::answered);

    /** Each translation per database the corpus runs H2 text on; any other runs it as written. */
    private static final Map<DatabaseType, UnaryOperator<String>> TRANSLATIONS = Map.of(
            DatabaseType.DuckDB, s -> RawSqlBoundary.translated(s, types -> types, bare -> bare),
            DatabaseType.Postgres, s -> RawSqlBoundary.translated(s,
                    types -> types.replaceAll("(?i)\\bDOUBLE\\b(?!\\s+PRECISION)", "DOUBLE PRECISION")
                            .replaceAll("(?i)\\bTINYINT\\b", "SMALLINT"),
                    bare -> bare.toLowerCase(java.util.Locale.ROOT)));

    /** A translated statement's text as authored, by its translation (the referee's ledger records the authored). */
    private static final Map<String, String> AUTHORED = new ConcurrentHashMap<>();

    private static final Set<String> COLLIDED = ConcurrentHashMap.newKeySet();

    /** {@code text} as its author wrote it, where this step translated it; itself otherwise. */
    public static String authored(String text) {
        String a = AUTHORED.get(text.strip());
        return a == null ? text : a;
    }

    private static TypedSpec answered(TypedSpec statement, List<TypedSpec> letPrefix, SpecCompiler specs, PlanEnv env) {
        TypedSpec answered = com.legend.edge.EnginePlans.AFTER_INLINING.statement(statement, letPrefix, specs, env);
        int at = -1;
        for (int i = 0; i < letPrefix.size(); i++) {
            if (letPrefix.get(i) == statement) {
                at = i;
                break;
            }
        }
        List<TypedSpec> lets = at < 0 ? letPrefix : letPrefix.subList(0, at);
        return walk(answered, new Target(env, lets));
    }

    /** The session's database, read only where H2 text is met. */
    private static final class Target {
        private final PlanEnv env;
        private final List<TypedSpec> lets;
        private boolean read;
        private @com.legend.base.Nullable UnaryOperator<String> translation;

        Target(PlanEnv env, List<TypedSpec> lets) {
            this.env = env;
            this.lets = lets;
        }

        /** The translation for the session's database, or null where it runs H2 text as written. */
        @com.legend.base.Nullable UnaryOperator<String> translation() {
            if (!read) {
                read = true;
                @com.legend.base.Nullable DatabaseType db = env.runtimeFqn() == null ? null : env.database();
                translation = db == null ? null : TRANSLATIONS.get(db);
            }
            return translation;
        }
    }

    private static TypedSpec walk(TypedSpec n, Target t) {
        List<TypedSpec> kids = n.children();
        List<TypedSpec> changed = null;
        for (int i = 0; i < kids.size(); i++) {
            TypedSpec k = kids.get(i);
            TypedSpec w = walk(k, t);
            if (w != k) {
                if (changed == null) {
                    changed = new ArrayList<>(kids);
                }
                changed.set(i, w);
            }
        }
        TypedSpec m = changed == null ? n : n.withChildren(changed);
        return node(m, t);
    }

    private static TypedSpec node(TypedSpec n, Target t) {
        if (n instanceof TypedRawSqlRelation raw && RawSqlBoundary.ENGINE_TEXT.equals(raw.database())) {
            @com.legend.base.Nullable UnaryOperator<String> tr = t.translation();
            if (tr == null) {
                return n;
            }
            String sent = tr.apply(raw.sql());
            return sent.equals(raw.sql()) ? n : new TypedRawSqlRelation(sent, raw.database(), raw.info());
        }
        if (n instanceof TypedFrom from && !from.sqlSetups().isEmpty()
                && RawSqlBoundary.ENGINE_TEXT.equals(from.context().databaseType())) {
            @com.legend.base.Nullable UnaryOperator<String> tr = t.translation();
            if (tr == null) {
                return n;
            }
            List<String> sent = new ArrayList<>(from.sqlSetups().size());
            for (String blob : from.sqlSetups()) {
                sent.add(blob(blob, tr));
            }
            return sent.equals(from.sqlSetups()) ? n
                    : from.withContext(from.context().withSqlSetups(sent));
        }
        if (n instanceof TypedNativeCall call && call.args().size() >= 2
                && NativeFn.Effect.of(call.callee().id()).orElse(null) == NativeFn.Effect.EXECUTE_IN_DB
                && RawSqlBoundary.ENGINE_TEXT.equals(ExecutionContext.declaredDatabase(
                        Lets.bound(call.args().get(1), t.lets), ExecutionContext.reader()))
                && Literals.joined(call.args().get(0), t.lets) instanceof String text) {
            @com.legend.base.Nullable UnaryOperator<String> tr = t.translation();
            if (tr == null) {
                return n;
            }
            String sent = blob(text, tr);
            if (sent.equals(text)) {
                return n;
            }
            List<TypedSpec> args = new ArrayList<>(call.args());
            args.set(0, new TypedCString(sent, call.args().get(0).info()));
            return call.withChildren(args);
        }
        return n;
    }

    /** {@code text}'s statements, each translated by {@code tr}; {@code text} itself where none changes. */
    private static String blob(String text, UnaryOperator<String> tr) {
        List<String> statements = com.legend.sql.RawSql.splitStatements(text);
        List<String> sent = new ArrayList<>(statements.size());
        boolean any = false;
        for (String s : statements) {
            String out = tr.apply(s);
            if (!out.equals(s)) {
                any = true;
                String key = out.strip();
                String before = AUTHORED.putIfAbsent(key, s);
                if (before != null && !before.equals(s) && COLLIDED.add(key)) {
                    System.err.println("[spike-a] two authored statements translate to one: " + key);
                }
            }
            sent.add(out);
        }
        return any ? String.join(";\n", sent) : text;
    }
}
