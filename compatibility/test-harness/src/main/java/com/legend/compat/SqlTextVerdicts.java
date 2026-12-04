// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import static com.legend.compat.SqlTextReferee.isPopulationGolden;

import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.typed.TypedLambda;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;

import java.util.List;

/**
 * THE SHAPES OF AN SQL-TEXT ASSERT, read off the typed tree (SQLTEXT_ROW_VERDICT_CHARTER §3.4): the producers of
 * legend-engine's text -- {@code toSQLString} and its kin, a plan handle
 * ({@code executionPlan}), the frame's {@code sql} and {@code sqlRemoveFormatting} reads -- found by EXACT callee FQN
 * through the lets, never by text; and the facts of the golden's statement routes (its statement lets, a population
 * golden, an in-list's seed, a plan text's one SQL node). The door reads them ({@link SqlTextAtTheDoor}).
 *
 * <p>Until the one-seam program's build 1, 2026-12-04, this class was also THE SQL-TEXT VERDICT ARMS: the old arm
 * planned under the test planner's text collector, its text verdict and its appeals decided after the run. The arm, its
 * collector and its verdicts were deleted with the hold; what is left navigates typed trees and computes nothing.
 */
final class SqlTextVerdicts {

    private SqlTextVerdicts() {
    }

    /** legend-engine's SQL-text surface, {@code toSQLString} (moved from the edge's {@code EdgeEngineTestText}, deleted
     *  with the old arm, build 1, 2026-12-04; from the product's PlatformTypes, 2026-11-18, the edge audit's J40). */
    static final String TO_SQL_STRING = "meta::relational::functions::sqlstring::toSQLString";

    /** toSQLString with the engine's pretty Format (engine toSQLString.pure:35). */
    static final String TO_SQL_STRING_PRETTY = "meta::relational::functions::sqlstring::toSQLStringPretty";

    /** toNonExecutableSQLString(f, mapping, dbType, ext): toSQLString with the engine's nonExecutable post-processor
     *  installed (toSQLString.pure:83-86), by the catalog's row. */
    static final String TO_NON_EXECUTABLE_SQL_STRING =
            com.legend.builtin.NativeFn.JavaRoutine.TO_NON_EXECUTABLE_SQL_STRING.fqn();

    record PopulationShape(@com.legend.base.Nullable TypedSpec rowsRead,
            List<Appeal.TempTable> temps) {
    }

    /** The statement index of an exec-sql read: {@code sql($res, n)} /
     * {@code sqlRemoveFormatting($res, n)} → n; the one-argument forms
     * → 0. */
    static int readIndex(com.legend.compiler.spec.typed.TypedUserCall read) {
        return read.args().size() == 2
                && read.args().get(1) instanceof
                        com.legend.compiler.spec.typed.TypedCInteger ki
                ? ki.value().intValue() : 0;
    }

    /** The query lambda's leading lets that are STATEMENTS of the
     * engine's plan — a class instance, instances, or a relation, each
     * executed as its own SQL in declaration order; value-only lets
     * (dates, strings from helpers) are not statements. */
    static List<com.legend.compiler.spec.typed.TypedLet> statementLets(
            @com.legend.base.Nullable TypedSpec query) {
        List<com.legend.compiler.spec.typed.TypedLet> out = new java.util.ArrayList<>();
        if (!(query instanceof TypedLambda lam) || lam.body().size() < 2) {
            return out;
        }
        for (TypedSpec s : lam.body().subList(0, lam.body().size() - 1)) {
            if (s instanceof com.legend.compiler.spec.typed.TypedLet let) {
                com.legend.compiler.element.type.Type t = let.value().info().type();
                if (t instanceof com.legend.compiler.element.type.Type.ClassType
                        || t instanceof com.legend.compiler.element.type.Type.RelationType) {
                    out.add(let);
                }
            }
        }
        return out;
    }

    static final java.util.regex.Pattern NAMED_IN_TEMP =
            java.util.regex.Pattern.compile("tempTableForIn_([A-Za-z_][A-Za-z0-9_]*)");

    /** The population shapes of a golden against the frame's query
     * lambda: a `select distinct` golden whose leading let feeds a temp
     * (rows leg = the let's expression, wrapped like the frame), or a
     * golden reading {@code tempTableForIn_<let>} (a "population" temp
     * spec the referee fills from the remembered population golden). */
    static @com.legend.base.Nullable PopulationShape populationShape(
            String golden, @com.legend.base.Nullable TypedSpec query) {
        if (!(query instanceof TypedLambda lam) || lam.body().size() < 2) {
            return null;
        }
        java.util.regex.Matcher m = NAMED_IN_TEMP.matcher(golden);
        String var = m.find() && !m.group(1).matches("\\d+") ? m.group(1) : null;
        for (TypedSpec s : lam.body().subList(0, lam.body().size() - 1)) {
            if (!(s instanceof com.legend.compiler.spec.typed.TypedLet let)
                    || !let.value().info().multiplicity().isMany()) {
                continue;
            }
            if (var != null && let.name().equals(var)) {
                String kind = let.value().info().type()
                        == com.legend.compiler.element.type.Type.Primitive.INTEGER
                        ? "population:integer" : "population:string";
                return new PopulationShape(null, List.of(
                        new Appeal.TempTable("tempTableForIn_" + var,
                                kind, List.of())));
            }
            if (var == null && isPopulationGolden(golden)) {
                return new PopulationShape(let.value(), List.of());
            }
        }
        return null;
    }

    /** The exec-sql-read producer node: a {@code sql($res)} /
     * {@code sqlRemoveFormatting($res)} USER call (exact splice FQNs)
     * over a Result-typed receiver, first-statement form only
     * (1 argument, or 2 with a literal 0). LET-AWARE like
     * {@link #findProducer}. */
    static @com.legend.base.Nullable
            com.legend.compiler.spec.typed.TypedUserCall findSqlRead(
            TypedSpec t, List<TypedSpec> letPrefix) {
        java.util.ArrayDeque<TypedSpec> work = new java.util.ArrayDeque<>();
        work.add(t);
        java.util.Set<String> seenVars = new java.util.HashSet<>();
        while (!work.isEmpty()) {
            TypedSpec cur = work.poll();
            if (cur instanceof com.legend.compiler.spec.typed
                    .TypedUserCall uc) {
                String fqn = uc.callee().qualifiedName();
                if ((fqn.equals(com.legend.compiler.spec
                                .ResultEnvelopeSplice.SQL_FQN)
                        || fqn.equals(com.legend.compiler.spec
                                .ResultEnvelopeSplice
                                .SQL_REMOVE_FORMATTING_FQN))
                        && !uc.args().isEmpty()
                        && uc.args().get(0).info().type()
                                != com.legend.compiler.element.type.Type
                                        .Primitive.STRING
                        && (uc.args().size() == 1
                                || uc.args().size() == 2
                                        && uc.args().get(1) instanceof
                                        com.legend.compiler.spec.typed
                                        .TypedCInteger k
                                        && k.value().longValue() >= 0)) {
                    // n > 0 names the n-th ENGINE statement; the arm owns
                    // it only for the two-statement in-list plan (batch
                    // 67) and refuses the rest below
                    return uc;
                }
            }
            if (cur instanceof com.legend.compiler.spec.typed
                    .TypedVariable tv && seenVars.add(tv.name())) {
                com.legend.compiler.spec.typed.TypedLet tl =
                        com.legend.compiler.spec.typed.Lets.binding(letPrefix, tv.name());
                if (tl != null) {
                    work.add(tl.value());
                }
            }
            work.addAll(cur.children());
        }
        return null;
    }

    /** The SQL a golden replays: a bare SQL golden is itself; a plan
     * text ({@code Relational( ... sql = <sql> connection = ...)}, with or
     * without formatting) yields its ONE sql node; several nodes or none
     * = null. */
    static @com.legend.base.Nullable String planReplaySql(String golden) {
        String g = golden.strip();
        String lower = g.toLowerCase(java.util.Locale.ROOT);
        if (lower.startsWith("select") || lower.startsWith("with")
                || lower.startsWith("(select")) {
            return g;
        }
        java.util.regex.Matcher m = PLAN_SQL_NODE.matcher(g);
        String found = null;
        int n = 0;
        while (m.find()) {
            n++;
            found = m.group(1).strip();
        }
        return n == 1 ? found : null;
    }

    /** {@code sql = <sql>} up to the node's {@code connection =} (the
     * formatted form ends the line; the unformatted form runs on). */
    private static final java.util.regex.Pattern PLAN_SQL_NODE =
            java.util.regex.Pattern.compile(
                    "\\bsql\\s*=\\s*(.*?)(?=\\s*(?:\\n\\s*)?connection\\s*=)",
                    java.util.regex.Pattern.DOTALL);

    /** A plan producer found by INLINING the side's helper calls (the
     *  platform's own inliner: parameters replaced by the call's
     *  arguments, the helper's lets substituted forward), with the reduced
     *  let scope the rows leg then binds; or, where the inliner refuses the
     *  helper by name, no producer and why (a value the door counts, never
     *  a side channel: the build's second audit, 2026-12-04). */
    record LookThrough(@com.legend.base.Nullable TypedNativeCall producer, List<TypedSpec> scope,
            @com.legend.base.Nullable String why) {
    }

    /** The plan producer behind {@code side}'s helpers; null where none. Only a refusal the inliner raises by name
     *  (a compile error, a construct not built) is a reason; any other error raises as itself (invariant 4: a defect
     *  of ours is never an unclaimed assert -- the build's second audit). */
    static @com.legend.base.Nullable LookThrough lookThrough(TypedSpec side,
            List<TypedSpec> letPrefix, SpecCompiler specs) {
        List<TypedSpec> reduced;
        try {
            List<TypedSpec> seq = new java.util.ArrayList<>(letPrefix);
            seq.add(side);
            reduced = new com.legend.compiler.spec.UserCallInliner(specs).inlineBody(seq);
        } catch (com.legend.error.LegendCompileException | com.legend.error.NotImplementedException refused) {
            return new LookThrough(null, List.of(), "a helper the inliner refuses ("
                    + refused.getClass().getSimpleName() + ")");
        }
        List<TypedSpec> prefix = new java.util.ArrayList<>(reduced.subList(0, reduced.size() - 1));
        TypedNativeCall producer = findPlanProducer(reduced.get(reduced.size() - 1), prefix);
        return producer == null ? null : new LookThrough(producer, prefix, null);
    }

    /** Whether {@code t}, through the lets it reads, executes a plan ({@code meta::pure::executionPlan::execute}). */
    private static boolean executesAPlan(TypedSpec t, List<TypedSpec> letPrefix) {
        java.util.ArrayDeque<TypedSpec> work = new java.util.ArrayDeque<>();
        work.add(t);
        java.util.Set<String> seenVars = new java.util.HashSet<>();
        while (!work.isEmpty()) {
            TypedSpec cur = work.poll();
            if (cur instanceof TypedNativeCall nc && nc.callee().qualifiedName().equals(
                    com.legend.compiler.element.type.PlatformTypes.EXECUTION_PLAN_EXECUTE)) {
                return true;
            }
            if (cur instanceof com.legend.compiler.spec.typed.TypedVariable tv && seenVars.add(tv.name())) {
                com.legend.compiler.spec.typed.TypedLet tl = com.legend.compiler.spec.typed.Lets.binding(letPrefix,
                        tv.name());
                if (tl != null) {
                    work.add(tl.value());
                }
            }
            work.addAll(cur.children());
        }
        return false;
    }


    static @com.legend.base.Nullable TypedNativeCall findPlanProducer(
            TypedSpec t, List<TypedSpec> letPrefix) {
        if (executesAPlan(t, letPrefix)) {
            // a side that EXECUTES a plan holds its rows, not the plan's text (the one-seam program's build 1, from
            // spike E's d740539: m2m2r's executeProjectWithNestedDerivedProperty compares an executed response's rows
            // as JSON; the arm and the door took its helper's executionPlan(...) for a plan-text producer)
            return null;
        }
        java.util.ArrayDeque<TypedSpec> work = new java.util.ArrayDeque<>();
        work.add(t);
        java.util.Set<String> seenVars = new java.util.HashSet<>();
        while (!work.isEmpty()) {
            TypedSpec cur = work.poll();
            if (cur instanceof TypedNativeCall nc
                    && nc.callee().qualifiedName().equals(
                            com.legend.compiler.element.type.PlatformTypes
                                    .EXECUTION_PLAN)) {
                return nc;
            }
            if (cur instanceof com.legend.compiler.spec.typed
                    .TypedVariable tv && seenVars.add(tv.name())) {
                com.legend.compiler.spec.typed.TypedLet tl =
                        com.legend.compiler.spec.typed.Lets.binding(letPrefix, tv.name());
                if (tl != null) {
                    work.add(tl.value());
                }
            }
            work.addAll(cur.children());
        }
        return null;
    }

    /** The query's one inline in-list, planned: its kind and its values (the zone's spelling for a date-time); its
     *  temp table's name is the golden's, read at the verdict ({@code SqlTextRuns.inListTemps}). The engine numbers
     *  {@code tempTableForIn_N} by plan node and fills it with the query's literal collection, so the table's rows ARE
     *  the query's {@code in([...])} literal, read off the typed query (exactly one inline in-collection). */
    /** An in-list's values as written (a date-time's as its UTC ISO text) and the connection's zone the engine seeds a
     *  date-time temp in, or none: the referee shifts them when it seeds (the build's audit, 2026-12-04: no zone
     *  arithmetic in the harness's main code). */
    record InListSeed(String kind, List<String> values, @com.legend.base.Nullable String zone) {
    }

    static @com.legend.base.Nullable InListSeed inListSeed(TypedSpec query, List<TypedSpec> letPrefix,
            @com.legend.base.Nullable String zone) {
        List<com.legend.compiler.spec.typed.TypedCollection> lists =
                new java.util.ArrayList<>();
        java.util.ArrayDeque<TypedSpec> work = new java.util.ArrayDeque<>();
        // the frame's own query (the exec-read arms resolve it through
        // the splice hook) or the wrapped rows leg; the lets are in scope
        work.add(query);
        work.addAll(letPrefix);
        while (!work.isEmpty()) {
            TypedSpec cur = work.poll();
            if (cur instanceof TypedNativeCall nc
                    && com.legend.builtin.Comparisons.name(nc.callee().qualifiedName()).equals(
                            com.legend.builtin.Pure.IN__ANY_1__ANY_MANY
                                    .qualifiedName())
                    && nc.args().size() == 2
                    && nc.args().get(1) instanceof
                            com.legend.compiler.spec.typed.TypedCollection c) {
                lists.add(c);
            }
            work.addAll(cur.children());
        }
        if (lists.size() != 1) {
            return null;
        }
        String kind = null;
        List<String> values = new java.util.ArrayList<>();
        for (TypedSpec e : lists.get(0).elements()) {
            String k;
            String v;
            if (e instanceof com.legend.compiler.spec.typed.TypedCDate d) {
                k = d.value() instanceof com.legend.values.PureDateLiteral
                        .StrictDate ? "date" : "datetime";
                // the engine seeds the temp in the connection's zone (batch 86): the referee shifts the UTC text there
                String iso = isoTimestamp(d.value());
                v = iso != null ? iso : d.value().canonicalText();
            } else if (e instanceof com.legend.compiler.spec.typed.TypedCString s) {
                k = "string";
                v = s.value();
            } else if (e instanceof com.legend.compiler.spec.typed.TypedCInteger i) {
                k = "integer";
                v = String.valueOf(i.value());
            } else {
                return null;   // an unwitnessed literal kind
            }
            if (kind != null && !kind.equals(k)) {
                return null;
            }
            kind = k;
            values.add(v);
        }
        return kind == null ? null : new InListSeed(kind, values, "datetime".equals(kind) ? zone : null);
    }

    /** The producer node in an argument tree, by EXACT callee FQN
     * (§3.4 — never names, never text). LET-AWARE (§3.2): a variable
     * reference chases its {@code letPrefix} binding — the platform
     * keeps lets as lets, so {@code let sql = toSQLString(...);
     * assertEquals(golden, $sql)} carries the producer BEHIND the
     * variable. Null when absent. */
    static com.legend.compiler.spec.NativeDispatch.@com.legend.base.Nullable RoutineCall findProducer(
            TypedSpec t, List<TypedSpec> letPrefix) {
        java.util.ArrayDeque<TypedSpec> work = new java.util.ArrayDeque<>();
        work.add(t);
        java.util.Set<String> seenVars = new java.util.HashSet<>();
        while (!work.isEmpty()) {
            TypedSpec cur = work.poll();
            if (cur instanceof TypedNativeCall nc) {
                String fqn = nc.callee().qualifiedName();
                if (fqn.equals(TO_SQL_STRING)
                        || fqn.equals(TO_SQL_STRING_PRETTY)
                        || fqn.equals(TO_NON_EXECUTABLE_SQL_STRING)) {
                    return com.legend.compiler.spec.NativeDispatch.RoutineCall.of(nc);
                }
            }
            // the RECEIVER form: SQLResult's qualified property, implemented
            // by the toSQLString routine (NativeFn.JavaRoutine.implementedDerived)
            if (cur instanceof TypedNativeCall dc
                    && com.legend.builtin.NativeFn.JavaRoutine.ofDerived(dc.callee().qualifiedName()).isPresent()) {
                return com.legend.compiler.spec.NativeDispatch.RoutineCall.of(dc);
            }
            if (cur instanceof com.legend.compiler.spec.typed
                    .TypedVariable tv && seenVars.add(tv.name())) {
                com.legend.compiler.spec.typed.TypedLet tl =
                        com.legend.compiler.spec.typed.Lets.binding(letPrefix, tv.name());
                if (tl != null) {
                    work.add(tl.value());
                }
            }
            work.addAll(cur.children());
        }
        return null;
    }

    /** The query's root class when it returns instances (drives the referee's per-property enum decode); null for
     *  relation-shaped results. */
    static @com.legend.base.Nullable String rootClassFqn(
            TypedLambda lam) {
        return lam.body().get(lam.body().size() - 1).info().type()
                instanceof com.legend.compiler.element.type.Type
                        .ClassType ct
                ? ct.fqn() : null;
    }

    /** Whether {@code statement} is an assert that reads legend-engine's SQL text (through the lets it reads): a
     *  text producer ({@code toSQLString} and its kin), a plan handle, an execute's SQL read, or one of the SQL asserts
     *  ({@code assertSameSQL}, the dual golden) -- the asserts whose being unclaimed the door counts (fix 8). */
    static boolean readsSqlText(TypedSpec statement, List<TypedSpec> lets) {
        TypedSpec bare = com.legend.compiler.spec.typed.Lets.bare(statement);
        if (bare instanceof com.legend.compiler.spec.typed.TypedUserCall u
                && (com.legend.compiler.element.type.PlatformTypes.ASSERT_SAME_SQL.equals(u.callee().qualifiedName())
                        || com.legend.compiler.element.type.PlatformTypes.ASSERT_EQUALS_DUAL_GOLDEN.equals(
                                u.callee().qualifiedName()))) {
            return true;
        }
        boolean anAssert = bare instanceof TypedNativeCall n
                && com.legend.builtin.NativeFn.Verdict.of(com.legend.compiler.spec.typed.Calls.calleeIdOf(n))
                        .isPresent();
        return anAssert && (findProducer(bare, lets) != null || findPlanProducer(bare, lets) != null
                || findSqlRead(bare, lets) != null);
    }

    // ---- the door's own reads (the one-seam program's build 1 and its audit, 2026-12-04: moved from the test planner's
    // EngineTextPlanning facade, deleted, and the lowering; each reads public typed and model API alone) ----------------

    /** A date-time literal's ISO timestamp, its missing smaller fields zero; null for a date with no hour (the
     *  lowering's {@code LiteralSpelling.isoTimestamp}, which the lowering keeps for its own use: the harness's own
     *  text of a golden's temp seed over the public literal types, the zone the referee's to apply). */
    private static @com.legend.base.Nullable String isoTimestamp(com.legend.values.PureDateLiteral d) {
        return switch (d) {
            case com.legend.values.PureDateLiteral.DateWithHour h -> h.canonicalText() + ":00:00";
            case com.legend.values.PureDateLiteral.DateWithMinute mi -> mi.canonicalText() + ":00";
            case com.legend.values.PureDateLiteral.DateWithSecond se -> se.canonicalText();
            case com.legend.values.PureDateLiteral.DateWithSubsecond su -> su.canonicalText();
            // a date with no hour is no date-time: its own arms, no default (the hidden-switch checklist's line 7)
            case com.legend.values.PureDateLiteral.Year y -> null;
            case com.legend.values.PureDateLiteral.YearMonth ym -> null;
            case com.legend.values.PureDateLiteral.StrictDate sd -> null;
        };
    }

}
