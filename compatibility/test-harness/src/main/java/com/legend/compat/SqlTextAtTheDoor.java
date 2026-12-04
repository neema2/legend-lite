// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.TypedQuery;
import com.legend.base.Nullable;
import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedJudgedAtEdge;
import com.legend.compiler.spec.typed.TypedLambda;
import com.legend.compiler.spec.typed.TypedLet;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedPackageableRef;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedUserCall;
import com.legend.testexecutionplan.Extension;
import com.legend.testexecutionplan.HostJudgment;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * SPIKE E (throwaway): AN SQL-TEXT ASSERT RECOGNISED ONCE, AT THE DOOR. The door's one rewrite of a test body, before
 * the body is planned, after the print rule's ({@link UpstreamPrints#marked}): an assert that compares legend-engine's
 * SQL text with ours is replaced, where it stands, by one generic node ({@link TypedJudgedAtEdge}) that says, as data,
 * the sides to plan -- the golden and our text (compared), our rows and the page population (read by the edge on demand)
 * -- and the edge's own record ({@link Judged}), which the planners carry and never read. The test planner plans the
 * node as it plans any assert's sides ({@code AssertVerdicts.planJudgedAtEdge}); at the verdict the run hands the edge
 * the two texts, the demand's planned facts and a reader of the demand ({@link #judged}).
 *
 * <p>STAGE 2 claims ONE shape, the commonest: {@code assertEquals(golden, sqlRemoveFormatting($result))} (or
 * {@code sql($result)}) at a body's root, no caller's message, the golden a literal or a let of one, the result an
 * {@code execute(...)} frame let, the first statement read, the frame's query with no statement lets, no population or
 * in-list temp golden. Everything else is left as written, for the old arm.
 */
public final class SqlTextAtTheDoor {

    private SqlTextAtTheDoor() {
    }

    /**
     * THE EDGE'S RECORD OF ONE SQL-TEXT ASSERT, MADE AT THE DOOR: what {@link Appeal} and {@link EngineTextJudgment}
     * carry, but for what only planning knows -- each demand side's shape or failure and the target they read, which the
     * planner hands over in the judgment ({@link HostJudgment.EdgeJudged#reads}, {@code on}).
     *
     * @param name         the assert's name in the failure's words (the arm's)
     * @param golden       the golden text, its chained-plan warning stripped
     * @param population   whether the demand's second side is the page population
     * @param mappingFqn   the mapping our rows go through
     * @param classFqn     the root class
     * @param gates        the replay facts
     * @param seed         the in-list seed, or none
     * @param enums        the enumerations our rows may hold, decoded under the mapping: the frame query's enumeration
     *                     types and the root class's (a superset; the verdict keeps those the rows' shape holds)
     */
    record Judged(String name, String golden, boolean population, @Nullable String mappingFqn,
            @Nullable String classFqn, boolean extentSubset, boolean ordered, @Nullable List<String> sortKeys,
            Appeal.@Nullable InListSeed seed, com.legend.testexecutionplan.EnumFacts enums)
            implements TypedJudgedAtEdge.Judgment, Extension {
    }

    /** {@code typed} with each SQL-text assert this door claims replaced by its node; the query itself where none. */
    public static TypedQuery marked(TypedQuery typed) {
        List<TypedSpec> body = typed.body();
        List<TypedSpec> out = new ArrayList<>(body.size());
        List<TypedSpec> lets = new ArrayList<>();
        boolean changed = false;
        for (TypedSpec statement : body) {
            TypedSpec r = statement instanceof TypedLet ? statement : judgedOrNull(statement, lets, typed);
            if (r == null) {
                r = statement;
            }
            changed |= r != statement;
            out.add(r);
            if (statement instanceof TypedLet) {
                lets.add(statement);
            }
        }
        return changed ? typed.withBody(out) : typed;
    }

    /** The lets a statement's planning reads as its prefix: the frame lets ({@code execute(...)}'s results) are the
     *  planner's frames, never its let prefix. */
    private static List<TypedSpec> prefixOf(List<TypedSpec> lets) {
        List<TypedSpec> out = new ArrayList<>(lets.size());
        for (TypedSpec s : lets) {
            TypedSpec rhs = com.legend.planner.LetPlanner.rhs((TypedLet) s);
            if (rhs instanceof TypedNativeCall nc && com.legend.builtin.NativeFn.Handle.runsAFrame(nc.callee().id())) {
                continue;
            }
            out.add(s);
        }
        return out;
    }

    /** {@code statement}'s node, where it is the claimed shape; null otherwise. */
    private static @Nullable TypedSpec judgedOrNull(TypedSpec statement, List<TypedSpec> lets, TypedQuery typed) {
        if (!(statement instanceof TypedNativeCall call) || call.args().size() != 2
                || com.legend.builtin.NativeFn.Verdict.of(com.legend.compiler.spec.typed.Calls.calleeIdOf(call))
                        .orElse(null) != com.legend.builtin.NativeFn.Verdict.ASSERT_EQUALS) {
            return null;
        }
        com.legend.compiler.spec.SpecCompiler specs = typed.specs();
        List<TypedSpec> prefix = prefixOf(lets);
        List<TypedSpec> args = com.legend.compiler.spec.ExecuteChainAssembly.narrowSideStamps(call.args(), prefix,
                specs);
        if (SqlTextVerdicts.findProducer(args.get(0), prefix) != null
                || SqlTextVerdicts.findProducer(args.get(1), prefix) != null) {
            return null;   // a toSQLString producer: not this shape
        }
        TypedUserCall r0 = SqlTextVerdicts.findSqlRead(args.get(0), prefix);
        TypedUserCall r1 = SqlTextVerdicts.findSqlRead(args.get(1), prefix);
        if ((r0 == null) == (r1 == null)) {
            return null;
        }
        TypedSpec oursSide = r0 != null ? args.get(0) : args.get(1);
        TypedSpec goldenSide = r0 != null ? args.get(1) : args.get(0);
        TypedUserCall read = r0 != null ? r0 : r1;
        if (SqlTextVerdicts.readIndex(read) != 0) {
            return null;
        }
        // the golden, read where the program writes it: a literal, or a let of one
        TypedSpec g = goldenSide instanceof com.legend.compiler.spec.typed.TypedVariable
                ? com.legend.compiler.spec.typed.Lets.bound(goldenSide, prefix) : goldenSide;
        if (!(g instanceof TypedCString gs)) {
            return null;
        }
        // our text: a String (or Any) to one, as the arm reads it
        if (!(oursSide.info().type() == com.legend.compiler.element.type.Type.Primitive.STRING
                || com.legend.compiler.element.type.PlatformTypes.isAny(oursSide.info().type()))
                || !(oursSide.info().multiplicity() instanceof com.legend.compiler.element.type.Multiplicity.Bounded b
                        && b.isToOne())) {
            return null;
        }
        // the frame behind the result: the frame let the variable names, its execute(...) as written
        TypedSpec resultArg = read.args().get(0);
        if (!(resultArg instanceof com.legend.compiler.spec.typed.TypedVariable rv)) {
            return null;
        }
        TypedLet frameLet = com.legend.compiler.spec.typed.Lets.binding(lets, rv.name());
        if (frameLet == null || !(com.legend.planner.LetPlanner.rhs(frameLet) instanceof TypedNativeCall ec)
                || !com.legend.builtin.NativeFn.Handle.isExecute(ec.callee().id()) || ec.args().size() < 2) {
            return null;
        }
        Frame fm = frame(ec, prefix, specs);
        String golden = SqlTextReferee.stripChainedPlanWarning(gs.value());
        // the routes the arm takes by the golden's text: the main statement, its values, no population or temps
        if (!SqlTextVerdicts.statementLets(fm.query()).isEmpty()) {
            return null;
        }
        if (SqlTextVerdicts.populationShape(golden, fm.query()) != null) {
            return null;
        }
        TypedSpec rowsRead = com.legend.compiler.spec.AssertConditions.valuesRead(resultArg);
        List<TypedSpec> demand = new ArrayList<>(2);
        demand.add(rowsRead);
        if (fm.populationRead() != null) {
            demand.add(fm.populationRead());
        }
        SqlTextVerdicts.InListSeed seed = fm.query() == null ? null
                : SqlTextVerdicts.inListSeed(fm.query(), prefix, fm.context().timeZone());
        Judged judged = new Judged("assertEquals", golden, fm.populationRead() != null, fm.mapping(), fm.cls(),
                fm.gates().extentSubset(), fm.gates().ordered(), fm.gates().sortKeys(),
                seed == null ? null : new Appeal.InListSeed(seed.kind(), seed.values()),
                enumsOf(typed.context(), fm.mapping(), fm.cls(), fm.query()));
        String listenerName = com.legend.builtin.Comparisons.name(
                java.util.Objects.requireNonNull(com.legend.compiler.spec.typed.Calls.calleeOf(call)));
        return new TypedJudgedAtEdge(listenerName, "assertEquals",
                List.of(SqlTextReferee.text(golden), oursSide), demand, judged, call.info());
    }

    /** The frame facts the arm reads off the frame's {@code execute(...)} ({@code SqlTextVerdicts.frameMappingAndClass}),
     *  read off the frame let as the program writes it. */
    private record Frame(@Nullable String mapping, @Nullable String cls, ReplayGates gates,
            @Nullable TypedSpec populationRead, @Nullable TypedSpec query,
            com.legend.compiler.spec.typed.ExecutionContext context) {
    }

    private static Frame frame(TypedNativeCall ec, List<TypedSpec> prefix, com.legend.compiler.spec.SpecCompiler specs) {
        String mapping = ec.args().get(1) instanceof TypedPackageableRef m ? m.fullPath() : null;
        TypedSpec lamArg = com.legend.compiler.spec.typed.Lets.bound(ec.args().get(0), prefix);
        String cls = lamArg instanceof TypedLambda lam && !lam.body().isEmpty()
                ? SqlTextVerdicts.rootClassFqn(lam) : null;
        TypedPackageableRef mappingRef = ec.args().get(1) instanceof TypedPackageableRef mr ? mr : null;
        com.legend.compiler.spec.typed.ExecutionContext context = ec.args().size() >= 3
                ? com.legend.edge.RuntimeContexts.boundContext(ec.args().get(2), prefix, specs)
                : com.legend.compiler.spec.typed.ExecutionContext.NONE;
        TypedSpec chain = lamArg instanceof TypedLambda lam2 && !lam2.body().isEmpty()
                ? lam2.body().get(lam2.body().size() - 1) : null;
        ReplayGates gates = chain != null ? ReplayGates.of(chain, prefix) : ReplayGates.NONE;
        TypedSpec populationRead = chain != null && mappingRef != null
                ? com.legend.testplan.EngineTextPlanning.unpagedRead(SqlTextReferee.fromWrapped(chain, mappingRef,
                        context))
                : null;
        return new Frame(mapping, cls, gates, populationRead, lamArg, context);
    }

    /** The enumerations our rows may hold, decoded under {@code mapping}: every enumeration type the frame's query
     *  names, and the root class's enumeration properties ({@code JudgmentFacts.enumsOf} over those types). */
    private static com.legend.testexecutionplan.EnumFacts enumsOf(com.legend.compiler.element.ModelContext ctx,
            @Nullable String mapping, @Nullable String cls, @Nullable TypedSpec query) {
        Set<String> types = new LinkedHashSet<>();
        if (query != null) {
            java.util.ArrayDeque<TypedSpec> work = new java.util.ArrayDeque<>();
            work.add(query);
            while (!work.isEmpty()) {
                TypedSpec n = work.poll();
                collectEnums(n.info().type(), types);
                work.addAll(n.children());
            }
        }
        List<com.legend.testexecutionplan.SideShape.Column> columns = new ArrayList<>();
        for (String t : types) {
            columns.add(new com.legend.testexecutionplan.SideShape.Column(t, t, null));
        }
        com.legend.testexecutionplan.SideShape shape = new com.legend.testexecutionplan.SideShape(
                com.legend.testexecutionplan.SideShape.Kind.TABULAR, "", columns, List.of(), false, false, 0, "",
                false, false, false);
        return com.legend.testplan.EngineTextPlanning.enumsOf(ctx, mapping, cls, shape);
    }

    private static void collectEnums(com.legend.compiler.element.type.@Nullable Type t, Set<String> out) {
        if (t instanceof com.legend.compiler.element.type.Type.EnumType e) {
            out.add(e.fqn());
        } else if (t instanceof com.legend.compiler.element.type.Type.RelationType r) {
            for (var c : r.columns()) {
                collectEnums(c.type(), out);
            }
        }
    }

    /**
     * THE VERDICT OF A DOOR'S SQL-TEXT ASSERT, at its step: the two texts compared (equal holds), else the appeal made
     * from the door's record and the demand's planned facts, decided now.
     */
    static com.legend.testexecutionplan.TypedSide judged(Judged d, HostJudgment.EdgeJudged j,
            List<com.legend.testexecutionplan.TypedSide> sides, Appeals run,
            java.util.function.IntFunction<com.legend.testexec.Rows> demanded) {
        if (sides.size() != 2) {
            throw new IllegalStateException(d.name() + ": the engine-text step handed " + sides.size()
                    + " sides, two texts expected");
        }
        String golden = SqlTextReferee.scalarString(sides.get(0));
        String ours = SqlTextReferee.scalarString(sides.get(1));
        if (golden == null || !d.golden().equals(golden)) {
            throw new IllegalStateException(d.name() + ": the verdict step's golden is not the golden the door read");
        }
        if (ours == null) {
            return SqlTextReferee.fail(d.name() + " (sql-text): our text side, a String to one, read no string at the"
                    + " verdict step");
        }
        if (golden.equals(ours)) {
            return com.legend.testexecutionplan.Verdicts.ok();
        }
        return run.decidedAtTheDoor(appeal(d, j), golden, ours, j.demand(), demanded);
    }

    /** The appeal the arm made at planning, made here from the door's record and the planner's facts. */
    private static Appeal appeal(Judged d, HostJudgment.EdgeJudged j) {
        if (j.reads().isEmpty() || j.on() == null) {
            throw new IllegalStateException(d.name() + " (sql-text): an appeal whose rows were not planned with its"
                    + " assert");
        }
        Appeal.Read rows = read(j.reads().get(0));
        Appeal.Read population = d.population() ? read(j.reads().get(1)) : Appeal.Read.NONE;
        return new Appeal(0, d.name(), Appeal.Kind.ROWS, null, new Appeal.Rows(rows, population, null, d.mappingFqn(),
                d.classFqn(), d.extentSubset(), d.ordered(), d.sortKeys(), null, Map.of(), List.of(), d.seed(),
                java.util.Objects.requireNonNull(j.on()), enums(d, rows.shape())));
    }

    private static Appeal.Read read(HostJudgment.DemandRead r) {
        if (r.unlistedClass() != null) {
            return new Appeal.Read(null, null, null, new Appeal.Unlisted(r.unlistedClass(), r.unlistedMessage()));
        }
        return new Appeal.Read(r.demand(), r.shape(), r.failure());
    }

    /** {@code JudgmentFacts.enumsOf} over the rows' planned shape, from the door's superset: the shape's columns whose
     *  type is an enumeration, then the root class's enumeration properties; each one's decode. */
    private static Appeal.Enums enums(Judged d, com.legend.testexecutionplan.@Nullable SideShape shape) {
        com.legend.testexecutionplan.EnumFacts f = d.enums();
        Set<String> enums = new LinkedHashSet<>();
        for (com.legend.testexecutionplan.SideShape.Column column : shape == null
                ? List.<com.legend.testexecutionplan.SideShape.Column>of() : shape.columns()) {
            if (f.enums().contains(column.type())) {
                enums.add(column.type());
            }
        }
        Map<String, String> properties = f.properties();
        enums.addAll(properties.values());
        Map<String, Map<String, String>> decodes = new LinkedHashMap<>();
        if (d.mappingFqn() != null) {
            for (String e : enums) {
                Map<String, String> decode = f.decodes().get(e);
                if (decode != null) {
                    decodes.put(e, decode);
                }
            }
        }
        return new Appeal.Enums(List.copyOf(enums), decodes, properties);
    }
}
