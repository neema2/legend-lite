// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.base.Nullable;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.typed.ExecutionContext;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedTestDataGen;
import com.legend.lowering.ObjectSites;
import com.legend.platform.Feature;
import com.legend.protocol.spec.ValueSpecification;
import com.legend.sql.dialect.SqlDialect;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

/**
 * The PLANNING half of a body's environment (the planner-driver seam program's S2g, 2026-10-31,
 * docs/PLANNER_DRIVER_SEAM_PROGRAM_2026_10_30.md §3.3): what a statement is planned against and nothing it runs on --
 * the compiled model, the driver runtime, the dialect the plan is written in, the query's lets and the handles' rows
 * the resolver reads, the frame's table renames and bound context, the run's feature flags, the body's one site-id
 * minter (the program's, B9: every statement and both sides of every verdict share it). No session, no trace, no
 * verdict batch: those are the driver's half ({@code com.legend.testplan.BodyDriver.ExecEnv}), which composes this one. Until S2g both halves were one record of
 * the driver's, so no planning helper could leave the driver.
 *
 * <p>{@code queryLets} and {@code planRows} are the body's run-scoped accumulators (the inliner's consumed lets, the
 * handles' lineage rows), shared by every environment derived from the body's: a derived environment changes what
 * it names, never the maps it was handed.
 */
public record PlanEnv(ModelContext ctx, @Nullable String runtimeFqn,
        com.legend.sql.dialect.@Nullable SqlDialect dialect,
        com.legend.database.PlanStyle style,
        Map<String, TypedSpec> queryLets,
        Map<String, String> tableReplace,
        ObjectSites instanceIds,
        Map<String, Map<String, List<List<String>>>> planRows,
        List<ValueSpecification> protocolBody,
        com.legend.compiler.spec.typed.@Nullable ExecutionContext frame,
        Set<Feature> features,
        Set<com.legend.platform.PlanOption> options,
        Function<TypedTestDataGen, String> generatorPlanText,
        List<String> stamps) {

    /** A body's planning environment at its start: empty accumulators, no renames, no frame, no protocol body.
     *  {@code stamps} (the third run-scoped accumulator, the test-is-the-product plan's M9c): the execution-trace stamp
     *  parameters a frame's pre-planned activity rows carry as cells ({@code LazyRows.Parameter}), which every
     *  statement lowered on this environment binds as a String plan parameter ({@code BodyPlanner.lowererFor}) -- the
     *  comment of a frame run by the program's check step at its let, read by a side planned before the program ran.
     *  {@code generatorPlanText}: a test-data generator's plan text ({@code planToString} over the generator's
     *  carrier), which is the generator library's -- a library the planner does not reach, since it also runs the
     *  generator's statements -- handed in by the driver until the generator's planning moves (the seam program's
     *  S2j: the generator's plan a plan of its own). {@code spelling}: the door's (phase D, 2026-11-12), which hands
     *  the engine-text natives their printers -- the edge's, or the product's refusal by name. */
    public static PlanEnv of(ModelContext ctx, @Nullable String runtimeFqn,
            com.legend.sql.dialect.@Nullable SqlDialect dialect,
            com.legend.database.PlanStyle style,
            Set<Feature> features,
            Function<TypedTestDataGen, String> generatorPlanText) {
        return new PlanEnv(ctx, runtimeFqn, dialect, style, new LinkedHashMap<>(), Map.of(),
                // the body is one program: one minter for its objects (B9); the test road's ids keep their own
                // spelling until its layouts converge on the product's (the plan's M5)
                new ObjectSites("i"), new LinkedHashMap<>(), List.of(), null,
                features, Set.of(),
                generatorPlanText, new java.util.ArrayList<>());
    }

    /** This environment reading and registering the plan rows {@code rows} (a program's, shared by its statements:
     *  the test-is-the-product plan's M3f). */
    public PlanEnv withPlanRows(Map<String, Map<String, List<List<String>>>> rows) {
        return new PlanEnv(ctx, runtimeFqn, dialect, style, queryLets, tableReplace, instanceIds, rows, protocolBody, frame,
                features, options, generatorPlanText, stamps);
    }

    /** This environment writing its statements in {@code d}: a test's program on the product's road, its runtime
     *  decided (the test door's effects, the test-is-the-product plan's M3d). */
    /** How the target's database computes with a Float literal (register S20, built 2026-11-17, Phase 5b): the
     *  planning's dialect where it chose one, else the style's for the runtime's database; null where neither is
     *  named. Data for the lowering, which imports no dialect. */
    public com.legend.sql.SqlExpr.FloatLit.@Nullable Kind floatLiteralKind() {
        SqlDialect d = dialect != null ? dialect : runtimeFqn == null ? null
                : style.dialect(com.legend.Compiler.executesOn(ctx, runtimeFqn).type());
        return d == null ? null : d.floatLiteralKind();
    }

    /** This environment recording its consumed lets in {@code lets}, its own: a planning that must leave none in the
     *  body's accumulator -- the SQL-text replay's made-up plan-parameter values, which an appeal's rows are planned under
     *  (G10, 2026-11-16: the body's map took them, and a later read of the body's plan text resolved its parameter by
     *  them, on whichever arm ran after). */
    /** This environment with a copy of its query lets of its own (a planning that adds lets leaves this one's alone). */
    public PlanEnv withOwnQueryLets() {
        return withQueryLets(new LinkedHashMap<>(queryLets));
    }

    public PlanEnv withQueryLets(Map<String, TypedSpec> lets) {
        return new PlanEnv(ctx, runtimeFqn, dialect, style, lets, tableReplace, instanceIds, planRows, protocolBody,
                frame, features, options, generatorPlanText, stamps);
    }

    public PlanEnv withDialect(SqlDialect d) {
        return new PlanEnv(ctx, runtimeFqn, d, style, queryLets, tableReplace, instanceIds, planRows, protocolBody, frame,
                features, options, generatorPlanText, stamps);
    }

    /** The run's feature flags (the caller's execute options'). */
    /** {@code stamp} carried by the statements lowered on this environment (the stamps' accumulator), once: both halves
     *  of the agreement judge plan a frame under the host's stamp (the walker-deletion program, 2026-11-02). */
    public void stamp(String stamp) {
        if (!stamps.contains(stamp)) {
            stamps.add(stamp);
        }
    }

    /** This environment lowering under lite's own planning options ({@link com.legend.platform.PlanOption}). */
    public PlanEnv withOptions(Set<com.legend.platform.PlanOption> o) {
        return new PlanEnv(ctx, runtimeFqn, dialect, style, queryLets, tableReplace, instanceIds, planRows, protocolBody,
                frame, features, o.isEmpty() ? Set.of() : java.util.Collections.unmodifiableSet(java.util.EnumSet.copyOf(o)),
                generatorPlanText, stamps);
    }

    public PlanEnv withFeatures(Set<Feature> f) {
        return new PlanEnv(ctx, runtimeFqn, dialect, style, queryLets, tableReplace, instanceIds, planRows, protocolBody,
                frame, f, options, generatorPlanText, stamps);
    }

    /** The dialect this environment's statements are written in: a test body's environment always names one; the
     *  product's statement road ({@code ProductStatements}) names none, since its caller renders in the runtime's
     *  dialect and nothing on that road writes a statement itself. */
    public SqlDialect writtenIn() {
        return Objects.requireNonNull(dialect, "a statement written on an environment that names no"
                + " dialect: the product's statement road writes none");
    }

    /** The executing frame's bound context (post-processors, time zone, options) -- set where an execute frame is
     *  entered. */
    public PlanEnv withFrame(ExecutionContext f) {
        return new PlanEnv(ctx, runtimeFqn, dialect, style, queryLets, tableReplace, instanceIds, planRows, protocolBody, f,
                features, options, generatorPlanText, stamps);
    }

    public PlanEnv withTableReplace(Map<String, String> tr) {
        return new PlanEnv(ctx, runtimeFqn, dialect, style, queryLets, tr, instanceIds, planRows, protocolBody, frame,
                features, options, generatorPlanText, stamps);
    }

    /** The query's PROTOCOL statements (the source-shaped lets a handle's rows are built from -- the lineage scan
     *  walks the raw query lambda). */
    public PlanEnv withProtocolBody(List<ValueSpecification> body) {
        return new PlanEnv(ctx, runtimeFqn, dialect, style, queryLets, tableReplace, instanceIds, planRows, body, frame,
                features, options, generatorPlanText, stamps);
    }

    public ExecutionContext.PostProcessors postProcessors() {
        return frame == null ? ExecutionContext.PostProcessors.NONE
                : frame.postProcessors();
    }

    /** The frame connection's time zone (every DateTime literal spells in it). */
    public @Nullable String timeZone() {
        return frame == null ? null : frame.timeZone();
    }

    /** An execution's trace text in a TDS cell: {@code id} with the style's comment around it, if it writes one. */
    private com.legend.sql.SqlExpr traceText(com.legend.sql.SqlExpr id) {
        com.legend.database.PlanStyle.TraceCell comment = style.traceCell();
        return comment == null ? id : new com.legend.sql.SqlExpr.Call(com.legend.sql.SqlFn.CONCAT, java.util.List.of(
                new com.legend.sql.SqlExpr.StringLit(comment.before()), id,
                new com.legend.sql.SqlExpr.StringLit(comment.after())));
    }

    /** The style's text facets as the lowering's static helpers read them (a judge's lowering, which holds no
     *  Lowerer; the Lowerer's own, {@link #configure}): each asked with its call's refusal (B8, 2026-11-17). */
    public com.legend.lowering.Styled styled() {
        return new com.legend.lowering.Styled(r -> style.facet(com.legend.lowering.PureOnlyTexts.class, r),
                style.twoForm(com.legend.lowering.LoweringForms.class, com.legend.lowering.ProductLoweringForms.INSTANCE),
                style.twoForm(com.legend.lowering.DateTimeTexts.class, com.legend.lowering.Styled.LITE_DATE_TIMES),
                style.twoForm(com.legend.lowering.ListTexts.class, com.legend.lowering.ProductListTexts.INSTANCE),
                editionTable(), EngineDatabases.on(statementsDatabase()));
    }

    /** SPIKE 4: the database this environment's statements run on, as the runtime's connections declare it; null for
     *  none (no runtime, or one that binds model data alone). */
    private com.legend.model.ConnectionDefinition.@com.legend.base.Nullable DatabaseType statementsDatabase() {
        if (runtimeFqn == null) {
            return null;
        }
        return com.legend.Compiler.executesOn(ctx, runtimeFqn) instanceof com.legend.database.Target.Declared d
                ? d.type() : null;
    }

    /** The door's edition ({@link Edition}): the product's, or a compatibility door's own. */
    public Edition edition() {
        return style.twoForm(Edition.class, LiteEdition.INSTANCE);
    }

    /**
     * REFUSES A QUERY TYPED IN ONE DOOR'S EDITION AND PLANNED IN ANOTHER'S STYLE (step 6B's slice 7; the user's ruling,
     * 2026-11-28: "Slice 2 yes refuse"). A door's comparison is a function the type-checker calls where it types the
     * query ({@code builtin.Comparisons}), so a query typed in lite's edition and planned in a compatibility door's
     * style would be answered by lite's comparisons under the door's table for everything else, and the reverse
     * likewise: one program read two ways. Every door types the query in its own edition ({@code TypedQuery.inEdition})
     * and plans it in its own style; this holds a harness to the same. (Two values compared until the style carries no
     * edition, the one-edition program's E-9: until E-2, 2026-12-01, a comparison setting each, compared by the
     * functions they chose.)
     */
    public void refuseAnothersEdition(com.legend.compiler.spec.SpecCompiler specs) {
        com.legend.compiler.spec.edition.Edition styles = edition().typedIn();
        com.legend.compiler.spec.edition.Edition typed = specs.edition();
        if (typed != styles) {
            throw new IllegalStateException("a query typed in one door's edition (" + typed
                    + ") is planned in another's style (" + styles + "): type it in the edition of the style it is"
                    + " planned in (TypedQuery.inEdition), as the door does");
        }
    }

    /** The edition's table for this environment's statements: made for the database they run on, as the runtime's
     *  connections declare it ({@code Compiler.executesOn}), where the edition's rows depend on it. A runtime that
     *  binds model data alone declares none (it runs on the platform's own engine, register S27, which is no database
     *  of the audience's), so its table is made for no database. The lowering is configured after the resolver has
     *  decided the runtime, so the database is read no earlier than that. */
    private com.legend.lowering.EditionTable editionTable() {
        Edition edition = edition();
        if (!edition.rowsByDatabase() || runtimeFqn == null) {
            return edition.table(null);
        }
        return edition.table(com.legend.Compiler.executesOn(ctx, runtimeFqn) instanceof com.legend.database.Target.Declared d
                ? d.type() : null);
    }

    /** A Lowerer configured by this environment: its frame's time zone, its style's text facets ({@link #styled}: the
     *  texts only legend-pure writes, B8 (i)) and the trace text (legend-engine's result envelope, Phase 6's B5: gone
     *  2026-11-30, part B's B8a, printed at the edge). (A relation's text facet, B17, went 2026-11-25 with stage
     *  B's B2b S5c: a relation's toString, its toCSV and a TDS's csv are lite's own texts, ProductRelationText; this
     *  javadoc stood orphaned above traceText until the review of d6e94cdfe.) */
    public com.legend.lowering.Lowerer configure(com.legend.lowering.Lowerer lowerer) {
        return lowerer.withDbTimeZone(timeZone())
                .withStyled(styled())
                .withTraceText(this::traceText);
    }
}
