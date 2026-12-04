// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.testing.SourceFiles;
import com.tngtech.archunit.core.domain.JavaAccess;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaCodeUnit;
import com.tngtech.archunit.core.domain.JavaConstructor;
import com.tngtech.archunit.core.domain.JavaField;
import com.tngtech.archunit.core.domain.JavaFieldAccess;
import com.tngtech.archunit.core.domain.JavaMethod;
import com.tngtech.archunit.core.domain.JavaModifier;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A PRODUCT MEMBER ONLY THE EDGE USES IS COUNTED (J40 of the edge audit, the orchestrator's order of 2026-11-18 on the
 * confirmation audit's suspected list: "a product public member whose only callers are com.legend.edge is counted,
 * unless it is a pinned hook"). A public member of a product class -- a method, a constructor, a field -- that the
 * edge uses and nothing else in the product's, the hosts' and the edge's jars uses is the edge's work standing in the
 * product. Each one is an open census line ({@link #OPEN}, by its audit id) until it moves to the edge, or until it is
 * ruled a product API the edge reads ({@link #READ_API}, with the reason, not counted). The two together are exact, so
 * a new one is seen.
 *
 * <p>Not counted:
 * <ul>
 *   <li>a member of a hook type, or of a class implementing one ({@code HookLambdasTest.hookTypes()}: the hook is the
 *       edge's extension point, HookRulingTest's);</li>
 *   <li>a method overriding a supertype's: it is reached by dispatch, never by its own name;</li>
 *   <li>a synthetic or bridge member;</li>
 *   <li>a member nothing uses (dead code is another question).</li>
 * </ul>
 * A use from the member's own class, or from a host's door jar outside {@code com.legend.edge}, is a product use. A
 * compile-time constant is inlined where it is read, so its bytecode shows no reader: a static final String or
 * primitive with none is read from the sources the guard rails declare ({@code Owner.NAME}, or a static import of it).
 * Named limits: a constant read only through a wildcard static import is not seen, and a {@code Name.CONSTANT} in a
 * product file reads as a product use whichever {@code Name} it means (both fail toward counting less).
 */
@Tag("guardrail")
class EdgeOnlyMembersTest {

    /** The members only the edge uses that MOVE to the edge or are DELETED (the orchestrator's triage ruling of
     *  2026-11-18), each "member" -> "J40.Class OWNER KIND (date): why": ONE CENSUS LINE PER CLASS ({@link #lines}),
     *  listing its members here (J33's and J40's audit items fold into it). Shrink-only: a member leaves when it moves,
     *  and its class's line closes with its last. */
    static final Map<String, String> OPEN = Map.ofEntries(
            // (ExecuteChainAssembly#concatenated and NativeFn$OperatorRun#fqn: ruled READ_API by the orchestrator 2026-11-18,
            // train 18, below -- J40.ExecuteChainAssembly and J40.NativeFn close)
            // (PlanStyle$Activity#engines(): gone 2026-11-18 by F's J40.PlanStyle commit, 7bd52379 -- the activity SQL a
            // two-form hook, planner.ActivityTexts, the edge's form legend-engine's text; J40.PlanStyle closes)
            // (ScanRelations#rootImpl, both overloads: moved 2026-11-18 by E-Java's j40c, 71be053489, to the edge's
            // SetImplementations -- J40.ScanRelations closes)
            // (VerdictSql#textEquals: moved 2026-11-18 by E-Java's j40c, 9dd14f6fdc -- the product keeps constantTextsEqual,
            // READ_API below; J40.VerdictSql closes)
            // found 2026-11-18 on train 19's trial (the host train's pre-merge cb7d660910 on guards d539d3dfd5, the GUARD
            // stream), counted until ruled -- each with its owner and the proposed ruling:
            // (J40.ModelInput: MOVED 2026-11-18 by the TS host, the orchestrator's ruling -- legend-engine's request model
            // context is com.legend.edge.ModelInput, read by PureV1Routes, TestDataRoutes and EngineGrammar; its four
            // members here and its two READ_API rows below go with it. J40.ModelInput closes)
            // (Compiler#compileErrors(PureModelContextData, Function): found 2026-11-18 by J40.ModelInput's move, the TS
            // host's; ruled READ_API by the orchestrator the same day, below -- J40.Compiler closes)
            // (RaisedErrors$Raised#statement: ruled READ_API by the orchestrator 2026-11-18, train 19, below -- J40.RaisedErrors
            // closes; SavedQueries#reshaped: MOVED 2026-11-18 by E-P5's 4eb39b2a4f, edge.StoreWords reads lite's
            // answer itself -- J40.SavedQueries closes)
            );
            // re-measured 2026-11-18 on train 15 1931d419b1 (the GUARD stream's re-cut): train 15 closed seven pins
            // (PlatformTypes' TO_SQL_STRING and TO_SQL_STRING_PRETTY, BodyPlanner#pushDownEnums, QueryParameters$Declared's
            // planParam and signature, AggregationAwareRouting#mainSetId, Verdicts#scalarString -- two class lines gone,
            // J40.AggregationAwareRouting and J40.Verdicts) and left three members only the edge uses, pinned here: J29's
            // %r newline form (VerdictSql), J29's legend-pure sort for assertSameElements' words (PureAsserts, a new class
            // line) and J31's residue, a declared parameter's multiplicity (QueryParameters)
            // re-measured on train 16 b836ff636f (2026-11-18, the GUARD stream): 25 rows closed by the train's landings --
            // E-Java's J40 (185d54a494: PlatformTypes' three DDL names, CanonicalDivergence#probeGridText, ReplayGates'
            // three, AssertConditions#extentSubset, ExecutionContext#withPostProcessors, PostProcessors#withNonExecutable,
            // PlanConnection#planText), F's J40 census (e92c465d: SqlTextInputs' seven, BodyPlanner#boundContext x2,
            // TypedQuery#answersADiagnostic) and F's a55e1147 (AssertConditions#text): the J40.CanonicalDivergence,
            // J40.AssertVerdicts, J40.AssertConditions, J40.ExecutionContext, J40.SqlTextInputs, J40.BodyPlanner and
            // J40.TypedQuery lines go; one found: legend-engine's toSQL native's name, its reader moved with F's
            // SqlTextInputs to the edge
            // (PlatformTypes#TO_SQL: gone 2026-11-18 by F's J40.PlatformTypes commit -- the edge's SqlTextInputs names
            // the toSQL handle by the native registry's member, NativeFn.Handle.TO_SQL; J40.PlatformTypes closes)
            // (PlatformTypes#TO_NON_EXECUTABLE_SQL_STRING and VerdictSql#reprNewlines: moved to the edge 2026-11-18 by
            // E-Java's j40b, 9099e1d6d3 and 0f2eba0c85, train 17 -- J40.PlatformTypes stays open on TO_SQL, J40.VerdictSql
            // on textEquals)
            // (testexec.PureAsserts#sorted: ruled READ_API by the orchestrator 2026-11-18, below -- J40.PureAsserts closes)

    /** The members only the edge uses that are a product API the edge reads (READ_API: a fact the product owns and names
     *  in lite's terms; the orchestrator's triage ruling of 2026-11-18), each with its dated reason. Not counted. */
    static final Map<String, String> READ_API = Map.ofEntries(
            // B3 step 5 (the one equality; the user's ruling of 2026-11-24, "Love it"): the typer's marker of a comparison
            // across types, its components what a door reads to answer it (the product refuses the whole marker); and
            // the catalog's assertSameElements overloads, which the door's order-free rewrite builds its typed call from
            // (TypedCrossTypeComparison#kind() and #operator(): the product reads them too since 2026-11-27, the edition
            // program's step 6 -- lite's setting keeps a generic body's comparison for its call by its kind and operator,
            // compiler.spec.LiteCrossTypeRule -- no longer the edge's alone, so their pins are deleted: a shrink)
            // (TypedCrossTypeComparison#left() and #right(): the product reads them too since 2026-11-26, the literal
            // rule, compiler.spec.NumberLiterals -- no longer the edge's alone, so their pins are deleted: a shrink)
            // 2026-11-26 (the edition program's step 2b: the comparison setting in the type-checker): the door hands
            // the type-checker its setting for the query here; lite's own road never asks (lite's setting is the spec
            // compiler's own), so only the compatibility doors call it
            Map.entry("com.legend.compiler.spec.CrossTypeComparisons#in(java.util.List)",
                    "2026-11-26: the markers a typed body holds, read by legend-pure's door to refuse by name the one"
                            + " comparison its setting cannot answer yet, once the query is typed (the independent"
                            + " audit of step 2b, finding 1); the product's planner refuses a marker through refuse()"),
            // the one-edition proof's P3 (2026-12-02; landed with L3 under item 22 (3) of the plan of record): the row record legend-engine's edition rows
            // name -- the edition's data is the edge's, the functions the core's (Pure#AT_LEGEND_LITE_SUBSTRING_AS_THE_DATABASE
            // and #AT_LEGEND_LITE_TRIM_AS_THE_DATABASE: the product reads them too since the same day, the lowering's
            // refusal of an unsettled one by name, lowering.Scalars -- no longer the edge's alone, so their pins are
            // deleted: a shrink)
            Map.entry("com.legend.compiler.spec.edition.EditionRows$DatabaseRow#<init>(java.util.Set,"
                    + " com.legend.model.FunctionId, com.legend.model.FunctionId, java.lang.String)",
                    "2026-12-02: a function's answer per database, a row an edition the edge contributes states"),
            // L4 (2026-12-03, the one-edition plan of record, approved by kind under its item 22 (3)): the rest of the row
            // records an edition the edge contributes states -- a function's answer per database over several database
            // groups (DatabaseRow over its Ofs), and the function the type-checker writes when a typed fact holds
            // (WhenTyped, with or without the word its last argument carries); the data is the edge's, the functions the
            // core's
            Map.entry("com.legend.compiler.spec.edition.EditionRows$DatabaseRow#<init>(java.util.List,"
                    + " com.legend.model.FunctionId, java.lang.String)",
                    "2026-12-03: a function's answer per database group, a row an edition the edge contributes states"),
            Map.entry("com.legend.compiler.spec.edition.EditionRows$Of#<init>(java.util.Set, com.legend.model.FunctionId)",
                    "2026-12-03: one database group's function in a row an edition the edge contributes states"),
            Map.entry("com.legend.compiler.spec.edition.EditionRows$WhenTyped#<init>("
                    + "com.legend.compiler.spec.edition.EditionRows$Fact, com.legend.model.FunctionId)",
                    "2026-12-03: the function the type-checker writes when a typed fact holds, a row an edition the edge"
                            + " contributes states"),
            Map.entry("com.legend.compiler.spec.edition.EditionRows$WhenTyped#<init>("
                    + "com.legend.compiler.spec.edition.EditionRows$Fact, com.legend.model.FunctionId, java.lang.String)",
                    "2026-12-03: the function the type-checker writes when a typed fact holds, with its last argument's"
                            + " word, a row an edition the edge contributes states"),
            // L7 (2026-12-03, census C05, the user's "7 okay"): the words an activity's comment is joined into, a row
            // legend-engine's and legend-pure's editions the edge contributes state; the type-checker writes the join
            Map.entry("com.legend.compiler.spec.edition.EditionRows$TraceWords#<init>(java.lang.String, java.lang.String)",
                    "2026-12-03: the words a trace comment is joined into, a row an edition the edge contributes states"),
            Map.entry("com.legend.TypedQuery#inEdition(com.legend.compiler.spec.edition.Edition)",
                    "2026-11-26, 2026-12-01: the edition a door types the query it admits in (the edition program's step"
                            + " 2b, as a comparison setting, comparing(CrossTypeRule); the one value since the"
                            + " one-edition program's E-2)"),
            Map.entry("com.legend.compiler.spec.typed.TypedUserCall#pos()",
                    "2026-11-30: a user call's source position, read by compat/LineageTreeLines at the compatibility door"
                            + " (step 9's S10: the lineage-tree golden's two branches, out of the test runner's"
                            + " AssertVerdicts, which read it there); the product reads a typed node's position"
                            + " through its other kinds"),
            // (Pure#AT_ASSERTS_ASSERT_SAME_ELEMENTS: deleted 2026-11-27, a shrink -- the product reads it again: the
            // typer's comparison rule reads an assert's two sides, compiler.spec.EqualityClasses)
            // (EnvelopeParts#relation/#objects, RelationParts#names/#typeNames/#cells: moved 2026-11-18 to
            // HookRulingTest.HOOK_ENTRIES by the orchestrator's ruling -- the ResultEnvelopes facet's argument types)
            // the orchestrator's ruling of 2026-11-18 (train 18, J40.VerdictSql, E-Java's 9dd14f6fdc): VerdictSql keeps the
            // verdict builder in lite's terms; what the texts are (a golden SQL text and ours) is the edge's SqlTextVerdicts'
            // -- J40.VerdictSql closes
            // (VerdictSql#constantTextsEqual, 2026-11-18: deleted with its one composer, the edge's SQL-text rows under
            // the database judge -- A4 of the compatibility program, stage A ratified by the user 2026-11-19; moved
            // down by the user's ruling of 2026-11-19 ~20:45 ("Approved to move guards down"))
            // (ExistsSites#alias and #zones, E-SQL's 612b194708: filed HOOK_ENTRIES, not READ_API, 2026-11-18 by the GUARD
            // stream on the orchestrator's ruling for the ResultEnvelopes parts -- a hook's argument type beside it,
            // LoweringForms.existsJoin's; HookRulingTest)
            // (ruled READ_API by the orchestrator, 2026-11-18, train 18, on the GUARD stream's triage of E-Java's b70d85ab9:
            // ExecuteChainAssembly#concatenated, the typed string::plus, and NativeFn$OperatorRun#fqn(), its platform name
            // -- the edge's EngineExecutedValues built its envelope with them: gone from the edge 2026-11-30 with it, part
            // B's B8b; a shrink)
            // (PureAsserts#sorted, READ_API by the orchestrator's ruling of 2026-11-18: gone 2026-11-21, item 3's S2, with
            // its one caller, the edge's EdgeHostWords -- a shrink)
            // the orchestrator's ruling at J40 (2026-11-18, E-Java's 185d54a494): a plan connection's facts stay READ_API,
            // its engine spelling the edge's printer's -- left the edge's alone to read when planText moved (train 16)
            Map.entry("com.legend.compiler.spec.typed.ExecutionContext$PlanConnection#className()",
                    "2026-11-18: a plan connection's own fact, its class (the orchestrator's ruling at J40; planText moved to the edge's EnginePlans)"),
            Map.entry("com.legend.compiler.spec.typed.ExecutionContext$PlanConnection#type()",
                    "2026-11-18: a plan connection's own fact, its database type (the orchestrator's ruling at J40; planText moved to the edge's EnginePlans)"),
            // ruled READ_API by the orchestrator (2026-11-18, as F asks, F's e92c465d): which specification carries a
            // connection's test data is the model's vocabulary (a database's name, LocalH2), and lite's product reads a
            // connection's own test data as loads; the J40.ConnectionSpecification line goes
            Map.entry("com.legend.model.ConnectionSpecification#carryingTestData(java.lang.String)",
                    "2026-11-18: the model's vocabulary, which specification carries a connection's test data (the orchestrator's ruling, as F asks)"),
            // ruled READ_API by the orchestrator (2026-11-18, on the re-cut's triage): a declared parameter's multiplicity
            // is lite's own fact about the user's query, though only the edge's printer reads it today -- the line
            // between L-B's shape and a real fact is what it MEANS, not who reads it; the J40.QueryParameters line goes
            Map.entry("com.legend.planner.QueryParameters$Declared#multiplicity()",
                    "2026-11-18: lite's own fact about the user's query, a declared parameter's multiplicity (the orchestrator's ruling)"),
            // re-ruled READ_API by the orchestrator (2026-11-18, on E-SQL's five): MappingDefinition's enum and
            // AggregationAware facts are lite's own model facts, read by the edge (stamped at phase E; no reach-back
            // growth) -- the J40.MappingDefinition line goes
            Map.entry("com.legend.model.MappingDefinition$EnumColumn#column()",
                    "2026-11-18: lite's mapping's own enum-mapping fact, read by the edge's plan text (the orchestrator's ruling on E-SQL's five)"),
            Map.entry("com.legend.model.MappingDefinition$EnumColumn#enumMappingId()",
                    "2026-11-18: lite's mapping's own enum-mapping fact, read by the edge's plan text (the orchestrator's ruling on E-SQL's five)"),
            Map.entry("com.legend.model.MappingDefinition$EnumColumn#table()",
                    "2026-11-18: lite's mapping's own enum-mapping fact, read by the edge's plan text (the orchestrator's ruling on E-SQL's five)"),
            // (MappingDefinition$RelationalSource$Table#aggregationAwareMain(): the product reads it again since
            // 2026-12-03, census C15 -- AggregationAwareRouting.mainSet, the routed set a product fact)
            Map.entry("com.legend.model.MappingDefinition$RelationalSource$Table#enumColumns()",
                    "2026-11-18: lite's mapping's own enum-mapping fact, read by the edge's plan text (the orchestrator's ruling on E-SQL's five)"),
            // re-ruled READ_API by the orchestrator (2026-11-18, to E-Java): the facts are lite's own, read by the edge's
            // printer; PlanConnection.planText, legend-engine's plan text line, stays OPEN
            Map.entry("com.legend.compiler.spec.typed.ExecutionContext#connectionInstance()",
                    "2026-11-18: lite's execution frame's own connection fact (the orchestrator's ruling to E-Java)"),
            Map.entry("com.legend.compiler.spec.typed.ExecutionContext#connectionName()",
                    "2026-11-18: lite's execution frame's own connection fact (the orchestrator's ruling to E-Java)"),
            Map.entry("com.legend.compiler.spec.typed.ExecutionContext#quoteIdentifiers()",
                    "2026-11-18: lite's execution frame's own quoting fact (the orchestrator's ruling to E-Java)"),
            Map.entry("com.legend.compiler.spec.typed.ExecutionContext#storeFqn()",
                    "2026-11-18: lite's execution frame's own store fact (the orchestrator's ruling to E-Java)"),
            Map.entry("com.legend.compiler.spec.typed.TypedFrom#connectionName()",
                    "2026-11-18: lite's from()'s own connection name (the orchestrator's ruling to E-Java)"),
            Map.entry("com.legend.compiler.spec.typed.TypedTableReference#accessor()",
                    "2026-11-18: lite's table reference's own accessor (the orchestrator's ruling to E-Java)"),
            // (com.legend.testplan.BodyDriver$ExecEnv#appealOn(): no longer the edge's alone, 2026-12-04, the one-seam program's build 1 -- the old SQL-text arm and
            // its held appeals, which alone reached it from the edge, deleted; a shrink)
            Map.entry("com.legend.Compiler$Target#<init>(java.lang.String)",
                    "2026-11-18: a query's execution target (U3), lite's own; the edge's appeal codec rebuilds and reads it"),
            Map.entry("com.legend.Compiler$Target#store()",
                    "2026-11-18: a query's execution target (U3), lite's own; the edge's appeal codec rebuilds and reads it"),
            Map.entry("com.legend.TypedQuery#runtime(java.lang.String)",
                    "2026-11-18: the runtime a query runs on, lite's one rule for every door"),
            Map.entry("com.legend.TypedQuery#target()",
                    "2026-11-18: the query's execution target (Compiler.Target), lite's own"),
            Map.entry("com.legend.arrowipc.ZstdFrame#of([B)",
                    "2026-11-18: lite's own Arrow IPC zstd frame; its product caller lands with the host train (J36)"),
            // (DataSize$TooLarge#characters() and #limitMegabytes(), the size limit's refusal's facts: the product reads
            // them since stage B's B1, 2026-11-20 -- a planned failure carries them, Failures.factOf -- so they are no
            // longer the edge's alone; a down move)
            // (com.legend.base.RunScope#judging(), the post-run judging scope the edge's held appeals opened: deleted
            // 2026-12-04 with the hold, the one-seam program's build 1; a shrink)
            Map.entry("com.legend.compiler.StoreLookups#findOwnTableDefinition(java.lang.String, java.lang.String)",
                    "2026-11-18: a lookup over lite's compiled store: which database owns a table"),
            Map.entry("com.legend.compiler.element.PureModelContext#withExecutionOverlay(com.legend.model.RuntimeDefinition, com.legend.model.ConnectionDefinition)",
                    "2026-11-18: lite's model with a driver-supplied runtime and connection overlay"),
            Map.entry("com.legend.compiler.spec.NativeDispatch$RoutineCall#args()",
                    "2026-11-18: lite's native dispatch's routine call (a JAVA_ROUTINE's fqn and args)"),
            Map.entry("com.legend.compiler.spec.NativeDispatch$RoutineCall#fqn()",
                    "2026-11-18: lite's native dispatch's routine call (a JAVA_ROUTINE's fqn and args)"),
            Map.entry("com.legend.error.InvalidParameters#problems()",
                    "2026-11-18: lite's invalid-parameters refusal's own facts"),
            Map.entry("com.legend.error.MissingParameters#missing()",
                    "2026-11-18: lite's missing-parameters refusal's own facts"),
            // (com.legend.exec.PlanRunner#rows(...), "2026-11-18: exec's run of a plan to typed rows, lite's own": gone
            // with the collector, step 9's S11, 2026-11-30 -- the test runner's testexec.Rows.of, pinned below; a rename)
            // (com.legend.testexec.Rows#of(com.legend.executionplan.ExecutionPlan, java.util.Map, com.legend.exec.PlanSessions$Source, java.util.UUID): no longer the edge's alone, 2026-12-04, the one-seam program's build 1 -- the old SQL-text arm and
            // its held appeals, which alone reached it from the edge, deleted; a shrink)
            Map.entry("com.legend.executionplan.ColumnFacts#store(com.legend.sql.SqlDdl$ColumnType)",
                    "2026-11-18: a column's declared store type, lite's column fact"),
            Map.entry("com.legend.executionplan.PlanJson#loadStepJson(com.legend.executionplan.ExecutionPlan$LoadStep)",
                    "2026-11-18: a half of lite's own plan codec (E-P5's ask: load steps and columns)"),
            Map.entry("com.legend.executionplan.PlanJson#loadStepOf(com.legend.json.Json$Obj)",
                    "2026-11-18: a half of lite's own plan codec (E-P5's ask: load steps and columns)"),
            Map.entry("com.legend.executionplan.PlanJson#readColumns(java.lang.String)",
                    "2026-11-18: a half of lite's own plan codec (E-P5's ask: load steps and columns)"),
            Map.entry("com.legend.executionplan.PlanJson#writeColumns(java.util.List)",
                    "2026-11-18: a half of lite's own plan codec (E-P5's ask: load steps and columns)"),
            // the class's ruling, extended 2026-11-18 on train 19's trial by the GUARD stream (K10, the host train): a
            // statement's raise sites as the plan codec writes them, read by the edge's host answers
            Map.entry("com.legend.executionplan.PlanJson#sitesOf(com.legend.executionplan.ExecutionPlan, java.lang.String)",
                    "2026-11-18: a half of lite's own plan codec: a statement's raise sites (PlanJson's ruling, train 19)"),
            // (ReprParts#cat, #dateLiteralText and #pureToString left 2026-12-03, L4 of the one-edition plan of record,
            // census C08: legend-pure's texts are the core's functions, lowering.PureTexts, which compose them; a shrink)
            Map.entry("com.legend.plan.EnumMappings#of(com.legend.compiler.element.ModelContext, java.lang.String, java.lang.String)",
                    "2026-11-18: a lookup over lite's normalized mapping: an enum's enumeration mapping"),
            // the orchestrator's rulings of 2026-11-18 (train 19, on the GUARD stream's triage): exec's raised error carries
            // the plan's own text of the statement that raised (set by the seam from the PlannedSql it sent), which the
            // edge keys its recorded words on (K10b) -- J40.RaisedErrors closes (SavedQueries#reshaped, ruled READ_API the
            // same day, moved to the edge instead by E-P5's 4eb39b2a4f)
            // the orchestrator's ruling of 2026-11-18 (train 20, the TS host's J40.ModelInput move found it; it hid behind
            // ModelInput.Data while that was a product class): lite's compiler door over its own protocol records, the
            // caller only wording each error -- legend-engine's compile route its one caller; J40.Compiler closes
            // (2026-11-26, the edition program's step 4: the two-argument form went; the route passes its door's
            // comparison setting too, so that lite's strictness inside bodies does not reach legend-engine's compile
            // route -- the same door, the same ruling, one more argument; the text form's twin joins it)
            // (Compiler#compileFailures, over protocol records and over text: the product uses them again since
            // 2026-12-03, the one-edition program's L7, census C38 -- lite's model/check route takes its errors typed and
            // words each as its refusal record, LiteV1Planning.modelCheck; unpinned)
            // stage B's B1 (2026-11-20, errors as records; D2, the user's pre-approval of B1's guard moves, ~17:00): a raised
            // error's site record, read by type (the edge's WebAssembly planner holds no exec class) -- the edge words
            // legend-pure's sentence from it after the run
            Map.entry("com.legend.executionplan.ExecutionPlan$RaisedAtSite#site()",
                    "2026-11-20: a raised error's site, lite's own record of the raise (stage B's B1)"),
            // (Failures$Planned#compile(), a planned failure's kinded part riding the failure the run rebuilt: deleted
            // 2026-11-21 with the one error model, stage B's BE -- the run rebuilds the error from its record, which
            // the product reads; a down move, the user's standing approval)
            // (ExecutionPlan#answerColumns(), a plan's answer columns: the product reads them again since 2026-12-03, the
            // one-edition program's L7, census C35 -- result.Answer.of states them to every writer; unpinned)
            // what a plan states of its answer before any statement runs (2026-12-03, the one-edition program's L7, census
            // C35, the user's "Yes on run id"): the product's own record of its plan -- the statement whose rows are the
            // answer, its columns, whether the run writes -- told to every writer with the answer in place of the whole
            // plan (ResultSink.planned, deleted); legend-engine's writers read it (edge.EngineAnswers, PrintedRelations)
            Map.entry("com.legend.result.Answer#stated()", "2026-12-03: what a plan states of its answer before it runs, the product's own record (census C35)"),
            Map.entry("com.legend.result.Answer$Stated#columns()", "2026-12-03: what a plan states of its answer before it runs, the product's own record (census C35)"),
            Map.entry("com.legend.result.Answer$Stated#sendsTheAnswer()", "2026-12-03: what a plan states of its answer before it runs, the product's own record (census C35)"),
            Map.entry("com.legend.result.Answer$Stated#statement()", "2026-12-03: what a plan states of its answer before it runs, the product's own record (census C35)"),
            Map.entry("com.legend.result.Answer$Stated#writes()", "2026-12-03: what a plan states of its answer before it runs, the product's own record (census C35)"),
            // (RaisedErrors$Raised#statement(), the statement's text the edge keyed its recorded words on: deleted
            // with the recorder, stage B's B1, 2026-11-20, errors as records: the edge words a site from its record after the run; a down move, the user's standing approval and D2 of 2026-11-20 ~17:00)
            // the query an execute states, read through its structural selections (2026-12-03, the one-edition program's
            // L7, census C06, the user's "Okay let's do it"): legend-engine's door reads an executed serialize's values
            // whether the query was written inline or compiled from its text (edge.PrintedRelations), with the core's own
            // structural reading, never a copy of it
            Map.entry("com.legend.compiler.spec.ExecuteChainAssembly#selectedQuery(com.legend.compiler.spec.typed.TypedSpec, java.util.List)",
                    "2026-12-03: the query an execute states, read through its structural selections, the product's own reading (census C06)"),
            Map.entry("com.legend.plan.QueryPlan#columns()",
                    "2026-11-18: lite's query plan's own columns and shape"),
            // the class's ruling, extended 2026-11-18 on train 19's trial by the GUARD stream: the product's own plan and
            // root type, read now only by the edge's routes (PureV1Routes, HostAnswers)
            Map.entry("com.legend.plan.QueryPlan#plan()",
                    "2026-11-18: lite's query plan's own plan and root type (QueryPlan's ruling, train 19)"),
            Map.entry("com.legend.plan.QueryPlan#rootType()",
                    "2026-11-18: lite's query plan's own plan and root type (QueryPlan's ruling, train 19)"),
            Map.entry("com.legend.plan.QueryPlan#shape()",
                    "2026-11-18: lite's query plan's own columns and shape"),
            // (PlanEnv#withFeatures(Set): unpinned 2026-11-26, the edition program's step 2 -- the product's statement
            // road uses it again, for the flags a statement carries at a door that reads them; a pin moving down)
            // (com.legend.planner.PlanEnv#withOwnQueryLets(): no longer the edge's alone, 2026-12-04, the one-seam program's build 1 -- the old SQL-text arm and
            // its held appeals, which alone reached it from the edge, deleted; a shrink)
            // (com.legend.planner.PlanEnv#withQueryLets(java.util.Map): no longer the edge's alone, 2026-12-04, the one-seam program's build 1 -- the old SQL-text arm and
            // its held appeals, which alone reached it from the edge, deleted; a shrink)
            Map.entry("com.legend.protocol.EmbeddedDataKinds#name(com.legend.protocol.Protocol$PEmbeddedDataValue)",
                    "2026-11-18: an embedded-data kind's name, lite's protocol reader's own"),
            // re-keyed 2026-11-18 for train 19 (the host train): lambda(Json$Obj, Style) -> lambda(String, Style), the same
            // printer half taking the lambda's JSON text
            Map.entry("com.legend.protocol.PureComposer#lambda(java.lang.String, com.legend.protocol.PureComposer$Style)",
                    "2026-11-18: a half of lite's protocol printer: a lambda's JSON as Pure text"),
            // (SavedQueries$Refusal#kind: the product reads it again, train 19's host train -- SavedQueries' answer)
            Map.entry("com.legend.queries.SavedQueries$Refusal#operands()",
                    "2026-11-18: lite's saved-query refusal's own facts"),
            Map.entry("com.legend.result.HostRows#stream(java.lang.String, java.util.List, com.legend.result.ResultSink)",
                    "2026-11-18: a half of lite's own host-rows codec (a host's answer to its statement)"),
            // (Output$Rows#<init>: the product makes one again, train 19's host train -- LiteV1Planning's query run)
            Map.entry("com.legend.server.LegendHttpServer$Context#cubeStore()",
                    "2026-11-18: the server's mount context, lite's own"),
            Map.entry("com.legend.server.LegendHttpServer$Context#queryStore()",
                    "2026-11-18: the server's mount context, lite's own"),
            Map.entry("com.legend.server.LegendHttpServer$Context#sources()",
                    "2026-11-18: the server's mount context, lite's own"),
            // (LiteV1Api$Answer#bytes: the product answers with it again, train 19's host train)
            Map.entry("com.legend.server.LiteV1Api$Runner#run(com.legend.TypedQuery, java.lang.String, com.legend.result.Output)",
                    "2026-11-18: lite v1's own answer and runner seams"),
            // (ModelInput$Data#model, ModelInput$Text#code: gone 2026-11-18 with the type to the edge, J40.ModelInput)
            // (DateFmt#TIME_ONLY: gone 2026-11-25, a shrink -- its one reader, edge.RelationTextLowering, went with stage B's
            // B2b S5c, and the format with it)
            Map.entry("com.legend.sql.SqlDdl$DropSchema#<init>(java.lang.String, boolean)",
                    "2026-11-18: MIR DDL, lite's own vocabulary (the edge cannot add one: MIR is sealed)"),
            // (TestDataPlanner#lines: gone 2026-12-03, a shrink, the user's "the product is single statement": legend-engine's
            // routes re-lay out the product's one text, edge.TestDataRoutes.routesText, where they ran a statement a table)
            Map.entry("com.legend.testdatagen.TestDataPlanner#seedFacts(com.legend.compiler.element.ModelContext, com.legend.testdatagen.TestDataPlanner$Seed)",
                    "2026-11-18: lite's test-data generator's own facts (its seed, its keys, its refusals), which the edge writes as upstream's JSON"),
            Map.entry("com.legend.testdatagen.TestDataPlanner$NoRowIdentifiers#database()",
                    "2026-11-18: lite's test-data generator's own facts (its seed, its keys, its refusals), which the edge writes as upstream's JSON"),
            Map.entry("com.legend.testdatagen.TestDataPlanner$NoRowIdentifiers#keys()",
                    "2026-11-18: lite's test-data generator's own facts (its seed, its keys, its refusals), which the edge writes as upstream's JSON"),
            Map.entry("com.legend.testdatagen.TestDataPlanner$NoRowIdentifiers#schema()",
                    "2026-11-18: lite's test-data generator's own facts (its seed, its keys, its refusals), which the edge writes as upstream's JSON"),
            Map.entry("com.legend.testdatagen.TestDataPlanner$NoRowIdentifiers#table()",
                    "2026-11-18: lite's test-data generator's own facts (its seed, its keys, its refusals), which the edge writes as upstream's JSON"),
            Map.entry("com.legend.testdatagen.TestDataPlanner$NoRowIdentifiers#view()",
                    "2026-11-18: lite's test-data generator's own facts (its seed, its keys, its refusals), which the edge writes as upstream's JSON"),
            Map.entry("com.legend.testdatagen.TestDataPlanner$RowIdentifiersRepeated#schema()",
                    "2026-11-18: lite's test-data generator's own facts (its seed, its keys, its refusals), which the edge writes as upstream's JSON"),
            Map.entry("com.legend.testdatagen.TestDataPlanner$RowIdentifiersRepeated#table()",
                    "2026-11-18: lite's test-data generator's own facts (its seed, its keys, its refusals), which the edge writes as upstream's JSON"),
            Map.entry("com.legend.testdatagen.TestDataPlanner$SeedFacts#<init>(java.lang.String, java.lang.String, java.lang.String, com.legend.sql.SqlSelect, java.util.List)",
                    "2026-11-18: lite's test-data generator's own facts (its seed, its keys, its refusals), which the edge writes as upstream's JSON"),
            Map.entry("com.legend.testdatagen.TestDataPlanner$SeedFacts#database()",
                    "2026-11-18: lite's test-data generator's own facts (its seed, its keys, its refusals), which the edge writes as upstream's JSON"),
            Map.entry("com.legend.testdatagen.TestDataPlanner$SeedFacts#keys()",
                    "2026-11-18: lite's test-data generator's own facts (its seed, its keys, its refusals), which the edge writes as upstream's JSON"),
            Map.entry("com.legend.testdatagen.TestDataPlanner$SeedFacts#rows()",
                    "2026-11-18: lite's test-data generator's own facts (its seed, its keys, its refusals), which the edge writes as upstream's JSON"),
            Map.entry("com.legend.testdatagen.TestDataPlanner$SeedFacts#schema()",
                    "2026-11-18: lite's test-data generator's own facts (its seed, its keys, its refusals), which the edge writes as upstream's JSON"),
            Map.entry("com.legend.testdatagen.TestDataPlanner$SeedFacts#table()",
                    "2026-11-18: lite's test-data generator's own facts (its seed, its keys, its refusals), which the edge writes as upstream's JSON"),
            Map.entry("com.legend.testdatagen.TestDataPlanner$SeedKey#<init>(java.lang.String, com.legend.sql.SqlExpr, boolean, com.legend.sql.SqlExpr)",
                    "2026-11-18: lite's test-data generator's own facts (its seed, its keys, its refusals), which the edge writes as upstream's JSON"),
            Map.entry("com.legend.testdatagen.TestDataPlanner$SeedKey#cell()",
                    "2026-11-18: lite's test-data generator's own facts (its seed, its keys, its refusals), which the edge writes as upstream's JSON"),
            Map.entry("com.legend.testdatagen.TestDataPlanner$SeedKey#name()",
                    "2026-11-18: lite's test-data generator's own facts (its seed, its keys, its refusals), which the edge writes as upstream's JSON"),
            Map.entry("com.legend.testdatagen.TestDataPlanner$SeedKey#order()",
                    "2026-11-18: lite's test-data generator's own facts (its seed, its keys, its refusals), which the edge writes as upstream's JSON"),
            Map.entry("com.legend.testdatagen.TestDataPlanner$SeedKey#timestamp()",
                    "2026-11-18: lite's test-data generator's own facts (its seed, its keys, its refusals), which the edge writes as upstream's JSON"),
            Map.entry("com.legend.testexecutionplan.PrintedAnswer$BooleanValue#<init>(java.lang.Boolean)",
                    "2026-12-04, the one-seam program's build C, RULED by the user (2026-12-04, its cost named to them -- the compiler's guarantee of each answer's type becomes a check at the run: \"Okay I'm good with C\"): the typed answer of the ruled hook EdgeHearing#printed, a variant per answer the plan states, made by the edge's printer and read by the run (its columns and rows); history, step 8's burndown row A9 (2026-11-29): a closed type on one member was tried first and two hook guards refused it (a ruled hook declares no nested type; a product member only the edge calls needs a ruled pin), and the user then agreed to four typed members, \"make it all strongly typed both ways in and out\"; this build returns to ONE member with a closed type, now a sealed type of the test plan's own package (testexecutionplan.PrintedAnswer), its variants made by the edge alone and pinned so"),
            Map.entry("com.legend.testexecutionplan.PrintedAnswer$IntegerValue#<init>(java.lang.Long)",
                    "2026-12-04, the one-seam program's build C, RULED by the user (2026-12-04, its cost named to them -- the compiler's guarantee of each answer's type becomes a check at the run: \"Okay I'm good with C\"): the typed answer of the ruled hook EdgeHearing#printed, a variant per answer the plan states, made by the edge's printer and read by the run (its columns and rows); history, step 8's burndown row A9 (2026-11-29): a closed type on one member was tried first and two hook guards refused it (a ruled hook declares no nested type; a product member only the edge calls needs a ruled pin), and the user then agreed to four typed members, \"make it all strongly typed both ways in and out\"; this build returns to ONE member with a closed type, now a sealed type of the test plan's own package (testexecutionplan.PrintedAnswer), its variants made by the edge alone and pinned so"),
            Map.entry("com.legend.testexecutionplan.PrintedAnswer$Lines#<init>(java.util.List)",
                    "2026-12-04, the one-seam program's build C, RULED by the user (2026-12-04, its cost named to them -- the compiler's guarantee of each answer's type becomes a check at the run: \"Okay I'm good with C\"): the typed answer of the ruled hook EdgeHearing#printed, a variant per answer the plan states, made by the edge's printer and read by the run (its columns and rows); history, step 8's burndown row A9 (2026-11-29): a closed type on one member was tried first and two hook guards refused it (a ruled hook declares no nested type; a product member only the edge calls needs a ruled pin), and the user then agreed to four typed members, \"make it all strongly typed both ways in and out\"; this build returns to ONE member with a closed type, now a sealed type of the test plan's own package (testexecutionplan.PrintedAnswer), its variants made by the edge alone and pinned so"),
            Map.entry("com.legend.testexecutionplan.PrintedAnswer$Text#<init>(java.lang.String)",
                    "2026-12-04, the one-seam program's build C, RULED by the user (2026-12-04, its cost named to them -- the compiler's guarantee of each answer's type becomes a check at the run: \"Okay I'm good with C\"): the typed answer of the ruled hook EdgeHearing#printed, a variant per answer the plan states, made by the edge's printer and read by the run (its columns and rows); history, step 8's burndown row A9 (2026-11-29): a closed type on one member was tried first and two hook guards refused it (a ruled hook declares no nested type; a product member only the edge calls needs a ruled pin), and the user then agreed to four typed members, \"make it all strongly typed both ways in and out\"; this build returns to ONE member with a closed type, now a sealed type of the test plan's own package (testexecutionplan.PrintedAnswer), its variants made by the edge alone and pinned so"),
            Map.entry("com.legend.testexecutionplan.EnumFacts#<init>(java.util.List, java.util.Map, java.util.Map)",
                    "2026-11-18: lite's test plan's enum facts (plan-as-data slice 4), carried by the edge's appeal codec"),
            Map.entry("com.legend.testexecutionplan.EnumFacts#decodes()",
                    "2026-11-18: lite's test plan's enum facts (plan-as-data slice 4), carried by the edge's appeal codec"),
            Map.entry("com.legend.testexecutionplan.EnumFacts#enums()",
                    "2026-11-18: lite's test plan's enum facts (plan-as-data slice 4), carried by the edge's appeal codec"),
            Map.entry("com.legend.testexecutionplan.EnumFacts#properties()",
                    "2026-11-18: lite's test plan's enum facts (plan-as-data slice 4), carried by the edge's appeal codec"),
            // (com.legend.testexecutionplan.RecordJson#failure(com.legend.testexecutionplan.Failure): no longer the edge's alone, 2026-12-04, the one-seam program's build 1 -- the old SQL-text arm and
            // its held appeals, which alone reached it from the edge, deleted; a shrink)
            // (com.legend.testexecutionplan.RecordJson#readFailure(com.legend.json.Json$Obj): no longer the edge's alone, 2026-12-04, the one-seam program's build 1 -- the old SQL-text arm and
            // its held appeals, which alone reached it from the edge, deleted; a shrink)
            // (com.legend.testexecutionplan.RecordJson#readSide(com.legend.json.Json$Obj): no longer the edge's alone, 2026-12-04, the one-seam program's build 1 -- the old SQL-text arm and
            // its held appeals, which alone reached it from the edge, deleted; a shrink)
            // (com.legend.testexecutionplan.RecordJson#readSideShape(com.legend.json.Json$Obj): no longer the edge's alone, 2026-12-04, the one-seam program's build 1 -- the old SQL-text arm and
            // its held appeals, which alone reached it from the edge, deleted; a shrink)
            // (com.legend.testexecutionplan.RecordJson#side(com.legend.testexecutionplan.TestPlan$Side): no longer the edge's alone, 2026-12-04, the one-seam program's build 1 -- the old SQL-text arm and
            // its held appeals, which alone reached it from the edge, deleted; a shrink)
            // (com.legend.testexecutionplan.RecordJson#sideShape(com.legend.testexecutionplan.SideShape): no longer the edge's alone, 2026-12-04, the one-seam program's build 1 -- the old SQL-text arm and
            // its held appeals, which alone reached it from the edge, deleted; a shrink)
            // step 9's S3 (2026-11-30): the test door's options take a plan style -- the test runner's own API (a
            // product feature, the user's D12: "Yes running engine user tests is product"), its first caller in a
            // main jar the third audience, a legend-engine project's own tests (compat.EngineProjectAudience); the
            // core's own tests and the corpus call it from the tests' trees
            // the doors' definition (the one-edition program's L8, 2026-12-02): a compatibility door's options record its
            // edge, and a door's judge is named by the judge's word -- the test runner's own API, which compatibility's
            // doors alone call now that PCT's and the corpus's tests (outside these jars) ask the doors for them
            Map.entry("com.legend.testdoor.ExecuteOptions#recording(com.legend.testexecutionplan.Edge,"
                    + " com.legend.executionplan.DataStores)",
                    "2026-12-02: a compatibility door's options, its edge recording what it runs (compat.HarnessDoor)"),
            Map.entry("com.legend.testplan.PlanningOptions$JudgeMode#valueOf(java.lang.String)",
                    "2026-12-02: a door's judge named by its word, -Dpct.channelb.judge's (compat.HarnessDoor.judge)"),
            // the SQL-text arm installed in a run's options (the one-edition program's L8, 2026-12-02, census C09: until
            // then a facet of the harness's styles): the test runner's own API, which the doors' one definition alone calls
            Map.entry("com.legend.testdoor.ExecuteOptions#withJudges(java.util.Set)",
                    "2026-12-02: the judges a door allows, set by the doors (compat.HarnessDoor, EngineProjectAudience)"),
            Map.entry("com.legend.testplan.PlanningOptions#withJudges(java.util.Set)",
                    "2026-12-02: the test planner's options with a door's judges, ExecuteOptions#withJudges's one step"),
            // PENDING THE USER'S WORD (2026-12-04, the one-seam program's build 1, its stage 3): an SQL-text assert's rows
            // leg reports an empty-against-empty match as its own outcome (compat.SqlTextRuns, MATCH_EMPTY), reading our
            // rows' count off the typed side the run handed it -- the test plan's TypedSide, whose row count only the edge
            // reads in main code (the referee, which reads its rows too, is test code)
            Map.entry("com.legend.testexecutionplan.TypedSide#rowCount()",
                    "2026-12-04: our rows' count, read by the edge's rows leg to report an empty match apart (build 1)"),
            Map.entry("com.legend.testexecutionplan.TypedSide#rows()",
                    "2026-12-04: our rows, read through rowCount by the edge's rows leg (build 1)"),
            // (ExecuteOptions#withSqlTextArm and PlanningOptions#withSqlTextArm, the harness's SQL-text arm installed by
            // the door definition: deleted 2026-12-04 with the arm, the one-seam program's build 1; a shrink)
            // the plan texts answered after inlining by the step the harness's door installs (the one-edition program's
            // L7, census C07a and C07b, 2026-12-03, the user's "Yes to the first two": until then a facet of the door's
            // style the planner asked, planner.UpstreamPlans): the test runner's own API, which the doors' one
            // definition alone calls; and the core's staging of a routine's value, a compiler layer's (invariant 7: the
            // literal it mints is compiler work), which the edge's step alone calls since the product's planner refuses
            // every plan-text call (planner.StepAfterInlining.refusal)
            Map.entry("com.legend.testdoor.ExecuteOptions#withUpstreamPlans(com.legend.testplan.UpstreamPlans)",
                    "2026-12-03: the harness's plan texts installed by the door definition (compat.HarnessDoor.dressed)"),
            Map.entry("com.legend.testplan.PlanningOptions#withUpstreamPlans(com.legend.testplan.UpstreamPlans)",
                    "2026-12-03: the test planner's options with the plan texts, ExecuteOptions#withUpstreamPlans's one step"),
            Map.entry("com.legend.compiler.spec.NativeDispatch#stage(com.legend.compiler.spec.typed.TypedSpec,"
                    + " java.util.List, java.util.Map)",
                    "2026-12-03: lite's staging of a routine's value as a typed literal, compiler work (invariant 7)"),
            Map.entry("com.legend.compiler.spec.NativeDispatch$Routine#value(com.legend.compiler.spec.NativeDispatch"
                    + "$RoutineCall, java.util.List)",
                    "2026-12-03: lite's native dispatch's routine, the value a staged call takes"),
            Map.entry("com.legend.compiler.spec.NativeDispatch$RoutineCall#<init>(java.lang.String, java.util.List,"
                    + " com.legend.compiler.element.type.ExprType)",
                    "2026-12-03: lite's native dispatch's routine call (a JAVA_ROUTINE's fqn and args)"),
            Map.entry("com.legend.compiler.spec.NativeDispatch$RoutineCall#of(com.legend.compiler.spec.typed"
                    + ".TypedNativeCall)",
                    "2026-12-03: lite's native dispatch's routine call (a JAVA_ROUTINE's fqn and args)"),
            Map.entry("com.legend.compiler.spec.NativeDispatch$RoutineCall#of(com.legend.compiler.spec.typed"
                    + ".TypedUserCall)",
                    "2026-12-03: lite's native dispatch's routine call (a JAVA_ROUTINE's fqn and args)"),
            // a query's declared parameters, lite's own fact about the user's query (as #multiplicity above, the
            // orchestrator's ruling at J40), read by the edge's plan text alone since the planner's facet went (C07)
            Map.entry("com.legend.planner.QueryParameters#of(com.legend.compiler.spec.typed.TypedLambda)",
                    "2026-12-03: lite's own fact about the user's query, its declared parameters"),
            Map.entry("com.legend.planner.QueryParameters$Declared#type()",
                    "2026-12-03: lite's own fact about the user's query, a declared parameter's type"),
            Map.entry("com.legend.testdoor.ExecuteOptions#withStyle(com.legend.database.PlanStyle)",
                    "2026-11-30: the test door's options in a plan style, the test runner's API an audience reads"),
            Map.entry("com.legend.testplan.PlanningOptions#withStyle(com.legend.database.PlanStyle)",
                    "2026-11-30: the test planner's options in a plan style, ExecuteOptions#withStyle's one step"));
            // (testplan.JudgePlans$PlannedSide#root(): the product reads it too since 2026-11-28, the edition program's
            // step 8 -- JudgePlans carries a side's root where it plans a side a door took a print off, "the print
            // rule" -- no longer the edge's alone, so its pin is deleted: a shrink)
            // (testplan.NotAConstant: moved to the edge 2026-11-18 by E-Java's train-17 item 5, 645c3e4464 -- the edge's
            // collector raises it)

    /** The members only the edge uses that J21 ruled the product's (one parser, its legend-engine level the edge's
     *  alone), each with its dated reason. Not counted. */
    static final Map<String, String> RULED_J21 = Map.ofEntries(
            Map.entry("com.legend.door.Parse#engineDocumentJson(java.lang.String)",
                    "J21 (2026-11-18): one parser (G1), its legend-engine level reached by the edge alone (SystemArchitectureTest.legendEnginesGrammarIsTheEdgesAlone); the user's \"parse legend-pure and legend-engine projects as-is\""),
            Map.entry("com.legend.door.Parse#engineLambdaJson(java.lang.String)",
                    "J21 (2026-11-18): one parser (G1), its legend-engine level reached by the edge alone (SystemArchitectureTest.legendEnginesGrammarIsTheEdgesAlone); the user's \"parse legend-pure and legend-engine projects as-is\""),
            Map.entry("com.legend.door.Parse#engineRecords(java.lang.String)",
                    "J21 (2026-11-18): one parser (G1), its legend-engine level reached by the edge alone (SystemArchitectureTest.legendEnginesGrammarIsTheEdgesAlone); the user's \"parse legend-pure and legend-engine projects as-is\""),
            Map.entry("com.legend.parser.PmcdParser#parseDocument(java.lang.String, boolean)",
                    "J21 (2026-11-18): one parser (G1), its legend-engine level reached by the edge alone (SystemArchitectureTest.legendEnginesGrammarIsTheEdgesAlone); the user's \"parse legend-pure and legend-engine projects as-is\""),
            Map.entry("com.legend.parser.SpecParser#lambdaJson(java.lang.String, boolean)",
                    "J21 (2026-11-18): one parser (G1), its legend-engine level reached by the edge alone (SystemArchitectureTest.legendEnginesGrammarIsTheEdgesAlone); the user's \"parse legend-pure and legend-engine projects as-is\""));

    /** The census lines: one per class holding a member of {@link #OPEN}. */
    static Set<String> lines() {
        Set<String> out = new TreeSet<>();
        OPEN.values().forEach(v -> out.add(v.split(" ")[0]));
        return out;
    }

    private static final String EDGE = "com.legend.edge.";

    /** Whether {@code name} is the edge's: the edge's package or, since step 9's S11 (2026-11-30), compatibility's (the
     *  tests' harness and legend-engine's test runner, the edge's package until then; a rename, nothing read less). */
    private static boolean ofTheEdge(String name) {
        return name.startsWith(EDGE) || name.startsWith("com.legend.compat.");
    }

    @Test
    void theEdgeOnlyMembersAreCountedOrRuled() throws IOException {
        JavaClasses classes = new ClassFileImporter().importJars(jarFiles(ConstantPools.jars("legend.product.jars",
                "legend.authored.jars", "legend.edge.jars")));
        // a member of a class already on a census line (EdgeSeparationTest.COMPAT_CLASSES: a marked compatibility class
        // and its product dependents) is counted by that line, never twice (the triage of 2026-11-18: EngineTextPlanning,
        // PlanStyleFacets, C4's)
        Set<String> found = new TreeSet<>();
        for (String member : found(classes, HookLambdasTest.hookTypes(), sources())) {
            String owner = member.substring(0, member.indexOf('#'));
            if (!EdgeSeparationTest.COMPAT_CLASSES.containsKey(owner.contains("$") ? owner.substring(0,
                    owner.indexOf('$')) : owner)) {
                found.add(member);
            }
        }
        Set<String> pinned = new TreeSet<>(OPEN.keySet());
        pinned.addAll(READ_API.keySet());
        pinned.addAll(RULED_J21.keySet());
        pinned.addAll(HookRulingTest.HOOK_ENTRIES.keySet());
        assertEquals(pinned, found, "a public product member only the edge uses: move it to the edge, or pin it in OPEN"
                + " (its class's census line), READ_API or RULED_J21 (with its reason) or HookRulingTest.HOOK_ENTRIES;"
                + " one pinned that the product uses again, or that went, is deleted");
        int pins = OPEN.size() + READ_API.size() + RULED_J21.size() + HookRulingTest.HOOK_ENTRIES.size();
        assertEquals(pins, pinned.size(), "a member pinned twice (OPEN, READ_API, RULED_J21, HOOK_ENTRIES)");
        // each line is its member's class: "J40.<the top-level class's simple name>"
        OPEN.forEach((member, line) -> {
            String owner = member.substring(0, member.indexOf('#'));
            String top = owner.contains("$") ? owner.substring(0, owner.indexOf('$')) : owner;
            assertTrue(line.startsWith("J40." + top.substring(top.lastIndexOf('.') + 1) + " "), member + ": " + line);
        });
    }

    /** Planted: a product class whose members the edge alone uses -- a static, a constructor, a field, a constant read
     *  in source -- is found; a member the product uses too, an override, a member nothing uses, and a hook's member
     *  are not. */
    @Test
    void theGuardBites() {
        JavaClasses classes = new ClassFileImporter().importClasses(PlantedEdgeOnlyApi.class,
                PlantedEdgeOnlyApi.Hooked.class, PlantedEdgeOnlyApi.Kind.class, com.legend.edge.PlantedEdgeOnlyCaller.class);
        String api = PlantedEdgeOnlyApi.class.getName();
        Map<String, String> sources = Map.of(
                "core/src/test/java/com/legend/edge/PlantedEdgeOnlyCaller.java",
                "class PlantedEdgeOnlyCaller { String c() { return PlantedEdgeOnlyApi.EDGE_CONSTANT; } }",
                "core/src/test/java/com/legend/PlantedEdgeOnlyApi.java",
                "public final class PlantedEdgeOnlyApi { public static final String EDGE_CONSTANT = \"e\";"
                        + " public static final String SHARED_CONSTANT = \"s\"; String own() { return SHARED_CONSTANT; } }");
        assertEquals(Set.of(api + "#edgeOnly()", api + "#viaEdgeOnly()", api + "#viaLambda()", api + "#countdown(int)",
                        api + "#viaDead()", api + "#<init>(java.lang.String)", api + "#edgeField", api + "#EDGE_CONSTANT"),
                found(classes, Set.of(PlantedEdgeOnlyApi.Hook.class.getName()), sources),
                "the edge-only static, constructor, field and source-read constant are found, and the members reached"
                        + " only through an edge-only member or its lambda, or by themselves or dead non-public code besides; the shared"
                        + " method, the"
                        + " override, the unused member, the cycle no edge use enters, the enum's values(), a member a main or a public method also uses, the shared"
                        + " constant and the hook's member are not");
    }

    /** Each public member of a product class in {@code classes} that the edge alone uses, TRANSITIVELY (the
     *  orchestrator's ruling of 2026-11-18, (4): a use from a member that is itself edge-only is the edge's -- AssertConditions'
     *  fromWrapped, reached only through text(), which only the edge calls). Computed over every code unit and field of
     *  the product classes, private helpers and lambda bodies included, as a greatest fixpoint: start from every unit with
     *  a use, drop each one a product use reaches (an origin neither the edge nor a unit still held, a use of a unit by
     *  itself aside, and a use from a non-public method nothing uses -- dead code's, or a test's -- aside), until none
     *  drops; then keep the units an edge use reaches through held units (a cycle no edge use
     *  enters is no edge's). Reported: the public members of public classes, hooks, overrides, synthetic members and an
     *  enum's compiler-written values() aside (the ruling's (3)). A lambda body's use is its enclosing method's (javac's
     *  lambda$name$n: every method of that name in the class); an anonymous class's methods are reached by dispatch and
     *  are never held, so their uses are the product's (counting less). Named limits: a non-public method reached by
     *  reflection alone reads as dead, so its uses read as nobody's (counting more); a PUBLIC method nothing in the jars
     *  uses reads as an entry point, so its uses are the product's even when it is dead (counting less: fromWrapped's
     *  two-argument overload, which nothing calls, keeps the three-argument one from being counted until it goes). */
    static Set<String> found(JavaClasses classes, Set<String> hooks, Map<String, String> sources) {
        Map<String, List<JavaAccess<?>>> uses = new TreeMap<>();
        Map<String, List<String>> byName = new TreeMap<>();
        for (JavaClass c : classes) {
            if (!c.getName().startsWith("com.legend.") || ofTheEdge(c.getName())) {
                continue;
            }
            for (JavaCodeUnit u : c.getCodeUnits()) {
                byName.computeIfAbsent(c.getName() + "#" + u.getName(), k -> new ArrayList<>())
                        .add(ServiceLoaderSitesTest.key(c, u));
                List<JavaAccess<?>> us = new ArrayList<>();
                if (u instanceof JavaMethod m) {
                    if (overrides(c, m) || hooks.stream().anyMatch(h -> c.isAssignableTo(h))) {
                        continue;
                    }
                    us.addAll(m.getCallsOfSelf());
                    us.addAll(m.getReferencesToSelf());
                } else if (u instanceof JavaConstructor k) {
                    if (hooks.stream().anyMatch(h -> c.isAssignableTo(h))) {
                        continue;
                    }
                    us.addAll(k.getCallsOfSelf());
                    us.addAll(k.getReferencesToSelf());
                }
                if (!us.isEmpty()) {
                    uses.put(ServiceLoaderSitesTest.key(c, u), us);
                }
            }
            for (JavaField f : c.getFields()) {
                // a field's READS (a write is its maker's: a field the product writes and the edge alone reads is
                // carried for the edge)
                List<JavaAccess<?>> us = new ArrayList<>();
                f.getAccessesToSelf().stream().filter(x -> x.getAccessType() == JavaFieldAccess.AccessType.GET)
                        .forEach(us::add);
                if (!us.isEmpty() && !hooks.stream().anyMatch(h -> c.isAssignableTo(h))) {
                    uses.put(c.getName() + "#" + f.getName(), us);
                }
            }
        }
        // a plain non-public method nothing in the jars uses: dead, or a test's, so its uses are nobody's. A PUBLIC one is
        // an entry point -- a door a test, a host or a framework calls (measured 2026-11-18: read as dead, they added 240
        // members) -- and so are a constructor, a static initializer, a main, an annotated method (an export a native or
        // JavaScript host calls), an override and a hook's member
        Set<String> quiet = new TreeSet<>();
        for (JavaClass c : classes) {
            if (!c.getName().startsWith("com.legend.") || ofTheEdge(c.getName())
                    || hooks.stream().anyMatch(h -> c.isAssignableTo(h))) {
                continue;
            }
            for (JavaMethod m : c.getMethods()) {
                String key = ServiceLoaderSitesTest.key(c, m);
                if (!uses.containsKey(key) && !m.getModifiers().contains(JavaModifier.PUBLIC) && !overrides(c, m)
                        && m.getAnnotations().isEmpty()
                        && !m.getModifiers().contains(JavaModifier.SYNTHETIC) && !m.getName().startsWith("lambda$")
                        && !(m.getName().equals("main") && m.getRawParameterTypes().size() == 1)) {
                    quiet.add(key);
                }
            }
        }
        // the greatest fixpoint: a held unit's every use is the edge's, its own, a held unit's or a quiet one's
        Set<String> held = new TreeSet<>(uses.keySet());
        boolean dropped = true;
        while (dropped) {
            dropped = false;
            for (String key : new ArrayList<>(held)) {
                for (JavaAccess<?> use : uses.get(key)) {
                    if (!edgeOrHeld(use, key, held, quiet, byName)) {
                        held.remove(key);
                        dropped = true;
                        break;
                    }
                }
            }
        }
        // ... entered by an edge use: a cycle of product units no edge use reaches is nobody's
        Set<String> reached = new TreeSet<>();
        boolean grew = true;
        while (grew) {
            grew = false;
            for (String key : held) {
                if (!reached.contains(key) && uses.get(key).stream().anyMatch(use -> ofTheEdge(top(use.getOriginOwner().getName())) || origins(use, byName).stream().anyMatch(reached::contains))) {
                    reached.add(key);
                    grew = true;
                }
            }
        }
        Set<String> out = new TreeSet<>();
        for (JavaClass c : classes) {
            if (!c.getName().startsWith("com.legend.") || ofTheEdge(c.getName()) || !reachable(c)
                    || hooks.stream().anyMatch(h -> c.isAssignableTo(h))) {
                continue;
            }
            for (JavaMethod m : c.getMethods()) {
                boolean values = c.isEnum() && m.getName().equals("values") && m.getRawParameterTypes().isEmpty();
                if (open(m.getModifiers()) && !values && reached.contains(ServiceLoaderSitesTest.key(c, m))) {
                    out.add(ServiceLoaderSitesTest.key(c, m));
                }
            }
            for (JavaConstructor k : c.getConstructors()) {
                if (open(k.getModifiers()) && reached.contains(ServiceLoaderSitesTest.key(c, k))) {
                    out.add(ServiceLoaderSitesTest.key(c, k));
                }
            }
            for (JavaField f : c.getFields()) {
                if (!open(f.getModifiers())) {
                    continue;
                }
                String key = c.getName() + "#" + f.getName();
                if (!uses.containsKey(key) && constant(f)) {
                    // a compile-time constant is inlined where it is read: read from the sources (not transitive)
                    if (edgeAloneInSource(c, f.getName(), sources)) {
                        out.add(key);
                    }
                } else if (reached.contains(key)) {
                    out.add(key);
                }
            }
        }
        return out;
    }

    /** Whether {@code use} of the unit {@code key} comes from the edge, from the unit itself, or from units all held or
     *  quiet (nothing uses them). */
    private static boolean edgeOrHeld(JavaAccess<?> use, String key, Set<String> held, Set<String> quiet,
            Map<String, List<String>> byName) {
        if (ofTheEdge(top(use.getOriginOwner().getName()))) {
            return true;
        }
        List<String> from = origins(use, byName);
        return !from.isEmpty() && from.stream().allMatch(o -> o.equals(key) || held.contains(o) || quiet.contains(o));
    }

    /** The units a use comes from: its origin, or -- for a lambda body ({@code lambda$name$n}) -- every unit of that name
     *  in the origin's class ({@code new} a constructor, {@code static} the class's initializer). */
    private static List<String> origins(JavaAccess<?> use, Map<String, List<String>> byName) {
        String owner = use.getOriginOwner().getName();
        String name = use.getOrigin().getName();
        java.util.regex.Matcher lambda = Pattern.compile("lambda\\$(.+)\\$\\d+").matcher(name);
        if (lambda.matches()) {
            String enclosing = switch (lambda.group(1)) {
                case "new" -> "<init>";
                case "static" -> "<clinit>";
                default -> lambda.group(1);
            };
            return byName.getOrDefault(owner + "#" + enclosing, List.of());
        }
        return List.of(ServiceLoaderSitesTest.key(use.getOriginOwner(), use.getOrigin()));
    }

    /** Whether {@code c} and every class enclosing it are public: the edge, another package, can reach its members. */
    private static boolean reachable(JavaClass c) {
        for (JavaClass at = c; at != null; at = at.getEnclosingClass().orElse(null)) {
            if (!at.getModifiers().contains(JavaModifier.PUBLIC)) {
                return false;
            }
        }
        return true;
    }

    private static boolean open(Set<JavaModifier> modifiers) {
        return modifiers.contains(JavaModifier.PUBLIC) && !modifiers.contains(JavaModifier.SYNTHETIC)
                && !modifiers.contains(JavaModifier.BRIDGE);
    }

    /** Whether {@code m} overrides or implements a supertype's method (same name, same raw parameters). */
    private static boolean overrides(JavaClass c, JavaMethod m) {
        if (m.getModifiers().contains(JavaModifier.STATIC)) {
            return false;
        }
        List<JavaClass> supers = new ArrayList<>(c.getAllRawSuperclasses());
        supers.addAll(c.getAllRawInterfaces());
        for (JavaClass s : supers) {
            for (JavaMethod sm : s.getMethods()) {
                if (sm.getName().equals(m.getName()) && !sm.getModifiers().contains(JavaModifier.PRIVATE)
                        && !sm.getModifiers().contains(JavaModifier.STATIC)
                        && sm.getRawParameterTypes().stream().map(JavaClass::getName).toList()
                        .equals(m.getRawParameterTypes().stream().map(JavaClass::getName).toList())) {
                    return true;
                }
            }
        }
        // a class outside the import (java.lang.Object's toString, a JDK interface's method) answers too
        return OBJECT_METHODS.contains(m.getName() + m.getRawParameterTypes().stream().map(JavaClass::getName).toList());
    }

    private static final Set<String> OBJECT_METHODS = Set.of("toString[]", "hashCode[]", "equals[java.lang.Object]");

    /** Whether {@code f} may be a compile-time constant: static final, a primitive or a String. */
    private static boolean constant(JavaField f) {
        return f.getModifiers().contains(JavaModifier.STATIC) && f.getModifiers().contains(JavaModifier.FINAL)
                && (f.getRawType().isPrimitive() || f.getRawType().getName().equals("java.lang.String"));
    }

    /** Whether the sources read {@code owner}'s constant {@code name} in the edge alone: {@code Owner.NAME} or a static
     *  import of it outside the owner's file, the bare name inside it beyond its declaration. */
    private static boolean edgeAloneInSource(JavaClass owner, String name, Map<String, String> sources) {
        String ownPath = "/" + top(owner.getName()).replace('.', '/') + ".java";
        Pattern qualified = Pattern.compile("\\b" + Pattern.quote(owner.getSimpleName()) + "\\s*\\.\\s*"
                + Pattern.quote(name) + "\\b");
        Pattern imported = Pattern.compile("import\\s+static\\s+[\\w.$]*\\." + Pattern.quote(owner.getSimpleName())
                + "\\s*\\.\\s*" + Pattern.quote(name) + "\\s*;");
        Pattern bare = Pattern.compile("\\b" + Pattern.quote(name) + "\\b");
        boolean edge = false;
        for (Map.Entry<String, String> e : sources.entrySet()) {
            String text = e.getValue();
            boolean read;
            if (e.getKey().endsWith(ownPath)) {
                read = bare.matcher(text).results().count() > 1;
            } else {
                read = qualified.matcher(text).find() || imported.matcher(text).find();
            }
            if (!read) {
                continue;
            }
            // the edge's files and compatibility's (step 9's S11, 2026-11-30: the edge's package until then)
            if (e.getKey().contains("/com/legend/edge/") || e.getKey().contains("/com/legend/compat/")) {
                edge = true;
            } else {
                return false;
            }
        }
        return edge;
    }

    /** The guard rails' declared sources under core's main tree, comments and strings left in (a name in a comment
     *  reads as a use: it fails toward counting nothing). */
    private static Map<String, String> sources() throws IOException {
        Map<String, String> out = new TreeMap<>();
        for (Path p : SourceFiles.underWithMoved("core/src/main/java/com/legend")) {
            if (p.toString().endsWith(".java")) {
                out.put(SourceFiles.path(p), Files.readString(p));
            }
        }
        return out;
    }

    private static String top(String n) {
        int dollar = n.indexOf('$');
        return dollar < 0 ? n : n.substring(0, dollar);
    }

    private static List<java.util.jar.JarFile> jarFiles(List<Path> jars) throws IOException {
        List<java.util.jar.JarFile> out = new ArrayList<>();
        for (Path jar : jars) {
            out.add(new java.util.jar.JarFile(jar.toFile()));
        }
        return out;
    }
}
