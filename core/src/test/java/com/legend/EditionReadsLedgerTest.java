// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.tngtech.archunit.core.domain.JavaAccess;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * EVERY READ OF THE EDITION AFTER THE TYPE-CHECKER, COUNTED, SHRINK-ONLY (the one-edition program's E-1, 2026-12-01;
 * the user, that day: "consolidate every flag or switch that changes behavior between pure/engine/lite to be single
 * consolidated way to pick between the three"; docs/records/edition-homework/one-edition-census-2026-12-01.md).
 *
 * <p>AGENTS.md's edition rule: only the type-checker reads the edition, and nothing after it can see it. Today a door's
 * choice between lite, legend-pure and legend-engine reaches the code through the CARRIERS below: the planner's
 * edition and the lowering's table, the plan style and every kind it hands out (its facets and two-form kinds, read
 * from {@code PlanStyleFacets} so a kind added later is a carrier at once), the comparison setting, and legend-engine's
 * feature flags. {@code ArchitectureTest.EDITION_READS_ARE_LISTED} lists the planner's reads of the edition alone and
 * exempts the lowering and the edge whole (the holistic audit of PR #141, finding 4); the style's two-form callers are
 * {@code HookLambdasTest}'s; nothing counted the rest. This ledger counts every access to a carrier, or to a class
 * implementing one, by every class outside the type-checker ({@code com.legend.compiler..}), each call site once:
 * a new read, or another of an existing kind, fails here; a read that goes asks for its count to be pinned down. The
 * one-edition program ends with the ledger empty but for the door's one value.
 *
 * <p>Not counted: a class's accesses to itself (an implementation answering its own question), and the type-checker's.
 * Measured over the jars {@link ArchitectureTest#coreAndTheHostsDoors()} imports: the core's and its edge's in
 * {@code //core:guardrails_edge}; the whole system's in compatibility's guard target, where
 * {@code SystemEditionReadsLedgerTest} adds the test runner's and compatibility's rows ({@link #ledger}). A count moves
 * only with a dated note naming its task (AGENTS.md, "Guard files are load-bearing"); down with the change that removes
 * the read, up never but on the user's word.
 */
@Tag("guardrail")
class EditionReadsLedgerTest {

    /** The carriers named directly: everything the style hands out is added from {@code PlanStyleFacets}. */
    private static final Set<String> NAMED_CARRIERS = Set.of(
            "com.legend.planner.Edition",
            "com.legend.planner.LiteEdition",
            "com.legend.lowering.EditionTable",
            "com.legend.lowering.LiteEditionTable",
            "com.legend.database.PlanStyle",
            "com.legend.compiler.spec.CrossTypeRule",
            // the one value and its rules (the one-edition program's E-2, 2026-12-01; CrossTypeRule's Comparing, the
            // functions a setting compared by, went into them): read by the type-checker alone, so every read here is
            // a door handing its code's edition or a reader after the type-checker still to move
            "com.legend.compiler.spec.edition.Edition",
            "com.legend.compiler.spec.edition.EditionRules",
            "com.legend.platform.Feature",
            // widened to every mechanism of the code census (the one-edition program's L1, 2026-12-02,
            // docs/records/edition-homework/one-edition-code-census-2026-12-02.md): the rules the edition's table names
            // (C18) and the product writers' cell texts (C34); the style's kinds were counted already
            "com.legend.lowering.NamedRule",
            "com.legend.result.CellText$Forms");

    /** Members that hand out a carrier's value from a class that is no carrier itself: the spec compiler's edition
     *  (the one-edition program's E-2, 2026-12-01; the independent review's should-fix of that day: a read of it after
     *  the type-checker, the planner's check of the style's edition, went uncounted). "owner.member". */
    private static final Set<String> CARRIER_MEMBERS = Set.of("com.legend.compiler.spec.SpecCompiler.edition",
            // the census's mechanisms that are a member, not a type (L1, 2026-12-02): SQLite's Decimal arithmetic (C02),
            // the harness's raw-SQL translation (C04), the outside-any-store stamp (C19), the writer hooks only the
            // edge's writers use (C35), a quirk constant (C44), and exec's hooks for the harness's recorder and run
            // (C27, C28)
            "com.legend.sql.dialect.SQLite.refusesDecimalArithmetic",
            "com.legend.sql.dialect.SqlDialect.raw",
            "com.legend.compiler.spec.typed.TypedNativeCall.outsideStore",
            "com.legend.compiler.spec.typed.TypedNativeCall.stampedOutsideStore",
            "com.legend.result.ResultSink.execution", "com.legend.result.ResultSink.planned",
            "com.legend.result.ResultSink.needsAPlan",
            // (com.legend.parser.EngineQuirks.RELATIONAL_ARITH_MISASSOCIATION, census C44, a constant always true and
            // inlined where it was read: deleted 2026-12-02, the one-edition program's L2)
            "com.legend.exec.ProgramRunner$ProgramSink.seeded", "com.legend.exec.ProgramRunner$ProgramSink.effectRan",
            "com.legend.exec.ProgramRunner$ProgramSink.writing");

    /** Every carrier: the named ones, and each facet and two-form kind the style hands out ({@code
     *  SystemEditionReadsLedgerTest} adds the test runner's, L1). */
    protected Set<String> carriers() {
        Set<String> all = new LinkedHashSet<>(NAMED_CARRIERS);
        com.legend.edge.PlanStyleFacets.KINDS.forEach(k -> all.add(k.getName()));
        com.legend.edge.PlanStyleFacets.TWO_FORMS.forEach(k -> all.add(k.getName()));
        return all;
    }

    /** The members that hand out a carrier's value, "owner.member" ({@code SystemEditionReadsLedgerTest} adds the test
     *  runner's, L1). */
    protected Set<String> carrierMembers() {
        return CARRIER_MEMBERS;
    }

    /** "reader -> Carrier.member" -> its call sites, measured 2026-12-01 on {@code main} at {@code ffe5acf73}: 107
     *  kinds of read, 150 call sites. 150 -> 139, E-2 (2026-12-01, the one value): gone, the doors' comparison settings
     *  (EngineComparisons.RULE and PureComparisons.RULE, read 4 times; CrossTypeRule's Comparing, 2; the planner's
     *  Edition.setting and CrossTypeRule.comparing, 2; the compiler's LiteCrossTypeRule.INSTANCE and AS_WRITTEN, 5), and
     *  the 11 calls of the door's helpers (EngineComparisons.query and asTheDatabases), counted while those classes were
     *  settings themselves; come, a door naming its code's edition (Edition.LITE, PURE or ENGINE, 12) and the planner's
     *  check of the style's edition (Edition.typedIn, 1). 101 kinds. (Measured again at L1: 140 call sites and 102 kinds
     *  before its widening -- E-2's note was one short of each.) 140 -> 231 -> 265 call sites, 102 -> 168 -> 191 kinds, L1 (2026-12-02,
     *  the one-edition finish line, the user's go that day, "Yes let's go", on the plan whose L1 is this): the carriers
     *  widened to every mechanism of the code census, nothing moved but the count; then the compiler's classes outside
     *  the edition's package counted and members matched through subtypes (the review of L1, M2 and S6). 261 -> 254
     *  call sites, 187 -> 184 kinds, L3 (2026-12-02, the one-edition program, its plan's go): gone, the planner's five
     *  stamping questions (Edition.stampsTestBodies, stampsOutsideStore, constraintsOutsideStore,
     *  transformsOutsideStore, 8 reads) for one, Edition.marksOutsideStore (5), with Placement's programsRunInTheStore
     *  (1); the typed call's stamp read by the lowering and the store resolver (TypedNativeCall.outsideStore and
     *  stampedOutsideStore, 4); the dialect's settings forms (PureText's and H2's, 4); the table's SUBSTRING, SUBSTR,
     *  TRIM and SORT_TIES rows (5) for the type-checker's choice of the edition's own function (EditionRules'
     *  calledFunction, tieFunction, crossTypes, comparisonFunction and castIsItsOwnFunction, 6) from the rows the edge
     *  provides (EngineEditionRows, PureEditionRows, 4: each names its edition and its cross-type rule); the substring
     *  flag read where a test body and a store query are planned (2 more). */
    private static final Map<String, Integer> CORE_READS = Map.ofEntries(
            // the doors at the core's front: the compiler's entries and the typed query
            Map.entry("Compiler -> compiler.spec.edition.Edition.LITE", 4),
            Map.entry("Compiler -> database.PlanStyle.PRODUCT", 1),
            Map.entry("Compiler -> database.PlanStyle.dialect", 1),
            Map.entry("TypedQuery -> database.PlanStyle.PRODUCT", 3),
            // the edge: the styles, the doors' editions, legend-engine's feature flags
            Map.entry("edge.EdgePureOnlyTexts -> lowering.DateTimeTexts.dateTimeText", 2),
            Map.entry("edge.EngineComparisons -> compiler.spec.edition.Edition.ENGINE", 3),
            Map.entry("edge.EngineEditionRows -> compiler.spec.CrossTypeRule.AS_WRITTEN", 1),
            Map.entry("edge.EngineEditionRows -> compiler.spec.edition.Edition.ENGINE", 1),
            Map.entry("edge.EnginePlans -> platform.Feature.PUSH_DOWN_ENUM_TRANSFORM", 3),
            Map.entry("edge.EngineTable -> compiler.spec.edition.Edition.ENGINE", 1),
            Map.entry("edge.EngineTable -> platform.Feature.CORRECT_SQL_SUBSTRING_INDEXING", 2),
            Map.entry("edge.ModelInput -> compiler.spec.edition.Edition.ENGINE", 2),
            Map.entry("edge.PureComparisons -> compiler.spec.edition.Edition.PURE", 1),
            Map.entry("edge.PureEditionRows -> compiler.spec.edition.Edition.PURE", 1),
            Map.entry("edge.PureEditionRows -> edge.PureCrossTypes.RULE", 1),
            Map.entry("edge.PureTable -> compiler.spec.edition.Edition.PURE", 1),
            // (edge.PureText -> database.PlanStyle.answers, 1: deleted 2026-12-02, the one-edition program's L8, census C09 --
            // the SQL-text arm installed in a run's options by the door definition, never asked of a style)
            Map.entry("edge.PureText -> database.PlanStyle.dialect", 2),
            Map.entry("edge.PureText -> database.PlanStyle.facet", 4),
            Map.entry("edge.PureText -> database.PlanStyle.graphKeyDate", 2),
            Map.entry("edge.PureText -> database.PlanStyle.graphKeyString", 2),
            Map.entry("edge.PureText -> database.PlanStyle.traceCell", 2),
            Map.entry("edge.PureText -> database.PlanStyle.twoForm", 2),
            Map.entry("edge.PureText -> edge.EdgeDateTimeTexts.INSTANCE", 1),
            Map.entry("edge.PureText -> edge.EdgeLoweringForms.INSTANCE", 1),
            Map.entry("edge.PureText -> edge.EdgePureOnlyTexts.INSTANCE", 1),
            Map.entry("edge.PureText -> edge.EngineTable.DOOR", 1),
            Map.entry("edge.PureText -> edge.EngineTable.PCT", 1),
            Map.entry("edge.PureText -> edge.EngineTable.TESTS", 1),
            Map.entry("edge.PureText -> edge.PureListTexts.INSTANCE", 1),
            Map.entry("edge.PureText -> edge.PureTable.DOOR", 1),
            Map.entry("edge.TestDataRoutes -> testdatagen.LitePrinting.INSTANCE", 1),
            Map.entry("edge.TestDataRoutes -> testdatagen.TestDataPlanner$Printing.checkTree", 1),
            Map.entry("edge.TestDataRoutes -> testdatagen.TestDataPlanner$Printing.headerName", 1),
            Map.entry("edge.TestDataRoutes -> testdatagen.TestDataPlanner$Printing.headerOrder", 1),
            Map.entry("edge.TestDataRoutes -> testdatagen.TestDataPlanner$Printing.tableOrder", 1),
            Map.entry("edge.TestDataRoutes -> testdatagen.TestDataPlanner$Printing.unidentified", 1),
            // the planner
            Map.entry("planner.BodyPlanner -> database.PlanStyle.facet", 2),
            Map.entry("planner.BodyPlanner -> database.PlanStyle.graphKeyDate", 1),
            Map.entry("planner.BodyPlanner -> database.PlanStyle.graphKeyString", 1),
            Map.entry("planner.BodyPlanner -> planner.Edition.marksOutsideStore", 1),
            Map.entry("planner.BodyPlanner -> planner.UpstreamPlans.ddlText", 2),
            Map.entry("planner.BodyPlanner -> platform.Feature.CORRECT_SQL_SUBSTRING_INDEXING", 1),
            Map.entry("planner.FramePlanner -> lowering.ProductLoweringForms.envelopeRefused", 2),
            Map.entry("planner.FramePlanner -> planner.Edition.marksOutsideStore", 2),
            Map.entry("planner.OutputPlan -> database.PlanStyle.PRODUCT", 1),
            Map.entry("planner.Placement -> planner.Edition.programsRunInTheStore", 1),
            Map.entry("planner.PlanAllocations -> database.PlanStyle.dialect", 1),
            Map.entry("planner.PlanAllocations -> database.PlanStyle.facet", 1),
            Map.entry("planner.PlanAllocations -> database.PlanStyle.twoForm", 2),
            Map.entry("planner.PlanAllocations -> planner.ActivityTexts.activitySql", 1),
            Map.entry("planner.PlanAllocations -> planner.RoutedQueries.routingActivity", 1),
            Map.entry("planner.PlanAllocations -> planner.UpstreamPlans.planRows", 1),
            Map.entry("planner.PlanEnv -> database.PlanStyle.dialect", 1),
            Map.entry("planner.PlanEnv -> database.PlanStyle.facet", 1),
            Map.entry("planner.PlanEnv -> database.PlanStyle.traceCell", 1),
            Map.entry("planner.PlanEnv -> database.PlanStyle.twoForm", 4),
            Map.entry("planner.PlanEnv -> lowering.ProductListTexts.INSTANCE", 1),
            Map.entry("planner.PlanEnv -> lowering.ProductLoweringForms.INSTANCE", 1),
            Map.entry("planner.PlanEnv -> planner.Edition.rowsByDatabase", 1),
            Map.entry("planner.PlanEnv -> planner.Edition.table", 2),
            Map.entry("planner.PlanEnv -> planner.Edition.typedIn", 1),
            // + 2026-12-01 (E-2, the independent review's should-fix): the typed query's edition, read by the same
            // check against the style's (PlanEnv.refuseAnothersEdition), counted since SpecCompiler.edition is a
            // carrier member; it goes with the check, E-9
            Map.entry("planner.PlanEnv -> compiler.spec.SpecCompiler.edition", 1),
            Map.entry("planner.PlanEnv -> planner.LiteEdition.INSTANCE", 1),
            Map.entry("planner.PlanMaker -> database.PlanStyle.PRODUCT", 3),
            Map.entry("planner.PlanMaker -> database.PlanStyle.dialect", 1),
            Map.entry("planner.PlanTextRoutines -> database.PlanStyle.facet", 1),
            Map.entry("planner.PlanTextRoutines -> planner.UpstreamPlans.routineText", 1),
            Map.entry("planner.ProductStatements -> database.PlanStyle.PRODUCT", 1),
            Map.entry("planner.ProductStatements -> planner.Edition.marksOutsideStore", 2),
            Map.entry("planner.ProductStatements -> planner.Edition.writtenFlagsRead", 2),
            Map.entry("planner.SystemCatalog -> database.PlanStyle.dialect", 1),
            Map.entry("planner.SystemRoutes -> database.PlanStyle.dialect", 1),
            // the lowering
            Map.entry("lowering.CastPolicy -> lowering.EditionTable.checks", 1),
            Map.entry("lowering.CastPolicy -> lowering.LiteEditionTable.INSTANCE", 1),
            Map.entry("lowering.FeatureRules -> platform.Feature.CORRECT_SQL_SUBSTRING_INDEXING", 2),
            Map.entry("lowering.FeatureRules -> platform.Feature.LEGACY_SQL_NULL_UNSAFE_EQUALS", 1),
            Map.entry("lowering.FeatureRules -> platform.Feature.PUSH_DOWN_ENUM_TRANSFORM", 1),
            Map.entry("lowering.JsonLane -> lowering.LoweringForms.parsedJson", 1),
            Map.entry("lowering.ListEncodings -> lowering.EditionTable.checks", 1),
            // (lowering.Lowerer -> lowering.LoweringForms.existsJoin and .whereZones, 1 each: deleted 2026-12-02, the one-edition program's L2, census C12e/C12f: every door writes the EXISTS as lowered and appends its conjuncts (S367 amended by the user's word); a down move)
            Map.entry("lowering.Lowerer -> lowering.LoweringForms.executeValues", 2),
            Map.entry("lowering.Lowerer -> lowering.LoweringForms.objectReferenceConnection", 1),
            Map.entry("lowering.Lowerer -> platform.Feature.LEGACY_SQL_NULL_UNSAFE_EQUALS", 1),
            Map.entry("lowering.NamedRules -> lowering.EditionTable.emptyCellWord", 1),
            Map.entry("lowering.ProductRelationText -> lowering.DateTimeTexts.dateTimeText", 1),
            Map.entry("lowering.Scalars -> lowering.DateTimeTexts.dateTimeText", 1),
            Map.entry("lowering.Scalars -> lowering.EditionTable.checks", 3),
            Map.entry("lowering.Scalars -> lowering.EditionTable.lowersAs", 1),
            Map.entry("lowering.Scalars -> lowering.ListTexts.anyList", 1),
            Map.entry("lowering.Scalars -> lowering.PureOnlyTexts.formatPadded", 1),
            Map.entry("lowering.Scalars -> lowering.PureOnlyTexts.formatR", 1),
            Map.entry("lowering.Scalars -> lowering.PureOnlyTexts.instanceText", 1),
            Map.entry("lowering.Scalars -> lowering.PureOnlyTexts.representation", 1),
            Map.entry("lowering.Scalars -> lowering.PureOnlyTexts.representationOf", 1),
            Map.entry("lowering.Styled -> lowering.LiteEditionTable.INSTANCE", 1),
            Map.entry("lowering.Styled -> lowering.ProductListTexts.INSTANCE", 1),
            Map.entry("lowering.Styled -> lowering.ProductLoweringForms.INSTANCE", 1),
            Map.entry("lowering.TaggedLists -> lowering.ListTexts.mixedList", 1),
            // the dialects
            // L1 (2026-12-02, the one-edition program's finish line): the census's other mechanisms counted -- the
            // rules the edition's table names (C18, NamedRule: its switch reads an ordinal per arm), the outside-any-store
            // stamp (C19), the writer hooks only the edge's writers use (C35), the harness's raw-SQL hook (C04): 66
            // kinds, 91 call sites
            Map.entry("edge.EmptyCellTexts -> lowering.NamedRule.EMPTY_CELL_TEXT_AS_TDS_NULL", 1),
            Map.entry("edge.EngineAnswers -> result.ResultSink.execution", 2),
            Map.entry("edge.EngineAnswers -> result.ResultSink.planned", 1),
            Map.entry("edge.EngineTable -> compiler.spec.typed.TypedNativeCall.outsideStore", 3),
            Map.entry("edge.EngineTable -> lowering.NamedRule.CAST_TO_BARE_DECIMAL", 1),
            Map.entry("edge.EngineTable -> lowering.NamedRule.DATE_DIFF_AS_GIVEN", 1),
            Map.entry("edge.EngineTable -> lowering.NamedRule.DATE_TIME_TEXT_BY_CAST", 1),
            Map.entry("edge.EngineTable -> lowering.NamedRule.EXTREME_OF_TWO_IN_THE_DATABASES_TYPE", 1),
            Map.entry("edge.EngineTable -> lowering.NamedRule.FLOAT_TEXT_BY_CAST", 1),
            Map.entry("edge.EngineTable -> lowering.NamedRule.FLOAT_TEXT_BY_CAST_OF_A_DOUBLE", 1),
            Map.entry("edge.EngineTable -> lowering.NamedRule.ROUND_AS_GIVEN", 1),
            Map.entry("edge.EngineTable -> lowering.NamedRule.SPLIT_PART_AS_GIVEN", 1),
            Map.entry("edge.EngineTable -> lowering.NamedRule.SQL_POSITION", 1),
            Map.entry("edge.EngineTable -> lowering.NamedRule.SUBSTR_AS_GIVEN", 1),
            Map.entry("edge.EngineTable -> lowering.NamedRule.TEXT_CAST_TO_FLOAT", 1),
            Map.entry("edge.EngineTable -> lowering.NamedRule.TEXT_CAST_TO_INTEGER", 1),
            Map.entry("edge.EngineTable -> lowering.NamedRule.TEXT_HAS_NO_CASED_LETTER", 1),
            Map.entry("edge.EngineTable -> lowering.NamedRule.TEXT_IS_PLAIN_DECIMAL", 1),
            Map.entry("edge.EngineTable -> lowering.NamedRule.TRUST_ONE", 1),
            Map.entry("edge.PrintedRelations -> result.ResultSink.execution", 1),
            Map.entry("edge.PrintedRelations -> result.ResultSink.needsAPlan", 1),
            Map.entry("edge.PrintedRelations -> result.ResultSink.planned", 1),
            Map.entry("edge.UpstreamTies -> lowering.NamedRule.EXTREME_KEEPS_THE_FOLDS_TIE", 1),
            Map.entry("exec.PlanRunner -> result.ResultSink.execution", 1),
            Map.entry("exec.ProgramRunner -> result.ResultSink.execution", 1),
            Map.entry("exec.ProgramRunner -> result.ResultSink.needsAPlan", 1),
            Map.entry("exec.ProgramRunner -> result.ResultSink.planned", 1),
            Map.entry("lowering.DateShifts -> compiler.spec.typed.TypedNativeCall.outsideStore", 1),
            Map.entry("lowering.NamedRules -> lowering.NamedRule.CAST_TO_BARE_DECIMAL", 1),
            Map.entry("lowering.NamedRules -> lowering.NamedRule.DATE_DIFF_AS_GIVEN", 1),
            Map.entry("lowering.NamedRules -> lowering.NamedRule.DATE_TIME_TEXT_BY_CAST", 1),
            Map.entry("lowering.NamedRules -> lowering.NamedRule.EMPTY_CELL_TEXT_AS_TDS_NULL", 1),
            Map.entry("lowering.NamedRules -> lowering.NamedRule.EXTREME_KEEPS_THE_FOLDS_TIE", 1),
            Map.entry("lowering.NamedRules -> lowering.NamedRule.EXTREME_OF_TWO_IN_THE_DATABASES_TYPE", 1),
            Map.entry("lowering.NamedRules -> lowering.NamedRule.FLOAT_TEXT_BY_CAST", 1),
            Map.entry("lowering.NamedRules -> lowering.NamedRule.FLOAT_TEXT_BY_CAST_OF_A_DOUBLE", 1),
            Map.entry("lowering.NamedRules -> lowering.NamedRule.ROUND_AS_GIVEN", 1),
            Map.entry("lowering.NamedRules -> lowering.NamedRule.SPLIT_PART_AS_GIVEN", 1),
            Map.entry("lowering.NamedRules -> lowering.NamedRule.SQL_POSITION", 1),
            Map.entry("lowering.NamedRules -> lowering.NamedRule.SUBSTRING_AS_GIVEN", 1),
            Map.entry("lowering.NamedRules -> lowering.NamedRule.SUBSTR_AS_GIVEN", 1),
            Map.entry("lowering.NamedRules -> lowering.NamedRule.TEXT_CAST_TO_FLOAT", 1),
            Map.entry("lowering.NamedRules -> lowering.NamedRule.TEXT_CAST_TO_INTEGER", 1),
            Map.entry("lowering.NamedRules -> lowering.NamedRule.TEXT_HAS_NO_CASED_LETTER", 1),
            Map.entry("lowering.NamedRules -> lowering.NamedRule.TEXT_IS_PLAIN_DECIMAL", 1),
            Map.entry("lowering.NamedRules -> lowering.NamedRule.TRIM_AS_GIVEN", 1),
            Map.entry("lowering.NamedRules -> lowering.NamedRule.TRUST_ONE", 1),
            Map.entry("lowering.NamedRules -> lowering.NamedRule.ordinal", 20),
            Map.entry("lowering.NamedRules -> lowering.NamedRule.values", 1),
            Map.entry("resolver.ChainNormalizer -> compiler.spec.typed.TypedNativeCall.outsideStore", 2),
            Map.entry("resolver.DriverPkAppend -> compiler.spec.typed.TypedNativeCall.outsideStore", 1),
            Map.entry("resolver.GraphEmission -> compiler.spec.typed.TypedNativeCall.outsideStore", 1),
            Map.entry("resolver.StackBuilder -> compiler.spec.typed.TypedNativeCall.outsideStore", 1),
            Map.entry("resolver.SubQueryLift -> compiler.spec.typed.TypedNativeCall.outsideStore", 1),
            Map.entry("resolver.Substitution -> compiler.spec.typed.TypedNativeCall.outsideStore", 1),
            Map.entry("resolver.SyntheticHeads -> compiler.spec.typed.TypedNativeCall.outsideStore", 1),
            Map.entry("resolver.TemporalFrame -> compiler.spec.typed.TypedNativeCall.outsideStore", 1),
            Map.entry("result.Output -> result.ResultSink.execution", 1),
            Map.entry("result.Output -> result.ResultSink.planned", 1),
            Map.entry("setup.CsvSeed -> sql.dialect.SqlDialect.raw", 1),
            // the compiler's classes outside the edition's package (L1's review, M2, 2026-12-02): the typer's own reads
            // (SpecCompiler, Typer and the checkers: the design moves them into compiler.spec.edition) and the inliner's
            // (UserCallInliner, step G-half, after the type-checker: to leave); 23 kinds, 34 call sites
            Map.entry("compiler.spec.CastChecker -> compiler.spec.edition.EditionRules.castIsItsOwnFunction", 1),
            Map.entry("compiler.spec.EqualityClasses -> compiler.spec.typed.TypedNativeCall.outsideStore", 1),
            Map.entry("compiler.spec.IfChecker -> compiler.spec.typed.TypedNativeCall.outsideStore", 1),
            Map.entry("compiler.spec.LiteCrossTypeRule -> compiler.spec.typed.TypedNativeCall.outsideStore", 1),
            Map.entry("compiler.spec.NavigateChecker -> compiler.spec.typed.TypedNativeCall.outsideStore", 1),
            Map.entry("compiler.spec.ResultEnvelopeSplice -> compiler.spec.typed.TypedNativeCall.outsideStore", 2),
            Map.entry("compiler.spec.SpecCompiler -> compiler.spec.CrossTypeRule.AS_WRITTEN", 1),
            Map.entry("compiler.spec.SpecCompiler -> compiler.spec.edition.Edition.LITE", 2),
            Map.entry("compiler.spec.SpecCompiler -> compiler.spec.edition.EditionRules.comparisonFunction", 1),
            Map.entry("compiler.spec.SpecCompiler -> compiler.spec.edition.EditionRules.crossTypes", 1),
            Map.entry("compiler.spec.TdsDesugars -> compiler.spec.typed.TypedNativeCall.outsideStore", 1),
            Map.entry("compiler.spec.Typer -> compiler.spec.CrossTypeRule.answersAKeptComparisonByItsTypes", 1),
            Map.entry("compiler.spec.Typer -> compiler.spec.CrossTypeRule.atRunTime", 2),
            Map.entry("compiler.spec.Typer -> compiler.spec.CrossTypeRule.atTheCall", 2),
            Map.entry("compiler.spec.Typer -> compiler.spec.CrossTypeRule.inBody", 1),
            Map.entry("compiler.spec.Typer -> compiler.spec.CrossTypeRule.inGenericBody", 1),
            Map.entry("compiler.spec.Typer -> compiler.spec.CrossTypeRule.inQuery", 1),
            Map.entry("compiler.spec.Typer -> compiler.spec.CrossTypeRule.readsBodies", 2),
            Map.entry("compiler.spec.Typer -> compiler.spec.LiteCrossTypeRule.INSTANCE", 3),
            Map.entry("compiler.spec.Typer -> compiler.spec.edition.Edition.LITE", 2),
            Map.entry("compiler.spec.Typer -> compiler.spec.edition.EditionRules.calledFunction", 1),
            Map.entry("compiler.spec.Typer -> compiler.spec.edition.EditionRules.comparisonFunction", 1),
            Map.entry("compiler.spec.Typer -> compiler.spec.edition.EditionRules.crossTypes", 2),
            Map.entry("compiler.spec.Typer -> compiler.spec.edition.EditionRules.tieFunction", 1),
            Map.entry("compiler.spec.Typer -> compiler.spec.typed.TypedNativeCall.outsideStore", 1),
            Map.entry("compiler.spec.UserCallInliner -> compiler.spec.typed.TypedNativeCall.outsideStore", 2),
            Map.entry("compiler.spec.typed.ContextReading -> platform.Feature.valueOf", 1));

    /** The ledger this run holds the measure to: the core's rows here, the system's in its subclass. */
    protected Map<String, Integer> ledger() {
        return CORE_READS;
    }

    /** {@code classes}' reads of a carrier, outside the edition's own package and outside the carrier's own class. Until
     *  L1 (2026-12-02) the whole compiler was left out; the plan's rule is that the edition's package alone reads it,
     *  so the compiler's other classes count too (the independent review of L1, M2: the inliner, step G-half, after the
     *  type-checker, and the typer's classes outside the package, which the design moves into it). */
    static Map<String, Integer> reads(JavaClasses classes, Set<String> carriers, Set<String> members) {
        Map<String, Integer> counted = new TreeMap<>();
        for (JavaClass c : classes) {
            String reader = top(c.getName());
            if (reader.startsWith("com.legend.compiler.spec.edition.") || carriers.contains(reader)) {
                continue;
            }
            for (JavaAccess<?> access : c.getAccessesFromSelf()) {
                JavaClass owner = access.getTargetOwner();
                if (top(owner.getName()).equals(reader) || !carries(owner, carriers)
                        && !carriesMember(owner, access.getName(), members)) {
                    continue;
                }
                counted.merge(shortName(reader) + " -> " + shortName(owner.getName()) + "." + access.getName(), 1,
                        Integer::sum);
            }
        }
        return counted;
    }

    /** Whether {@code name} on {@code owner} is one of {@code members} ("Owner.member"): by the declaring type or any of
     *  its subtypes a call is made through (the review of L1, S6: {@code duckDb.raw(..)} names DuckDb, not SqlDialect). */
    private static boolean carriesMember(JavaClass owner, String name, Set<String> members) {
        for (String member : members) {
            int dot = member.lastIndexOf('.');
            if (member.substring(dot + 1).equals(name)
                    && (owner.getName().equals(member.substring(0, dot)) || owner.isAssignableTo(member.substring(0, dot)))) {
                return true;
            }
        }
        return false;
    }

    /** Whether {@code owner} is a carrier or implements one. */
    private static boolean carries(JavaClass owner, Set<String> carriers) {
        if (carriers.contains(owner.getName())) {
            return true;
        }
        for (String carrier : carriers) {
            if (owner.isAssignableTo(carrier)) {
                return true;
            }
        }
        return false;
    }

    private static String top(String className) {
        int nested = className.indexOf('$');
        return nested < 0 ? className : className.substring(0, nested);
    }

    private static String shortName(String className) {
        return className.startsWith("com.legend.") ? className.substring("com.legend.".length()) : className;
    }

    /** The measure written as the ledger is, to paste where a read went or a note moves a count. */
    private static String asLedger(Map<String, Integer> measured) {
        StringBuilder out = new StringBuilder();
        measured.forEach((k, v) -> out.append("            Map.entry(\"").append(k).append("\", ").append(v)
                .append("),\n"));
        return out.toString();
    }

    @Test
    void everyReadOfTheEditionAfterTheTypeCheckerIsInTheLedger() {
        Map<String, Integer> measured = reads(ArchitectureTest.coreAndTheHostsDoors(), carriers(), carrierMembers());
        Map<String, Integer> held = ledger();
        Map<String, String> grown = new TreeMap<>();
        Map<String, String> shrunk = new TreeMap<>();
        measured.forEach((k, n) -> {
            int pinned = held.getOrDefault(k, 0);
            if (n > pinned) {
                grown.put(k, pinned + " -> " + n);
            }
        });
        held.forEach((k, pinned) -> {
            int n = measured.getOrDefault(k, 0);
            if (n < pinned) {
                shrunk.put(k, pinned + " -> " + n);
            }
        });
        assertEquals(Map.of(), grown, "a new read of the edition after the type-checker (one-edition program, E-1):"
                + " an edition-dependent construct is the type-checker's, chosen as a typed call there; this ledger"
                + " grows only on the user's word. The measure:\n" + asLedger(measured));
        assertEquals(Map.of(), shrunk, "a read of the edition went: pin its count down in the ledger, with the date and"
                + " the task. The measure:\n" + asLedger(measured));
    }

    /** The ledger sees a planted reader: a planning class asking the door's edition a question. */
    @Test
    void theLedgerSeesAPlantedReader() {
        Map<String, Integer> planted = reads(
                new ClassFileImporter().importClasses(com.legend.planner.PlantedEditionReader.class), carriers(),
                carrierMembers());
        assertTrue(planted.containsKey("planner.PlantedEditionReader -> planner.Edition.marksOutsideStore"),
                "the ledger did not see the planted reader: " + planted);
    }
}
