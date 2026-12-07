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
            // (planner.Edition and planner.LiteEdition: deleted build 4 of the one-edition program, 2026-12-04 -- the edition the type-checker's alone, set by
            // the door, TypedQuery.inEdition; the style is connection data)
            // (lowering.EditionTable and LiteEditionTable: deleted 2026-12-02, the one-edition program's L4, census C17)
            // PlanStyle counted until it is deleted (2026-12-06: its relabel as connection data dropped, the user's ruling
            // "agree on b - lets delete the code and remove that  from going through all the pipleine at all!")
            "com.legend.database.PlanStyle",
            "com.legend.compiler.spec.CrossTypeRule",
            // the edition package's two classes the planner, the resolver and the inliner call after the type-checker
            // (B1a, 2026-12-06: uncounted until then, row 1.1 of the one-edition list of record; the theme-E spike's
            // measure, 7 calls): where code runs, and on which database, answered by the edition rows after the typer.
            // B1b moves them into the type-checker
            "com.legend.compiler.spec.edition.OutsideAStoreQuery",
            "com.legend.compiler.spec.edition.OfTheDatabase",
            // THE ONE PLACEMENT PASS after store resolution (the placement-pass build, 2026-12-07; invariant 2.4 of
            // docs/records/ARCHITECTURE-TARGET-2026-12-07.md): counted, so its one call -- the ruled place -- is seen
            "com.legend.compiler.spec.edition.EditionPass",
            // the one value and its rules (the one-edition program's E-2, 2026-12-01; CrossTypeRule's Comparing, the
            // functions a setting compared by, went into them): read by the type-checker alone, so every read here is
            // a door handing its code's edition or a reader after the type-checker still to move
            "com.legend.compiler.spec.edition.Edition",
            "com.legend.compiler.spec.edition.EditionRules",
            "com.legend.platform.Feature");
            // widened to every mechanism of the code census (the one-edition program's L1, 2026-12-02,
            // docs/records/edition-homework/one-edition-code-census-2026-12-02.md): the rules the edition's table names
            // (C18: deleted 2026-12-02, L4) and the product writers' cell texts (C34: CellText$Forms, deleted
            // 2026-12-03, L7); the style's kinds were counted already

    /** Members that hand out a carrier's value from a class that is no carrier itself: the spec compiler's edition
     *  (the one-edition program's E-2, 2026-12-01; the independent review's should-fix of that day: a read of it after
     *  the type-checker, the planner's check of the style's edition, went uncounted). "owner.member". */
    private static final Set<String> CARRIER_MEMBERS = Set.of("com.legend.compiler.spec.SpecCompiler.edition",
            // the equality function a test body's plan names, read off the spec compiler after typing (B1a, 2026-12-06:
            // uncounted until then, the theme-E spike's measure)
            "com.legend.compiler.spec.SpecCompiler.equalityFunction",
            // the census's mechanisms that are a member, not a type (L1, 2026-12-02): SQLite's Decimal arithmetic (C02),
            // the harness's raw-SQL translation (C04), the outside-any-store stamp (C19), the writer hooks only the
            // edge's writers use (C35), a quirk constant (C44), and exec's hooks for the harness's recorder and run
            // (C27, C28)
            // (com.legend.sql.dialect.SQLite.refusesDecimalArithmetic, C02: deleted 2026-12-02, L4 -- SQLite refuses a
            // Decimal's arithmetic at every door)
            // (com.legend.sql.dialect.SqlDialect.raw, C04: deleted 2026-12-05, the setup-SQL build -- a test's text written
            // for H2 is read into the product's tree by the test planner, testplan.ForeignSql)
            // (TypedNativeCall.outsideStore and stampedOutsideStore, C19: deleted 2026-12-02, L4)
            // (com.legend.result.ResultSink.execution and .planned, C35: deleted 2026-12-03, L7, the user's "Yes on run
            // id" -- the run's id a fact of every answer, result.Answer, and no writer handed the plan)
            // (com.legend.result.ResultSink.needsAPlan, C35: deleted 2026-12-03, L7 -- no test body's run makes
            // legend-engine's answer, SystemArchitectureTest.noTestBodyRunMakesLegendEnginesAnswer)
            // (com.legend.parser.EngineQuirks.RELATIONAL_ARITH_MISASSOCIATION, census C44, a constant always true and
            // inlined where it was read: deleted 2026-12-02, the one-edition program's L2)
            "com.legend.exec.ProgramRunner$ProgramSink.seeded", "com.legend.exec.ProgramRunner$ProgramSink.effectRan",
            "com.legend.exec.ProgramRunner$ProgramSink.writing");

    /** Every carrier: the named ones, and each facet and two-form kind the style hands out ({@code
     *  SystemEditionReadsLedgerTest} adds the test runner's, L1). */
    protected Set<String> carriers() {
        Set<String> all = new LinkedHashSet<>(NAMED_CARRIERS);
        // (edge.PlanStyleFacets.KINDS: deleted 2026-12-03 with the style's facet, census C07a and C07b of the
        // one-edition program; the core's step after inlining in its place, which only the
        // doors that run legend-engine's and legend-pure's own tests install -- planner.AfterInlining, a carrier here
        // until build 3 of the one-edition program deleted it whole, its commit Z, 2026-12-04)
        // (edge.PlanStyleFacets.TWO_FORMS, the two-form kinds: deleted build 4 of the one-edition program, 2026-12-04 with PlanStyle.twoForm)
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
     *  flag read where a test body and a store query are planned (2 more). 246 -> 146 call sites, 177 -> 107 kinds, L4
     *  (2026-12-03, the one-edition program, approved by kind under item 22 (3) of its plan of record): gone, the door's
     *  table and its rows (EditionTable, LiteEditionTable, the edge's EngineTable and PureTable, the planner's
     *  Edition.table and rowsByDatabase), the named rules the table chose (NamedRule, NamedRules: 20 ordinal reads and 18
     *  members), the typed call's outside-store stamp (TypedNativeCall.outsideStore, 20 reads in the compiler, the
     *  resolver and the lowering) and the planner's Edition.marksOutsideStore (5), the plan style's parsedJson form and
     *  the planner's facet read: legend-engine's database rows are functions the type-checker writes
     *  (EditionRules.typedFunction, 1) from the rows the edge provides, which name their editions (EngineEdition and
     *  PureEdition, the door's editions renamed from the tables, 2; the substring flag the engine edition reads, 1, until
     *  the flags slice); the door names its editions (PureText, 4, for the tables' 4) and asks the style's facet twice where it asked four times; a legend-pure text's DateTime is still the style's
     *  two-form text (PureTexts -> DateTimeTexts.dateTimeText, 2, census C11: a mid-calculation text stays faithful as an
     *  edition's, item 8 of the plan's section 2). L5 (2026-12-03, the one-edition program, census C16b; a shrink): gone,
     *  Placement's programsRunInTheStore (1) and the door's PCT edition (PureText -> EngineEdition.PCT, 1): legend-engine's
     *  PCT door writes each case under {@code ->from(runtime)} as upstream's adapter sends it, and every program is
     *  placed by its shape. L7 (2026-12-03, the one-edition program, census C38 and C35; a shrink of one site, one read
     *  moved): the compiler names lite's edition three times, not four (the overload that took a caller's words of a
     *  compile error is deleted, a door words the errors it is handed), and lite's model check names it at its door
     *  (server.LiteV1Planning, 1: a door names the edition it admits code in); gone, the writers' question whether
     *  they need a plan (ResultSink.needsAPlan, read by exec's program runner and the edge's witness, 2). L7 (2026-12-03,
     *  census C35, the user's "Yes on run id"; a shrink of 10 sites, 9 kinds): gone, the writers' two hooks
     *  (ResultSink.execution and .planned, told by the runners and the result library and passed on by the edge): the
     *  run's id is a fact of every answer ({@code result.Answer}), told once where its writer is made, and no writer is
     *  handed the plan. */
    private static final Map<String, Integer> CORE_READS = Map.ofEntries(
            // the doors at the core's front: the compiler's entries and the typed query
            Map.entry("Compiler -> compiler.spec.edition.Edition.LITE", 3),
            // the edge: the styles, the doors' editions, legend-engine's feature flags
            Map.entry("edge.EngineComparisons -> compiler.spec.edition.Edition.ENGINE", 3),
            // (edge.EngineEdition -> compiler.spec.edition.Edition.ENGINE, 1: build 4 of the one-edition program, 2026-12-04: planner.Edition, LiteEdition, edge.PureEdition and EngineEdition deleted with PlanStyle.twoForm and PlanEnv's edition check -- the edition the type-checker's alone, the style a record of connection data; a down move)
            // (edge.EngineEdition -> platform.Feature.CORRECT_SQL_SUBSTRING_INDEXING, 1: deleted with writtenFlagsRead (2026-12-03, the one-edition program's L4, census C16c and C25: the flags settled by the planner, OfTheDatabase; a down move))
            // (2026-12-06, B1a: legend-engine's rule moved to the edge, edge.EngineCrossTypes, from CrossTypeRule.AS_WRITTEN)
            Map.entry("edge.EngineEditionRows -> edge.EngineCrossTypes.RULE", 1),
            Map.entry("edge.EngineEditionRows -> compiler.spec.edition.Edition.ENGINE", 1),
            // (edge.EnginePlans -> platform.Feature.PUSH_DOWN_ENUM_TRANSFORM, 3: deleted 2026-12-04 with legend-engine's
            // plan text for tests, build 3 of the one-edition program, the user's ruling "Okay we can delete the second
            // PlanGen"; a down move)
            Map.entry("edge.ModelInput -> compiler.spec.edition.Edition.ENGINE", 2),
            Map.entry("edge.PureComparisons -> compiler.spec.edition.Edition.PURE", 1),
            // (edge.PureEdition -> compiler.spec.edition.Edition.PURE, 1: build 4 of the one-edition program, 2026-12-04: planner.Edition, LiteEdition, edge.PureEdition and EngineEdition deleted with PlanStyle.twoForm and PlanEnv's edition check -- the edition the type-checker's alone, the style a record of connection data; a down move)
            Map.entry("edge.PureEditionRows -> compiler.spec.edition.Edition.PURE", 1),
            Map.entry("edge.PureEditionRows -> edge.PureCrossTypes.RULE", 1),
            // (edge.PureText -> database.PlanStyle.answers, 1: deleted 2026-12-02, the one-edition program's L8, census C09 --
            // the SQL-text arm installed in a run's options by the door definition, never asked of a style)
            // (edge.PureText -> database.PlanStyle.PRODUCTS, 1: grown with build 4 of the one-edition program, 2026-12-04,
            // pending the user's word, and gone with the setup-SQL build, 2026-12-05, the writers deleted; a down move)
            // + (build 4 of the one-edition program, 2026-12-04: legend-engine's connection data made as a value, PureText.EDGE_CONNECTION = new PlanStyle(...) -- until then three anonymous styles PureText implemented, whose own answers this ledger did not count; GROWN, pending the user's word)
            // (edge.PureText -> database.PlanStyle.facet, 2: the style's facet deleted (2026-12-03, the one-edition program's L7, census C07a and C07b, the user's "Yes to the first two": the plan texts are
            // answered after inlining by the step the harness's door installs, planner.AfterInlining); a down move)
            // (edge.PureText -> database.PlanStyle.graphKeyDate and graphKeyString, 2 each: the style's graph keys deleted 2026-12-03, the one-edition program's L7, census C06, the user's rulings of that day: a key with arguments is the property call as Pure writes it on every door, and legend-engine's presenter re-spells it, edge.Presenter#engineKeys; a down move)
            // (edge.PureText -> database.PlanStyle.twoForm, 2: build 4 of the one-edition program, 2026-12-04: planner.Edition, LiteEdition, edge.PureEdition and EngineEdition deleted with PlanStyle.twoForm and PlanEnv's edition check -- the edition the type-checker's alone, the style a record of connection data; a down move)
            // (edge.PureText -> edge.EdgeDateTimeTexts.INSTANCE, 1: the class deleted (2026-12-03, the one-edition program's L7, census C10 and C11, the user's "Okay let's do it": a list's text is Pure's [a, b] in every edition, and a written DateTime's legend-pure's where legend-pure's and legend-engine's editions write dateTimeTextAsPure and formatAsPure -- the two-form kinds ListTexts and DateTimeTexts deleted with their forms and the lowering's Styled; a down move))
            // (edge.PureText -> edge.EdgeLoweringForms.INSTANCE, 1: the class deleted (2026-12-03, the one-edition program's L7, census C12d, the user's "Connection - okay": the two-form kind lowering.LoweringForms deleted with its last form; an object reference's connection is the door's connection data, PlanStyle#objectReferenceConnection, L6's kind); a down move)
            // (edge.PureText -> database.PlanStyle.objectReferenceConnection, 2: build 4 of the one-edition program, 2026-12-04: planner.Edition, LiteEdition, edge.PureEdition and EngineEdition deleted with PlanStyle.twoForm and PlanEnv's edition check -- the edition the type-checker's alone, the style a record of connection data; a down move)
            // (edge.PureText -> edge.EngineEdition.DOOR, 2: build 4 of the one-edition program, 2026-12-04: planner.Edition, LiteEdition, edge.PureEdition and EngineEdition deleted with PlanStyle.twoForm and PlanEnv's edition check -- the edition the type-checker's alone, the style a record of connection data; a down move)
            // (edge.PureText -> edge.EngineEdition.PCT, 1: gone 2026-12-03, L5, census C16b -- the PCT style deleted)
            // (edge.PureText -> edge.PureEdition.DOOR, 1: build 4 of the one-edition program, 2026-12-04: planner.Edition, LiteEdition, edge.PureEdition and EngineEdition deleted with PlanStyle.twoForm and PlanEnv's edition check -- the edition the type-checker's alone, the style a record of connection data; a down move)
            // (edge.PureText -> edge.PureListTexts.INSTANCE, 1: the class deleted (2026-12-03, the one-edition program's L7, census C10 and C11, the user's "Okay let's do it": a list's text is Pure's [a, b] in every edition, and a written DateTime's legend-pure's where legend-pure's and legend-engine's editions write dateTimeTextAsPure and formatAsPure -- the two-form kinds ListTexts and DateTimeTexts deleted with their forms and the lowering's Styled; a down move))
            // (edge.TestDataRoutes -> testdatagen.LitePrinting.INSTANCE and the five TestDataPlanner$Printing members, 1
            // each: gone 2026-12-03, the one-edition program's L7, census C13 (i) -- the routes' printing is the
            // generator's own, LitePrinting, its timestamps a fact of the code's edition on the generator's node; and
            // TestDataPlanner.Printing itself left the style's kinds the same day, C13 (ii), the user's "Test data -
            // okay": the routes lay out the tables and rows the generator's plan states, so LitePrinting is no carrier)
            // the planner
            // (planner.BodyPlanner -> database.PlanStyle.graphKeyDate and graphKeyString, 1 each: the style's graph keys deleted 2026-12-03, the one-edition program's L7, census C06, the user's rulings of that day: a key with arguments is the property call as Pure writes it on every door, and legend-engine's presenter re-spells it, edge.Presenter#engineKeys; a down move)
            // (planner.BodyPlanner -> database.PlanStyle.facet and -> planner.UpstreamPlans.ddlText, 2 each;
            // planner.PlanAllocations -> database.PlanStyle.facet and -> planner.UpstreamPlans.planRows, 1 each; and
            // planner.PlanTextRoutines -> database.PlanStyle.facet and -> planner.UpstreamPlans.routineText, 1 each: gone
            // 2026-12-03, the one-edition program's L7, census C07a and C07b, the user's "Yes to the first two" -- the planner hands each statement to the step a program installed, in one
            // place, below: 10 reads by THIS ledger's measure to 1. Corrected 2026-12-03 after the independent audit of batch A: by
            // the one-seam guard's measure, which also counts that one place's callers and the test runner's input, the
            // plan-text decision went from 15 call sites to 14 (planner.UpstreamPlans 15; planner.AfterInlining 6,
            // testplan.UpstreamPlans 7, NativeDispatch.Routine 1: OneSeamLedgerTest, measured on the base and on batch A) --
            // moved, not consolidated)
            // (planner.BodyPlanner -> platform.Feature.CORRECT_SQL_SUBSTRING_INDEXING, 1: the resolver hands the settle the flags whole (2026-12-03, the one-edition program's L4, census C16c and C25: the flags settled by the planner, OfTheDatabase; a down move))
            // the one place the program's flags are read refuses one nothing consumes, by name (2026-12-03, the one-edition
            // program's L4, census C16c and C25, under item 22 (3) of the plan of record: a flag is a fact of the program,
            // never who is asking; it replaces the reads above and below, FeatureRules' four, the Lowerer's and the
            // door's writtenFlagsRead -- a net shrink)
            Map.entry("planner.BodyPlanner -> platform.Feature.answered", 1),
            // PlanStyle, COUNTED UNTIL DELETED (2026-12-06, B1a of the one-edition program): the relabel of these rows as
            // connection data dropped by the user's ruling, "agree on b - lets delete the code and remove that  from going
            // through all the pipleine at all!" -- PlanStyle is deleted by its own build; until then its reads count here
            Map.entry("Compiler -> database.PlanStyle.PRODUCT", 2),   // 1 -> 2 (2026-12-03, the one-edition program's L7, census C12d, the user's "Connection - okay": the two-form kind lowering.LoweringForms deleted with its last form; an object reference's connection is the door's connection data, PlanStyle#objectReferenceConnection, L6's kind)
            Map.entry("Compiler -> database.PlanStyle.objectReferenceConnection", 1),   // + (2026-12-03, the one-edition program's L7, census C12d, the user's "Connection - okay": the two-form kind lowering.LoweringForms deleted with its last form; an object reference's connection is the door's connection data, PlanStyle#objectReferenceConnection, L6's kind)
            Map.entry("Compiler -> database.PlanStyle.dialect", 1),
            Map.entry("TypedQuery -> database.PlanStyle.PRODUCT", 3),
            Map.entry("edge.PureText -> database.PlanStyle.dialect", 1),   // 2 -> 1 (build 4 of the one-edition program, 2026-12-04: planner.Edition, LiteEdition, edge.PureEdition and EngineEdition deleted with PlanStyle.twoForm and PlanEnv's edition check -- the edition the type-checker's alone, the style a record of connection data; a down move)
            Map.entry("edge.PureText -> database.PlanStyle.<init>", 1),
            Map.entry("planner.OutputPlan -> database.PlanStyle.PRODUCT", 1),
            Map.entry("planner.PlanAllocations -> database.PlanStyle.dialect", 1),
            Map.entry("planner.PlanEnv -> database.PlanStyle.dialect", 1),
            Map.entry("planner.PlanEnv -> database.PlanStyle.objectReferenceConnection", 1),   // + (2026-12-03, the one-edition program's L7, census C12d, the user's "Connection - okay": the two-form kind lowering.LoweringForms deleted with its last form; an object reference's connection is the door's connection data, PlanStyle#objectReferenceConnection, L6's kind)
            Map.entry("planner.PlanMaker -> database.PlanStyle.PRODUCT", 3),
            Map.entry("planner.PlanMaker -> database.PlanStyle.dialect", 1),
            Map.entry("planner.ProductStatements -> database.PlanStyle.PRODUCT", 1),
            Map.entry("planner.SystemCatalog -> database.PlanStyle.dialect", 1),
            Map.entry("planner.SystemRoutes -> database.PlanStyle.dialect", 1),
            // COUNTED, not grown (B1a of the one-edition program, 2026-12-06, the orchestrator's brief of that day): the
            // edition package's calls from after the type-checker, uncounted until OutsideAStoreQuery and OfTheDatabase
            // were carriers -- the theme-E spike's 7 (docs/records/spike-theme-e-2026-12-06/SPIKE.md). B1b moves them
            // into the type-checker and takes these rows to zero
            // THE PLACEMENT PASS (the placement-pass build, 2026-12-07, on the venue spike): 6 calls -> 2. Gone, the five
            // that decided a call by where it runs as they found it (UserCallInliner -> OutsideAStoreQuery.node, 2;
            // ClassSources -> OutsideAStoreQuery.all and .node, 1 each; StoreResolver -> OutsideAStoreQuery.all, 1;
            // BodyPlanner -> OfTheDatabase.settle, 1): each place now only marks the call (compiler.spec.Placing), and
            // the one pass after store resolution decides every mark, by the function's id, the statement's database
            // and the program's flags, never the code's edition. Come, the pass's one call, the ruled place. Kept, the
            // one early refusal, decided before store resolution: placedAlike (a computed function value the planner
            // cannot place apart from its code is refused unless its code means the same wherever it runs)
            Map.entry("compiler.spec.UserCallInliner -> compiler.spec.edition.OutsideAStoreQuery.placedAlike", 1),
            Map.entry("resolver.StoreResolver -> compiler.spec.edition.EditionPass.settle", 1),
            // THE RULED PLACE'S OWN READS (the audit of the placement-pass build, 2026-12-07, SHOULD-FIX 6): the one pass
            // and the two classes it decides a call through, counted since that audit -- inside the edition's package,
            // whose exemption hid them. Reclassified 8 rows, added none: each was there on the build's code, uncounted
            // (the flags' two and Feature.answered are the statement's execution flags, read by the pass as the planner
            // hands them; the cross-type read is the one NoEditionAfterTheTypeCheckerTest finds one call away)
            Map.entry("compiler.spec.edition.EditionPass -> platform.Feature.answered", 1),
            Map.entry("compiler.spec.edition.OfTheDatabase -> compiler.spec.edition.EditionRules.installedRows", 1),
            Map.entry("compiler.spec.edition.OfTheDatabase -> platform.Feature.CORRECT_SQL_SUBSTRING_INDEXING", 1),
            Map.entry("compiler.spec.edition.OfTheDatabase -> platform.Feature.LEGACY_SQL_NULL_UNSAFE_EQUALS", 1),
            Map.entry("compiler.spec.edition.OutsideAStoreQuery -> compiler.spec.edition.EditionRules.CAST", 1),
            // (OutsideAStoreQuery -> CrossTypeRule.inBody and -> EditionRules.puresCrossTypes, 1 each: gone 2026-12-07, the
            // placement-pass build's option 2, the user's "Okay" -- a door's comparison outside a store query is lite's own,
            // by lite's rule, EqualityClasses.neverEqual, no edition read; 8 -> 6, deleted 2)
            Map.entry("compiler.spec.edition.OutsideAStoreQuery -> compiler.spec.edition.EditionRules.puresOwn", 2),
            // (planner.FramePlanner -> lowering.ProductLoweringForms.envelopeRefused, 2: the refusal is the frame
            // planner's own, FramePlanner.envelopeRefused (2026-12-03, the one-edition program's L7, census C12d, the user's "Connection - okay": the two-form kind lowering.LoweringForms deleted with its last form; an object reference's connection is the door's connection data, PlanStyle#objectReferenceConnection, L6's kind); a down move)
            // (planner.Placement -> planner.Edition.programsRunInTheStore, 1: gone 2026-12-03, L5, census C16b -- every
            // program placed by its shape; legend-engine's PCT door writes the store query, ->from(runtime))
            // (planner.PlanAllocations -> database.PlanStyle.twoForm: 2 -> 1 (2026-12-03, C14: ActivityTexts deleted), gone
            // 2026-12-03, L7, census C15: RoutedQueries deleted, the routed set a product fact)
            // (planner.PlanAllocations -> planner.ActivityTexts.activitySql: gone 2026-12-03, L7, census C14 -- every
            // door's activity reports lite's own SQL)
            // (planner.PlanAllocations -> planner.RoutedQueries.routingActivity: gone 2026-12-03, L7, census C15 -- the
            // set an aggregation-aware query was routed to is a product fact, legend-engine's door prints its text)
            // (planner.PlanEnv -> database.PlanStyle.twoForm, 1: build 4 of the one-edition program, 2026-12-04: planner.Edition, LiteEdition, edge.PureEdition and EngineEdition deleted with PlanStyle.twoForm and PlanEnv's edition check -- the edition the type-checker's alone, the style a record of connection data; a down move)
            // (planner.PlanEnv -> lowering.ProductListTexts.INSTANCE, 1: the class deleted (2026-12-03, the one-edition program's L7, census C10 and C11, the user's "Okay let's do it": a list's text is Pure's [a, b] in every edition, and a written DateTime's legend-pure's where legend-pure's and legend-engine's editions write dateTimeTextAsPure and formatAsPure -- the two-form kinds ListTexts and DateTimeTexts deleted with their forms and the lowering's Styled; a down move))
            // (planner.PlanEnv -> lowering.ProductLoweringForms.INSTANCE, 1: the class deleted (2026-12-03, the one-edition program's L7, census C12d, the user's "Connection - okay": the two-form kind lowering.LoweringForms deleted with its last form; an object reference's connection is the door's connection data, PlanStyle#objectReferenceConnection, L6's kind); a down move)
            // (planner.PlanEnv -> planner.Edition.typedIn, 1: build 4 of the one-edition program, 2026-12-04: planner.Edition, LiteEdition, edge.PureEdition and EngineEdition deleted with PlanStyle.twoForm and PlanEnv's edition check -- the edition the type-checker's alone, the style a record of connection data; a down move)
            // + 2026-12-01 (E-2, the independent review's should-fix): the typed query's edition, read by the same
            // check against the style's (PlanEnv.refuseAnothersEdition), counted since SpecCompiler.edition is a
            // carrier member; it goes with the check, E-9
            // (planner.PlanEnv -> compiler.spec.SpecCompiler.edition, 1: build 4 of the one-edition program, 2026-12-04: planner.Edition, LiteEdition, edge.PureEdition and EngineEdition deleted with PlanStyle.twoForm and PlanEnv's edition check -- the edition the type-checker's alone, the style a record of connection data; a down move)
            // (planner.PlanEnv -> planner.LiteEdition.INSTANCE, 1: build 4 of the one-edition program, 2026-12-04: planner.Edition, LiteEdition, edge.PureEdition and EngineEdition deleted with PlanStyle.twoForm and PlanEnv's edition check -- the edition the type-checker's alone, the style a record of connection data; a down move)
            // (planner.StepAfterInlining -> planner.AfterInlining.statement, 1, the one place the planner handed a
            // statement to the step after inlining a program installed (C07): gone 2026-12-04, build 3 of the one-edition
            // program's commit Z, the step deleted whole -- the toDDL text answered at the compatibility door's input,
            // compat.UpstreamDdlTexts, and every plan-text function refused by name on every door; a down move)
            // (planner.ProductStatements -> planner.Edition.writtenFlagsRead, 2: deleted, every door reads the written flags (2026-12-03, the one-edition program's L4, census C16c and C25: the flags settled by the planner, OfTheDatabase; a down move))
            // lite's model check names the edition it admits a model in, where the compiler named it for a caller's words
            // until 2026-12-03 (the one-edition program's L7, census C38: a door words the errors it is handed)
            Map.entry("server.LiteV1Planning -> compiler.spec.edition.Edition.LITE", 1),
            // the lowering
            // (lowering.FeatureRules -> platform.Feature.*, 4: the class deleted (2026-12-03, the one-edition program's L4, census C16c and C25: the flags settled by the planner, OfTheDatabase; a down move))
            // (lowering.Lowerer -> lowering.LoweringForms.existsJoin and .whereZones, 1 each: deleted 2026-12-02, the one-edition program's L2, census C12e/C12f: every door writes the EXISTS as lowered and appends its conjuncts (S367 amended by the user's word); a down move)
            // (lowering.Lowerer -> lowering.LoweringForms.executeValues, 2: gone 2026-12-03 with the form, the one-edition program's L7, census C12c, the user's "One object - okay" -- a shrink: legend-engine's JsonBuilder fold is printed in Java at its door, compat.PrintedSides)
            // (lowering.Lowerer -> lowering.LoweringForms.objectReferenceConnection, 1: the Lowerer writes the connection
            // its planner hands it, withObjectReferenceConnection (2026-12-03, the one-edition program's L7, census C12d, the user's "Connection - okay": the two-form kind lowering.LoweringForms deleted with its last form; an object reference's connection is the door's connection data, PlanStyle#objectReferenceConnection, L6's kind); a down move)
            // (lowering.Lowerer -> platform.Feature.LEGACY_SQL_NULL_UNSAFE_EQUALS, 1: no flag reaches the lowering (2026-12-03, the one-edition program's L4, census C16c and C25: the flags settled by the planner, OfTheDatabase; a down move))
            // (lowering.ProductRelationText, lowering.PureTexts and lowering.Scalars -> lowering.DateTimeTexts.dateTimeText,
            // 1, 2 and 1; lowering.Scalars -> lowering.ListTexts.anyList, 1; lowering.Styled ->
            // lowering.ProductListTexts.INSTANCE, 1: the kinds and the class deleted (2026-12-03, the one-edition program's L7, census C10 and C11, the user's "Okay let's do it": a list's text is Pure's [a, b] in every edition, and a written DateTime's legend-pure's where legend-pure's and legend-engine's editions write dateTimeTextAsPure and formatAsPure -- the two-form kinds ListTexts and DateTimeTexts deleted with their forms and the lowering's Styled; a down move))
            // (lowering.Styled -> lowering.ProductLoweringForms.INSTANCE, 1: the class deleted (2026-12-03, the one-edition program's L7, census C12d, the user's "Connection - okay": the two-form kind lowering.LoweringForms deleted with its last form; an object reference's connection is the door's connection data, PlanStyle#objectReferenceConnection, L6's kind); a down move)
            // (lowering.TaggedLists -> lowering.ListTexts.mixedList, 1: the kind deleted (2026-12-03, the one-edition program's L7, census C10 and C11, the user's "Okay let's do it": a list's text is Pure's [a, b] in every edition, and a written DateTime's legend-pure's where legend-pure's and legend-engine's editions write dateTimeTextAsPure and formatAsPure -- the two-form kinds ListTexts and DateTimeTexts deleted with their forms and the lowering's Styled; a down move))
            // the dialects
            // L1 (2026-12-02, the one-edition program's finish line): the census's other mechanisms counted -- the
            // rules the edition's table names (C18, NamedRule: its switch reads an ordinal per arm), the outside-any-store
            // stamp (C19), the writer hooks only the edge's writers use (C35), the harness's raw-SQL hook (C04): 66
            // kinds, 91 call sites
            // (edge.EngineAnswers, edge.PrintedRelations, exec.PlanRunner, exec.ProgramRunner and result.Output ->
            // result.ResultSink.execution and .planned, 10 call sites: the two hooks deleted 2026-12-03, L7, census C35,
            // the user's "Yes on run id" -- the run's id a fact of every answer, told once where its writer is made; a
            // down move)
            // (setup.CsvSeed -> sql.dialect.SqlDialect.raw, 1: gone 2026-12-05, the setup-SQL build, the raw arm deleted; a
            // down move)
            // the compiler's classes outside the edition's package (L1's review, M2, 2026-12-02): the typer's own reads
            // (SpecCompiler, Typer and the checkers: the design moves them into compiler.spec.edition) and the inliner's
            // (UserCallInliner, step G-half, after the type-checker: to leave); 23 kinds, 34 call sites (25 and 36 since L7's
            // C13 (i) and C05, 2026-12-03)
            Map.entry("compiler.spec.CastChecker -> compiler.spec.edition.EditionRules.castIsItsOwnFunction", 1),
            // 2026-12-03, L7 (the user's rulings that day, "4 (i) okay" and "7 okay": two edition rows the type-checker
            // reads): the test-data generator's timestamp cut (C13 (i)) and an activity's comment words (C05)
            // (generatedTimestampsToTheSecond, a boolean: its format since the one-edition program's audit, 2026-12-03)
            Map.entry("compiler.spec.GenerateTestDataChecker -> compiler.spec.edition.EditionRules.generatedTimestampText", 1),
            // (compiler.spec.SpecCompiler -> compiler.spec.CrossTypeRule.AS_WRITTEN, 1: DELETED 2026-12-06, B1a of the
            // one-edition program -- SpecCompiler.unchecked, a reading with no edition's rule, deleted)
            Map.entry("compiler.spec.SpecCompiler -> compiler.spec.edition.Edition.LITE", 2),
            Map.entry("compiler.spec.SpecCompiler -> compiler.spec.edition.EditionRules.comparisonFunction", 1),
            Map.entry("compiler.spec.SpecCompiler -> compiler.spec.edition.EditionRules.crossTypes", 1),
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
            Map.entry("compiler.spec.Typer -> compiler.spec.edition.EditionRules.traceWords", 1),
            Map.entry("compiler.spec.Typer -> compiler.spec.edition.EditionRules.typedFunction", 1),
            Map.entry("compiler.spec.typed.ContextReading -> platform.Feature.valueOf", 1));

    /** THE ONE PLACEMENT PASS after store resolution and the two classes it decides a call through: inside the
     *  edition's package, yet after the type-checker, so their reads of a carrier outside the three are counted, the
     *  ruled place's own (the audit of the placement-pass build, 2026-12-07: the package's exemption hid them). Their
     *  calls of one another are the pass itself, not counted. */
    static final Set<String> THE_PASS = Set.of("com.legend.compiler.spec.edition.EditionPass",
            "com.legend.compiler.spec.edition.OutsideAStoreQuery", "com.legend.compiler.spec.edition.OfTheDatabase");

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
            boolean thePass = THE_PASS.contains(reader);
            if (!thePass && (reader.startsWith("com.legend.compiler.spec.edition.") || carriers.contains(reader))) {
                continue;
            }
            for (JavaAccess<?> access : c.getAccessesFromSelf()) {
                JavaClass owner = access.getTargetOwner();
                if (top(owner.getName()).equals(reader) || thePass && THE_PASS.contains(top(owner.getName()))
                        || !carries(owner, carriers) && !carriesMember(owner, access.getName(), members)) {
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

    /** The ledger sees a planted reader: a planning class asking the code's edition a question. (build 4 of the one-edition program, 2026-12-04: until then the
     *  planner's edition, planner.Edition.typedIn, deleted.) */
    @Test
    void theLedgerSeesAPlantedReader() {
        Map<String, Integer> planted = reads(
                new ClassFileImporter().importClasses(com.legend.planner.PlantedEditionReader.class), carriers(),
                carrierMembers());
        assertTrue(planted.containsKey("planner.PlantedEditionReader -> compiler.spec.edition.Edition.ENGINE"),
                "the ledger did not see the planted reader: " + planted);
    }
}
