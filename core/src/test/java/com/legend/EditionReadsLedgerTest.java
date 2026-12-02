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
            "com.legend.platform.Feature");

    /** Members that hand out a carrier's value from a class that is no carrier itself: the spec compiler's edition
     *  (the one-edition program's E-2, 2026-12-01; the independent review's should-fix of that day: a read of it after
     *  the type-checker, the planner's check of the style's edition, went uncounted). "owner.member". */
    private static final Set<String> CARRIER_MEMBERS = Set.of("com.legend.compiler.spec.SpecCompiler.edition");

    /** Every carrier: the named ones, and each facet and two-form kind the style hands out. */
    static Set<String> carriers() {
        Set<String> all = new LinkedHashSet<>(NAMED_CARRIERS);
        com.legend.edge.PlanStyleFacets.KINDS.forEach(k -> all.add(k.getName()));
        com.legend.edge.PlanStyleFacets.TWO_FORMS.forEach(k -> all.add(k.getName()));
        return all;
    }

    /** "reader -> Carrier.member" -> its call sites, measured 2026-12-01 on {@code main} at {@code ffe5acf73}: 107
     *  kinds of read, 150 call sites. 150 -> 139, E-2 (2026-12-01, the one value): gone, the doors' comparison settings
     *  (EngineComparisons.RULE and PureComparisons.RULE, read 4 times; CrossTypeRule's Comparing, 2; the planner's
     *  Edition.setting and CrossTypeRule.comparing, 2; the compiler's LiteCrossTypeRule.INSTANCE and AS_WRITTEN, 5), and
     *  the 11 calls of the door's helpers (EngineComparisons.query and asTheDatabases), counted while those classes were
     *  settings themselves; come, a door naming its code's edition (Edition.LITE, PURE or ENGINE, 12) and the planner's
     *  check of the style's edition (Edition.typedIn, 1). 101 kinds. */
    private static final Map<String, Integer> CORE_READS = Map.ofEntries(
            // the doors at the core's front: the compiler's entries and the typed query
            Map.entry("Compiler -> compiler.spec.edition.Edition.LITE", 4),
            Map.entry("Compiler -> database.PlanStyle.PRODUCT", 1),
            Map.entry("Compiler -> database.PlanStyle.dialect", 1),
            Map.entry("TypedQuery -> database.PlanStyle.PRODUCT", 3),
            // the edge: the styles, the doors' editions, legend-engine's feature flags
            Map.entry("edge.EdgePureOnlyTexts -> lowering.DateTimeTexts.dateTimeText", 2),
            Map.entry("edge.EngineComparisons -> compiler.spec.edition.Edition.ENGINE", 3),
            // THE ONE-EDITION PROOF (2026-12-02, not for landing; the user rules before any of it lands): the editions'
            // rows the edge contributes (P3), each naming its edition and its comparison setting; the corrected-substring
            // flag read where legend-engine's substring is settled for the statement's database (P2: BodyPlanner, the
            // refusal's name) and by the plain function's rule (FeatureRules); the H2 settings left the style (P8)
            Map.entry("edge.EngineEditionRows -> compiler.spec.CrossTypeRule.AS_WRITTEN", 1),
            Map.entry("edge.EngineEditionRows -> compiler.spec.edition.Edition.ENGINE", 1),
            Map.entry("edge.PureEditionRows -> compiler.spec.edition.Edition.PURE", 1),
            Map.entry("edge.PureEditionRows -> edge.PureCrossTypes.RULE", 1),
            Map.entry("planner.BodyPlanner -> platform.Feature.CORRECT_SQL_SUBSTRING_INDEXING", 1),
            // P10 (2026-12-02, the proof): the four placement switches deleted -- where code runs is worked out for every
            // program (planner.Placement), which asks the door one fact of its input; the mark, for the rest of the
            // door's table, is asked where the walks are made
            Map.entry("planner.BodyPlanner -> planner.Edition.marksOutsideStore", 1),
            Map.entry("planner.FramePlanner -> planner.Edition.marksOutsideStore", 2),
            Map.entry("planner.ProductStatements -> planner.Edition.marksOutsideStore", 2),
            Map.entry("planner.Placement -> planner.Edition.programsRunInTheStore", 1),
            Map.entry("edge.EnginePlans -> platform.Feature.PUSH_DOWN_ENUM_TRANSFORM", 3),
            Map.entry("edge.EngineTable -> compiler.spec.edition.Edition.ENGINE", 1),
            Map.entry("edge.EngineTable -> platform.Feature.CORRECT_SQL_SUBSTRING_INDEXING", 2),
            Map.entry("edge.ModelInput -> compiler.spec.edition.Edition.ENGINE", 2),
            Map.entry("edge.PureComparisons -> compiler.spec.edition.Edition.PURE", 1),
            Map.entry("edge.PureTable -> compiler.spec.edition.Edition.PURE", 1),
            Map.entry("edge.PureText -> database.PlanStyle.answers", 1),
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
            Map.entry("planner.BodyPlanner -> planner.UpstreamPlans.ddlText", 2),
            Map.entry("planner.FramePlanner -> lowering.ProductLoweringForms.envelopeRefused", 2),
            Map.entry("planner.OutputPlan -> database.PlanStyle.PRODUCT", 1),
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
            // (lowering.Lowerer -> lowering.LoweringForms.executeValues, 2: gone 2026-12-02 with the form, the executeValues
            // spike -- a shrink: legend-engine's JsonBuilder fold is printed in Java at the edge, compat.PrintedSides)
            Map.entry("lowering.Lowerer -> lowering.LoweringForms.existsJoin", 1),
            Map.entry("lowering.Lowerer -> lowering.LoweringForms.objectReferenceConnection", 1),
            Map.entry("lowering.Lowerer -> lowering.LoweringForms.whereZones", 1),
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
            Map.entry("lowering.TaggedLists -> lowering.ListTexts.mixedList", 1));
            // (the dialects: H2's settings, no style's kind since the one-edition proof's P8, 2026-12-02)

    /** The ledger this run holds the measure to: the core's rows here, the system's in its subclass. */
    protected Map<String, Integer> ledger() {
        return CORE_READS;
    }

    /** {@code classes}' reads of a carrier, outside the type-checker and outside the carrier's own class. */
    static Map<String, Integer> reads(JavaClasses classes, Set<String> carriers) {
        Map<String, Integer> counted = new TreeMap<>();
        for (JavaClass c : classes) {
            String reader = top(c.getName());
            if (reader.startsWith("com.legend.compiler.") || carriers.contains(reader)) {
                continue;
            }
            for (JavaAccess<?> access : c.getAccessesFromSelf()) {
                JavaClass owner = access.getTargetOwner();
                if (top(owner.getName()).equals(reader) || !carries(owner, carriers)
                        && !CARRIER_MEMBERS.contains(owner.getName() + "." + access.getName())) {
                    continue;
                }
                counted.merge(shortName(reader) + " -> " + shortName(owner.getName()) + "." + access.getName(), 1,
                        Integer::sum);
            }
        }
        return counted;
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
        Map<String, Integer> measured = reads(ArchitectureTest.coreAndTheHostsDoors(), carriers());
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
                new ClassFileImporter().importClasses(com.legend.planner.PlantedEditionReader.class), carriers());
        assertTrue(planted.containsKey("planner.PlantedEditionReader -> planner.Edition.marksOutsideStore"),
                "the ledger did not see the planted reader: " + planted);
    }
}
