// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.tngtech.archunit.core.domain.Dependency;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaCodeUnit;
import com.tngtech.archunit.core.domain.JavaMember;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE ONE-EDITION FINISH LINE (the one-edition program's L1, 2026-12-02; the plan of record,
 * docs/records/edition-homework/one-edition-PLAN-2026-12-02.md, sections 0, 1 and 4; the user, that day: "make sure
 * it's clear that we want to consolidate and delete all other mechanisms and that has to be a proved goal/outcome - not
 * good enough to build get another mechanism - everything else must be consolidated and deleted").
 *
 * <p>Every mechanism the code census found that switches on who is asking
 * (docs/records/edition-homework/one-edition-code-census-2026-12-02.md, its rows C01 to C44) is a row here: an ANCHOR in
 * the code (a class, a member, or a member with a parameter of a named type) that exists exactly while the mechanism
 * does, and its FATE (where the plan sends it). A row is pinned live or gone, and the measure must equal the pin:
 * <ul>
 *   <li>a mechanism that leaves flips its row to gone in the change that removes it, with the date and the step;</li>
 *   <li>a gone anchor that comes back fails: a deleted mechanism stays deleted;</li>
 *   <li>the rows still to leave (live, and a fate other than {@link Fate#KEEP} or {@link Fate#HARNESS_HOOK}) are
 *       counted and pinned, shrink-only. The finish line is that count at zero.</li>
 * </ul>
 * Around the rows, what L1 closes, and its limits (the independent review of L1, 2026-12-02): {@code EditionReadsLedgerTest}
 * counts every read, after the type-checker, of every carrier the census named; {@link #everyHookImplementationIsPinned}
 * closes the implementations of every hook the census named -- classes, anonymous classes and lambdas or method
 * references -- in the jars imported; {@code DoorInputsRegistryTest} closes the door's inputs and their values; the
 * system twin pins the harness's properties. These are keyed on the types the census named: a NEW type carrying a
 * door's choice (a new enum or boolean handed to the planner, a new flag on a typed node) is seen by none of them, nor
 * is harness code outside the imported jars (PCT's and the corpus's tests) but for its properties; those stay the
 * review's, as AGENTS.md's conventions are. One more of the design's structural rules is held here:
 * {@link #noPlanHoldsTheEdition}. The count still to leave is the finish line's proxy: section 1's decision points,
 * doors and lines are measured again by the census, from the code, in each step's report and at L10. Measured over the jars {@link ArchitectureTest#coreAndTheHostsDoors()} imports (the
 * core's and its edge's in {@code //core:guardrails_edge}); {@code SystemOneEditionFinishLineTest}, in compatibility's
 * guard target, adds the test runner's and compatibility's rows. A pin moves only with a dated note naming its step
 * (AGENTS.md, "Guard files are load-bearing"): down with the change that removes a mechanism, up never but on the
 * user's word.
 */
@Tag("guardrail")
class OneEditionFinishLineTest {

    /** Where the plan sends a mechanism (the census's "Fate" column). */
    enum Fate {
        /** Deleted outright. */
        DELETED,
        /** Meaning: an ordinary core function the type-checker writes for an edition (L4). */
        EDITION_ROW,
        /** Format: the door's presenter, at the edge (L7). */
        PRESENTER,
        /** A fact the planner works out from the program's shape or the statement's database (L5). */
        PLANNER,
        /** The connection's data, not a style (L6). */
        CONNECTION_DATA,
        /** The door's input, read where the request comes in and nowhere after (moved out of the core's planning). */
        DOOR_INPUT,
        /** A hook of the test harness, behind its one setting naming the door (L8): it stays, its link to the style
         *  goes (counted by {@code EditionReadsLedgerTest}). */
        HARNESS_HOOK,
        /** Kept where it is: the edition, the comparison rule, the door's own readers, the judge. */
        KEEP;

        boolean leaves() {
            return this != HARNESS_HOOK && this != KEEP;
        }
    }

    /** A census row: its id, its anchor ("class", "class#member" or "class#member(parameterType)"), its fate, and
     *  whether it is pinned live. */
    record Row(String id, String anchor, Fate fate, boolean live) {
    }

    static Row live(String id, String anchor, Fate fate) {
        return new Row(id, anchor, fate, true);
    }

    /** The core's and its edge's rows, measured 2026-12-02 on claude/jolly-dirac-z7trsb ({@code main} at f9d7c7c53 with
     *  the one-edition program's E-1 and E-2): every anchor present. */
    private static final List<Row> CORE_ROWS = List.of(
            // CLOSED 2026-12-06 (the PlanStyle build, the orchestrator's ruling on its independent audit, item 3): AGENTS.md's
            // one-seam goal says "Connection data (which database, its settings) is data the dialect reads, not a hook",
            // and the user ruled "yes put settings on the connection" -- the style is deleted, a connection carries its
            // data, and a door's overlay is applied inside its admit (edge.EngineComparisons, edge.PureComparisons), the door-input seam
            new Row("C01 the door's plan style", "com.legend.database.PlanStyle", Fate.DELETED, false),
            // gone 2026-12-02, L4 (defect F05, the user's ruling "for sqlite try to be consistent with other dbs"): a
            // Decimal's arithmetic on SQLite is refused by name at every door and in every edition, the product's
            // dialect's own refusal; the edge's subclass that wrote it as REAL arithmetic is deleted
            new Row("C02 SQLite's Decimal arithmetic", "com.legend.sql.dialect.SQLite#refusesDecimalArithmetic",
                    Fate.EDITION_ROW, false),
            // gone 2026-12-03, L6: a database's settings are its connection's data, a list H2 is made with (the
            // product's H2.PRODUCT_SETTINGS, legend-engine's the data its door's H2 is made with, edge.PureText.dialect);
            // the two-form kind and its two forms are deleted
            new Row("C03 H2's session settings", "com.legend.sql.dialect.DatabaseSettingsForm", Fate.CONNECTION_DATA,
                    false),
            // gone 2026-12-05, the setup-SQL build (the spike audit's verdict, design B, piece 3 of the one-edition
            // close-out): the raw arm and the harness's DuckDB and Postgres that overrode it are deleted; a test's text written
            // for H2 is read into the product's tree by the test planner and written by each dialect (testplan.ForeignSql)
            new Row("C04 raw SQL's translation in the harness's dialects", "com.legend.sql.dialect.SqlDialect#raw",
                    Fate.DELETED, false),
            // gone 2026-12-03, L7 (the user: "7 okay", an edition row): an activity's comment in legend-engine's words is
            // its edition's, written by the type-checker around the read (compiler.spec.edition.TraceComments)
            new Row("C05 the trace cell's text", "com.legend.database.PlanStyle#traceCell", Fate.DELETED, false),
            // gone 2026-12-03, L7 (the user's rulings of that day, "For graph I'm fine with presentation rewrite", then
            // "Okay let's do it"): a key with arguments is the property call as Pure writes it on every door
            // (resolver.GraphEmission#callKey), and legend-engine's presenter re-spells it (edge.Presenter#engineKeys)
            new Row("C06 a graph fetch's key text", "com.legend.database.PlanStyle#graphKeyDate", Fate.PRESENTER, false),
            // C07 in its census's two halves (the review of L1): the admission is the query doors' input, the values the
            // test door's presenter; one anchor, the facet kind both go through
            // gone 2026-12-03, L7 (the user's ruling that day, plan of record item 35, "Yes to the first two"): the
            // style's facet is deleted -- the plan texts are answered on the body after inlining through one neutral
            // core step (planner.AfterInlining) that only the doors that run legend-engine's and legend-pure's own tests
            // install (testplan.UpstreamPlans, which compat.HarnessDoor and legend-engine's project door hand in); every
            // other door refuses them by name (register S427)
            new Row("C07a admitting legend-engine's plan-text functions", "com.legend.planner.UpstreamPlans",
                    Fate.DOOR_INPUT, false),
            new Row("C07b those functions' values", "com.legend.planner.UpstreamPlans", Fate.PRESENTER, false),
            // what took the facet's place is NOT gone, and this census says so (the independent audit of batch A,
            // 2026-12-03: the two rows above read "gone" because their anchor class was deleted, while the mechanism lived
            // on under another name with no row): the planner's one step after inlining, a kept place since the user's
            // ruling of 2026-12-03 ("yes to both": the step after inlining is the fifth place of the one-seam goal's
            // table, AGENTS.md). Kept, so no row to go; what is left of it is its call count, 14 calls today where the
            // goal is one, which OneSeamLedgerTest holds (planner.AfterInlining, testplan.UpstreamPlans;
            // NativeDispatch.Routine until 2026-12-04, deleted by the one-edition program's build 3)
            // gone 2026-12-04, build 3 of the one-edition program, its commit Z (the orchestrator's item 2, under the
            // user's ruling that day, "Okay we can delete the second PlanGen"): the step's last answer, a deprecated
            // toDDL generator's text, is answered at the compatibility door's input (compat.UpstreamDdlTexts, in the
            // harness's and legend-engine's project door's admission); every plan-text function is refused by name on
            // every door (planner.StepAfterInlining, the refusal alone; register S427). AGENTS.md's one-seam table
            // still names this place: the sentences it makes false are listed in Z's report, the table the user's
            new Row("C07 the step after inlining (the fifth place)", "com.legend.planner.AfterInlining", Fate.DOOR_INPUT,
                    false),
            // gone 2026-12-02, L4: the facet deleted -- lite refuses legend-pure's texts by name at the type-checker
            // (compiler.spec.edition.PureOnlyTexts, item 22 (7)); legend-pure's and legend-engine's editions write them
            // through the core's lowering.PureTexts
            new Row("C08 legend-pure-only texts", "com.legend.lowering.PureOnlyTexts", Fate.EDITION_ROW, false),
            // gone 2026-12-03, L7 (the user's ruling that day, "Okay let's do it", to Pure's [a, b] for every list in
            // every edition): a list's text is one, the lowering's own (Scalars.bracketed); the two-form kind, its
            // product form and its edge form are deleted (register S316 amended)
            new Row("C10 a list's text in SQL", "com.legend.lowering.ListTexts", Fate.DELETED, false),
            // gone 2026-12-03, L7 (the same ruling): a written DateTime's text as legend-pure prints it is a function
            // legend-pure's and legend-engine's editions write for toString and format (dateTimeTextAsPure,
            // formatAsPure; edge.PureEditionRows); the two-form kind and its forms are deleted
            new Row("C11 a date-time literal's text in SQL", "com.legend.lowering.DateTimeTexts", Fate.EDITION_ROW,
                    false),
            // gone 2026-12-03, L7 (census C12d, the user's "Connection - okay", plan of record item 35): its last form,
            // an object reference's connection, is the door's connection data (PlanStyle#objectReferenceConnection, L6's
            // kind, leaving with the style at L9); the kind, its product form and its edge form are deleted
            new Row("C12 the lowering's forms, selected together", "com.legend.lowering.LoweringForms", Fate.DELETED,
                    false),
            // gone 2026-12-02, L3: parseDecimal is Pure's exact decimal in every edition (option A of the parseDecimal
            // spike, on the user's word; register S365), the form deleted; item 22 (3) of the plan of record
            new Row("C12a parsedDecimal", "com.legend.lowering.LoweringForms#parsedDecimal", Fate.EDITION_ROW, false),
            // gone 2026-12-02, L4: legend-pure's lenient parseJSON is a function its edition and legend-engine's write
            // (parseJsonLeniently, lowered on every door)
            new Row("C12b parsedJson", "com.legend.lowering.LoweringForms#parsedJson", Fate.EDITION_ROW, false),
            // gone 2026-12-03, L7 (the user's "One object - okay", plan of record item 35): every door's lowering writes
            // lite's array; legend-engine's one object bare is printed in Java at its door (compat.PrintedSides.oneBare)
            new Row("C12c executeValues", "com.legend.lowering.LoweringForms#executeValues", Fate.PRESENTER, false),
            // gone 2026-12-03, L7 (the user's "Connection - okay", plan of record item 35): the connection a reference
            // names is the door's connection data -- the product's none (S362), legend-engine's door its tests' declared
            // connection, edge.PureText.ENGINES_TEST_CONNECTION -- and legend-engine's URL-safe alphabet its presenter's
            new Row("C12d objectReferenceConnection", "com.legend.lowering.LoweringForms#objectReferenceConnection",
                    Fate.CONNECTION_DATA, false),
            // gone 2026-12-02, L2: every door writes the EXISTS as lowered and appends its conjuncts (S367 amended)
            new Row("C12e existsJoin", "com.legend.lowering.LoweringForms#existsJoin", Fate.DELETED, false),
            new Row("C12f whereZones", "com.legend.lowering.WhereZones", Fate.DELETED, false),
            // gone 2026-12-03, L7 (census C13, the user's "Test data - okay", plan of record item 35): the generator's
            // timestamp a fact of its code's edition (LitePrinting); legend-engine's routes re-lay out the product's one text
            // by the tables the plan states and word the fact NoRowIdentifiers (edge.TestDataRoutes; a statement a table,
            // TestDataPlanner.lines, until later that day)
            new Row("C13 the test-data generator's printing", "com.legend.testdatagen.TestDataPlanner$Printing",
                    Fate.PRESENTER, false),
            // gone 2026-12-03, L7 (the user: "yes the sql lite ran!"): every door's activity reports lite's own SQL; the
            // two-form kind and legend-engine's form deleted (S310, DE2 (a), at every door)
            new Row("C14 an activity's SQL text", "com.legend.planner.ActivityTexts", Fate.DELETED, false),
            // gone 2026-12-03, L7 (the user's ruling of that day, plan of record item 35): the set a query was routed to
            // is a product fact of every door's activity (StoreResolver#routedSets), and legend-engine's door prints the
            // routed query where a test reads it (edge.AggAwareActivities, compat.PrintedSides)
            new Row("C15 the routing activity", "com.legend.planner.RoutedQueries", Fate.PRESENTER, false),
            // anchored on the type (the review of L1): its check, typedIn, may go first (E-9) while the type lives;
            // gone build 4 of the one-edition program, 2026-12-04: the type, its three forms (LiteEdition, PureEdition, EngineEdition) and PlanEnv's check deleted
            // -- the edition the type-checker's alone, set by the door that admits the code; the style connection data
            new Row("C16a the planner's edition and its check", "com.legend.planner.Edition", Fate.DELETED, false),
            // re-anchored 2026-12-02, L3: the four stamping questions (stampsTestBodies, stampsOutsideStore,
            // constraintsOutsideStore, transformsOutsideStore) folded into one, marksOutsideStore; re-anchored again,
            // L4: the mark went, where code runs is worked out from the program's shape (planner.Placement); gone
            // 2026-12-03, L5: the one fact of a door's input left, that its programs ran whole in the store
            // (legend-engine's PCT adapters), went too -- that door writes each case under ->from(runtime) as the
            // adapter sends it (compat.HarnessDoor.sent), and every program is placed by its shape
            new Row("C16b where the audience's code runs", "com.legend.planner.Edition#programsRunInTheStore",
                    Fate.PLANNER, false),
            // gone 2026-12-03, L4: every door reads the flags a query carries, and the planner settles them into the
            // functions they make of legend-engine's calls (compiler.spec.edition.OfTheDatabase), the identity on lite's
            // and legend-pure's code, which hold none of those functions (as withFeatureFlags is in Pure)
            new Row("C16c written feature flags honoured", "com.legend.planner.Edition#writtenFlagsRead",
                    Fate.EDITION_ROW, false),
            // gone 2026-12-02, L4: each row of legend-engine's and legend-pure's tables a function the type-checker
            // writes for the edition (compiler.spec.edition.EditionRows, the edge's EngineEditionRows and
            // PureEditionRows); its answer per database settled by the planner from the statement's database
            // (compiler.spec.edition.OfTheDatabase), refused by name where it is not yet checked; and where a call runs
            // worked out from the program's shape (OutsideAStoreQuery), no stamp on the call
            new Row("C16d edition rows per database", "com.legend.planner.Edition#rowsByDatabase", Fate.PLANNER, false),
            new Row("C17 the edition's lowering table", "com.legend.lowering.EditionTable", Fate.EDITION_ROW, false),
            new Row("C18 the rules the table names", "com.legend.lowering.NamedRule", Fate.EDITION_ROW, false),
            new Row("C19 the outside-any-store stamp", "com.legend.compiler.spec.typed.TypedNativeCall#outsideStore",
                    Fate.PLANNER, false),
            live("C20 the type-checker's edition", "com.legend.compiler.spec.edition.Edition", Fate.KEEP),
            live("C21 the cross-type comparison rule", "com.legend.compiler.spec.CrossTypeRule", Fate.KEEP),
            live("C22 the door comparison functions", "com.legend.builtin.Comparisons", Fate.KEEP),
            live("C23 the grammar level (a door input, ruled 2026-12-02)", "com.legend.parser.GrammarLevel", Fate.KEEP),
            // the census's PRESENTER, "already at the door": nothing left to move
            live("C24 source spans in grammarToJson (at the door)", "com.legend.edge.EngineGrammar", Fate.KEEP),
            // gone 2026-12-03, L4 (re-anchored on the mechanism that left: the flags themselves are the program's data, an
            // execution context's input, platform.Feature): no flag reaches the lowering -- the corrected substring is
            // legend-engine's substr, its in-store equality under the legacy flag the database's plain one
            // (equalOfTheDatabase), both settled by the planner where it settles the database's functions; a flag with
            // no consumer refused by name (Feature.answered)
            new Row("C25 legend-engine's execution feature flags, read by the lowering",
                    "com.legend.lowering.FeatureRules", Fate.EDITION_ROW, false),
            live("C32 the print rule's typed note", "com.legend.compiler.spec.typed.TypedPrinted", Fate.KEEP),
            // the census's DOOR'S INPUT, already at the door (each door its own strip rule): kept there
            live("C33 the print-strip rule per door", "com.legend.edge.PrintedRelations#lift", Fate.KEEP),
            // gone 2026-12-03, L7: the product's writers write one text a type; legend-pure's words for a date, a List, a
            // Pair and a Map are the edge's receiver in front of the writer (edge.Presenter#legendPureCells), by the
            // writer's own rule of which cells it writes as text (result.ArrowWriter#kind)
            new Row("C34 a cell's text in the product writers", "com.legend.result.CellText$Forms", Fate.PRESENTER,
                    false),
            // its three members, each its own anchor (the review of L1: one could outlive another)
            // gone 2026-12-03, L7 (the user's "Yes on run id", plan of record item 35): the run's id a fact of every
            // answer (result.Answer, told once where its writer is made, and answered by lite's query/run), and no writer
            // handed the plan -- legend-engine's answer reads what the plan states of its answer (Answer.Stated)
            new Row("C35 writer hooks only the edge's writers use: execution", "com.legend.result.ResultSink#execution",
                    Fate.PRESENTER, false),
            new Row("C35 writer hooks only the edge's writers use: planned", "com.legend.result.ResultSink#planned",
                    Fate.PRESENTER, false),
            // gone 2026-12-03, L7: a test body's run is never handed legend-engine's answer, by construction
            // (SystemArchitectureTest.noTestBodyRunMakesLegendEnginesAnswer), so the receiver is asked nothing
            new Row("C35 writer hooks only the edge's writers use: needsAPlan", "com.legend.result.ResultSink#needsAPlan",
                    Fate.PRESENTER, false),
            live("C36 which doors a server serves", "com.legend.server.LegendHttpServer$Mount", Fate.KEEP),
            // gone 2026-12-02, L2: the host doors name their own style, nothing to check
            new Row("C37 the pure/v1-only guard", "com.legend.edge.PureText#requirePureV1", Fate.DELETED, false),
            // gone 2026-12-03, L7: the core returns a model's errors themselves (Compiler#compileFailures), and each
            // door words them -- lite's route as its refusal record, legend-engine's as PureMessages.compile
            new Row("C38 compile errors' words", "com.legend.Compiler#compileErrors(java.util.function.Function)",
                    Fate.PRESENTER, false),
            // gone 2026-12-03, L7: the stores answer a typed refusal (SavedQueries.Answer#refusal), and each mount
            // words it -- lite's route its own message, legend-engine's path StoreWords.engineAnswer
            new Row("C39 saved queries' refusal words", "com.legend.queries.SavedQueries#answer(java.util.function.Function)",
                    Fate.PRESENTER, false),
            // gone 2026-12-02, L2: a constant always true, inlined at its one reader
            new Row("C44 a quirk constant", "com.legend.parser.EngineQuirks#RELATIONAL_ARITH_MISASSOCIATION",
                    Fate.DELETED, false));

    /** The rows still to leave, over the core's rows: measured 2026-12-02 (L1), 37 of 45. The finish line is 0. */
    // 1 -> 0, the PlanStyle build, 2026-12-06 (the orchestrator's ruling on its audit, citing AGENTS.md -- "Connection
    // data (which database, its settings) is data the dialect reads, not a hook" -- and the user's "yes put settings on the
    // connection"): C01, the door's plan style, deleted; a door's connection data an overlay inside its admit
    private static final int CORE_TO_GO = 0;   // 2 -> 1, the setup-SQL build, 2026-12-05 (pinned 2026-12-06, at its gate): C04, raw SQL's translation in the harness's dialects, deleted -- a test's text written for H2 read by the test planner and written by each dialect (testplan.ForeignSql); 3 -> 2, build 4 of the one-edition program, 2026-12-04: C16a, the planner's edition and its check; item 22 (3) of the plan of record, each a deletion: 37 -> 33, L2 (2026-12-02): C44, C37, C12e, C12f; 33 -> 32, L3: C12a; 32 -> 28, L4: C16d, C17, C18, C19; 28 -> 25, L4: C02, C08, C12b; 25 -> 23, L4 (2026-12-03): C16c, C25, the flags settled by the planner; 23 -> 22, L6 (2026-12-03): C03, H2's settings a list, its connection's data; 22 -> 21, L5 (2026-12-03): C16b, legend-engine's PCT door writes the store query; 21 -> 20, L7 (2026-12-03): C38, a door words a model's compile errors; 20 -> 19, L7: C39, a mount words a store's refusal; 19 -> 18, L7: C35's needsAPlan, no test body's run makes legend-engine's answer; 18 -> 17, L7: C34, legend-pure's cell text a receiver at the edge; 17 -> 16, L7 (2026-12-03, the user's "yes the sql lite ran!"): C14, every door's activity reports lite's SQL; 16 -> 15, L7 (2026-12-03, the user's "7 okay"): C05, the trace comment an edition row; 15 -> 13, L7 (2026-12-03, the user's "Yes on run id"): C35's execution and planned, the run's id a fact of every answer; 13 -> 12, L7 (2026-12-03, the user's "One object - okay"): C12c, legend-engine's one object bare printed at its door; 12 -> 10, L7 (2026-12-03, the user's "Connection - okay"): C12d, a reference's connection the door's connection data, and with it C12, the lowering's two-form kind, its last form gone; 10 -> 9, L7 (2026-12-03, the user's "Test data - okay"): C13, the generator's printing, the routes laying out the tables and rows the plan states; 9 -> 8, L7 (2026-12-03, the user's ruling of that day, item 35): C15, the routing activity a product fact, legend-engine's print of the routed query at its door; 8 -> 7, L7 (2026-12-03, item 35): C06, a graph key the call as Pure writes it, legend-engine's presenter re-spells it; 7 -> 5, L7 (2026-12-03, the user's "Okay let's do it"): C10, a list's text Pure's in every edition, and C11, a written DateTime's text legend-pure's a function its edition and legend-engine's write; 5 -> 3, L7 (2026-12-03, the user's "Yes to the first two", item 35): C07a and C07b, the plan texts answered after inlining by the one neutral step the harness alone installs

    /** The rows this measure holds. */
    protected List<Row> rows() {
        return CORE_ROWS;
    }

    /** The rows still to leave, pinned. */
    protected int toGo() {
        return CORE_TO_GO;
    }

    /** The plan's packages: no class there names the edition or any of its carriers. */
    protected List<String> planPackages() {
        return List.of("com.legend.executionplan.");
    }

    /** What a plan never names: the edition, the door's inputs, and every carrier of a door's choice the census named
     *  (the style's kinds included; the system twin adds the test runner's). */
    protected Set<String> notInAPlan() {
        Set<String> all = new TreeSet<>(Set.of(
                "com.legend.compiler.spec.edition.Edition", "com.legend.compiler.spec.edition.EditionRules",
                "com.legend.compiler.spec.CrossTypeRule",
                // (planner.Edition and planner.LiteEdition: deleted build 4 of the one-edition program, 2026-12-04 -- the edition the type-checker's alone)
                // (lowering.EditionTable, LiteEditionTable and NamedRule: deleted 2026-12-02, L4)
                "com.legend.model.ConnectionData", "com.legend.platform.Feature", "com.legend.parser.GrammarLevel"));
                // (result.CellText$Forms: deleted 2026-12-03, L7, census C34)
        // (edge.PlanStyleFacets.KINDS: deleted 2026-12-03, L7, census C07a and C07b: the step after inlining in its
        // place, a hook of its own; planner.AfterInlining deleted 2026-12-04, build 3's commit Z)
        // (edge.PlanStyleFacets.TWO_FORMS, the two-form kinds: deleted build 4 of the one-edition program, 2026-12-04 with PlanStyle.twoForm)
        return all;
    }

    /** Each hook a door's choice is carried through -> what implements it: named classes, anonymous ones and lambdas
     *  or method references, each of the last two counted by the top-level class it is written in; measured 2026-12-02
     *  (L1). A new implementation fails: a door's choice is not carried by a new class or lambda; one that goes is
     *  unpinned in its change. */
    private static final Map<String, Set<String>> CORE_HOOKS = Map.ofEntries(
            // (2026-12-06, B1a of the one-edition program: the core's anonymous CrossTypeRule.AS_WRITTEN out, legend-engine's
            // own rule in its place at the edge, edge.EngineCrossTypes -- the same rule moved to its one user, legend-engine's
            // rows, once SpecCompiler.unchecked went; a swap, three implementations as before)
            Map.entry("com.legend.compiler.spec.CrossTypeRule", Set.of("com.legend.edge.EngineCrossTypes", "com.legend.compiler.spec.LiteCrossTypeRule", "com.legend.edge.PureCrossTypes")),
            // (PureCrossTypes moved to the edge 2026-12-02, L3: legend-pure's rule is the edition rows' provider's)
            // (com.legend.database.PlanStyle -> PlanStyle (anonymous, 1), PureText (anonymous, 3): gone build 4 of the one-edition program, 2026-12-04 -- the style
            // a record no door implements; a down move)
            // (com.legend.database.PlanStyle$Writers -> PlanStyle (lambda, 1), grown with build 4 of the one-edition
            // program, 2026-12-04, pending the user's word: gone with the setup-SQL build, 2026-12-05; a down move)
            Map.entry("com.legend.exec.ProgramRunner$ProgramSink", Set.of("com.legend.exec.ProgramRunner$Through")),
            // (com.legend.lowering.DateTimeTexts: deleted 2026-12-03, L7, census C11)
            // (com.legend.lowering.PureOnlyTexts: deleted 2026-12-02, L4, census C08)
            // (com.legend.lowering.EditionTable: deleted 2026-12-02, L4, census C17)
            // (com.legend.lowering.ListTexts: deleted 2026-12-03, L7, census C10)
            // (com.legend.lowering.LoweringForms: deleted 2026-12-03, L7, census C12 and C12d)
            // (com.legend.lowering.WhereZones: deleted 2026-12-02, L2, census C12f)
            // (com.legend.planner.ActivityTexts: deleted 2026-12-03, L7, census C14)
            // EngineTable and PureTable renamed EngineEdition and PureEdition 2026-12-02 (L4: their tables deleted)
            // (com.legend.planner.Edition -> EngineEdition, PureEdition, LiteEdition: deleted build 4 of the one-edition program, 2026-12-04; a down move)
            // (com.legend.planner.RoutedQueries: deleted 2026-12-03, L7, census C15)
            // (com.legend.planner.UpstreamPlans: deleted 2026-12-03, L7, census C07a and C07b: the step after inlining,
            // which only the doors that run legend-engine's and legend-pure's own tests install, in its place)
            // (com.legend.planner.AfterInlining: deleted 2026-12-04, build 3 of the one-edition program, its commit Z --
            // the toDDL text answered at the compatibility door's input, the plan-text functions refused by name on every
            // door; its two implementations, EnginePlans' and StepAfterInlining's, went with it)
            // (com.legend.result.CellText$Forms: deleted 2026-12-03, L7, census C34)
            Map.entry("com.legend.server.MountProvider", Set.of("com.legend.edge.EngineMount")));
            // (com.legend.sql.dialect.DatabaseSettingsForm: deleted 2026-12-03, L6, census C03: H2's settings a list)
            // (com.legend.testdatagen.TestDataPlanner$Printing: no longer a style's two-form kind 2026-12-03, L7's C13 (i),
            // the generator's timestamp cut its code's edition's; deleted the same day, C13 (ii): the pure/v1 routes lay
            // out the tables and rows the plan states)

    /** The hooks and their pinned implementations. */
    protected Map<String, Set<String>> hooks() {
        return CORE_HOOKS;
    }

    /** Whether {@code anchor} is in {@code classes}. */
    static boolean present(JavaClasses classes, String anchor) {
        int hash = anchor.indexOf('#');
        String type = hash < 0 ? anchor : anchor.substring(0, hash);
        if (!classes.contain(type)) {
            return false;
        }
        if (hash < 0) {
            return true;
        }
        String member = anchor.substring(hash + 1);
        String parameter = null;
        int open = member.indexOf('(');
        if (open >= 0) {
            parameter = member.substring(open + 1, member.length() - 1);
            member = member.substring(0, open);
        }
        for (JavaMember m : classes.get(type).getMembers()) {
            if (!m.getName().equals(member)) {
                continue;
            }
            if (parameter == null) {
                return true;
            }
            if (m instanceof JavaCodeUnit unit) {
                for (JavaClass p : unit.getRawParameterTypes()) {
                    if (p.getName().equals(parameter)) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    private static JavaClasses importedClasses;

    private static Map<String, ConstantPools.Pool> importedPools;

    /** The classes measured: the jars of the target this runs in, imported once (the review of L1: an import is the
     *  guard targets' largest cost). */
    protected static synchronized JavaClasses imported() {
        if (importedClasses == null) {
            importedClasses = ArchitectureTest.coreAndTheHostsDoors();
        }
        return importedClasses;
    }

    /** The same jars' constant pools, for the lambdas and method references that implement a hook. */
    protected static synchronized Map<String, ConstantPools.Pool> pools() {
        if (importedPools == null) {
            importedPools = ConstantPools.poolsOfJars(ConstantPools.jars("legend.product.jars", "legend.authored.jars",
                    "legend.edge.jars"));
        }
        return importedPools;
    }

    @Test
    void everyCensusRowIsLiveOrGoneAsPinned() {
        JavaClasses classes = imported();
        List<String> went = new ArrayList<>();
        List<String> cameBack = new ArrayList<>();
        for (Row row : rows()) {
            boolean present = present(classes, row.anchor());
            if (row.live() && !present) {
                went.add(row.id() + " (" + row.anchor() + ")");
            } else if (!row.live() && present) {
                cameBack.add(row.id() + " (" + row.anchor() + ")");
            }
        }
        assertEquals(List.of(), cameBack, "a deleted mechanism is back: its anchor is in the code again (the one-edition"
                + " finish line, L1: a mechanism that left stays gone)");
        assertEquals(List.of(), went, "a mechanism left: pin its row gone (live -> gone) with the date and the step, and"
                + " lower the count still to leave");
    }

    @Test
    void theRowsStillToLeaveAreCounted() {
        long toGo = rows().stream().filter(r -> r.live() && r.fate().leaves()).count();
        StringBuilder report = new StringBuilder();
        Map<Fate, Integer> byFate = new TreeMap<>();
        rows().stream().filter(r -> r.live() && r.fate().leaves()).forEach(r -> byFate.merge(r.fate(), 1, Integer::sum));
        byFate.forEach((f, n) -> report.append("\n  ").append(f).append(": ").append(n));
        assertEquals(toGo(), (int) toGo, "the rows still to leave moved; pin the count (down with the step that removed"
                + " a mechanism, never up but on the user's word). Still to leave, by fate:" + report);
    }

    /** {@code classes}' plan classes naming a type of {@code forbidden}, by its full or its top-level name. */
    static Map<String, Set<String>> planNames(JavaClasses classes, List<String> packages, Set<String> forbidden) {
        Map<String, Set<String>> named = new TreeMap<>();
        for (JavaClass c : classes) {
            if (packages.stream().noneMatch(p -> c.getName().startsWith(p))) {
                continue;
            }
            for (Dependency d : c.getDirectDependenciesFromSelf()) {
                String target = d.getTargetClass().getName();
                int nested = target.indexOf('$');
                String top = nested < 0 ? target : target.substring(0, nested);
                if (forbidden.contains(target) || forbidden.contains(top)) {
                    named.computeIfAbsent(c.getName(), k -> new TreeSet<>()).add(target);
                }
            }
        }
        return named;
    }

    @Test
    void noPlanHoldsTheEdition() {
        Map<String, Set<String>> named = planNames(imported(), planPackages(), notInAPlan());
        assertEquals(Map.of(), named, "a plan names the edition or a door's carrier: the plan is data a door's choice"
                + " never reaches (the edition design's rule, docs/records/edition-design-2026-11-25.md; the one-edition"
                + " finish line, L1)");
    }

    /** {@code hooks}' implementations in {@code classes}: every class assignable to a hook, the hook itself and other
     *  interfaces left out. A named class by its name; anonymous ones by the top-level class they are written in, with
     *  their count ("Outer (anonymous, n)"), since their numbered names move with any edit of that class. */
    static Map<String, Set<String>> implementations(JavaClasses classes, Set<String> hooks,
            Map<String, ConstantPools.Pool> pools) {
        Map<String, Map<String, Integer>> anonymous = new TreeMap<>();
        Map<String, Set<String>> found = new TreeMap<>();
        for (String hook : hooks) {
            found.put(hook, new TreeSet<>());
            anonymous.put(hook, new TreeMap<>());
        }
        for (JavaClass c : classes) {
            if (c.isInterface()) {
                continue;
            }
            for (String hook : hooks) {
                if (c.getName().equals(hook) || !c.isAssignableTo(hook)) {
                    continue;
                }
                if (c.isAnonymousClass()) {
                    int nested = c.getName().indexOf('$');
                    anonymous.get(hook).merge(c.getName().substring(0, nested), 1, Integer::sum);
                } else {
                    found.get(hook).add(c.getName());
                }
            }
        }
        anonymous.forEach((hook, outers) -> outers.forEach((outer, n) ->
                found.get(hook).add(outer + " (anonymous, " + n + ")")));
        // lambdas and method references (the review of L1: an edge or compatibility lambda of a hook was seen by
        // nothing -- HookLambdasTest leaves the edge out by design): each invokedynamic call site's interface type, from
        // the constant pool, counted by the top-level class it is written in
        Map<String, Map<String, Integer>> lambdas = new TreeMap<>();
        pools.forEach((name, pool) -> pool.indySites().forEach((type, n) -> {
            for (String hook : hooks) {
                if (type.equals(hook) || classes.contain(type) && classes.get(type).isAssignableTo(hook)) {
                    int nested = name.indexOf('$');
                    lambdas.computeIfAbsent(hook, k -> new TreeMap<>())
                            .merge(nested < 0 ? name : name.substring(0, nested), n, Integer::sum);
                }
            }
        }));
        lambdas.forEach((hook, outers) -> outers.forEach((outer, n) ->
                found.get(hook).add(outer + " (lambda, " + n + ")")));
        return found;
    }

    /** The hooks this measure closes (the system twin adds the test runner's). */
    protected Set<String> hookTypes() {
        Set<String> all = new TreeSet<>(Set.of(
                // (com.legend.lowering.EditionTable: deleted 2026-12-02, L4)
                // (the plan style's one hook, its writers, from build 4 of the one-edition program, 2026-12-04 -- the
                // style itself, an interface each door implemented, until then, and planner.Edition: gone with the setup-SQL build, 2026-12-05, the
                // style a record of connection data with no hook)
                // (com.legend.sql.dialect.DatabaseSettingsForm: deleted 2026-12-03, L6)
                // (com.legend.lowering.LoweringForms: deleted 2026-12-03, L7, census C12 and C12d)
                // (com.legend.result.CellText$Forms: deleted 2026-12-03, L7, census C34)
                "com.legend.exec.ProgramRunner$ProgramSink",
                // closed over the census (the review of L1): the comparison rule, the where-zones form, the server's
                // doors
                "com.legend.compiler.spec.CrossTypeRule",
                "com.legend.server.MountProvider"));
        // (edge.PlanStyleFacets.KINDS: deleted 2026-12-03, L7, census C07a and C07b: the step after inlining in its
        // place, a hook of its own; planner.AfterInlining deleted 2026-12-04, build 3's commit Z)
        // (edge.PlanStyleFacets.TWO_FORMS, the two-form kinds: deleted build 4 of the one-edition program, 2026-12-04 with PlanStyle.twoForm)
        return all;
    }

    @Test
    void everyHookImplementationIsPinned() {
        Map<String, Set<String>> measured = implementations(imported(), hookTypes(), pools());
        StringBuilder asPinned = new StringBuilder();
        measured.forEach((hook, impls) -> asPinned.append("            Map.entry(\"").append(hook).append("\", Set.of(")
                .append(String.join(", ", impls.stream().map(i -> "\"" + i + "\"").toList())).append(")),\n"));
        assertEquals(new TreeMap<>(hooks()), measured, "a hook's implementations moved: a new one carries a door's"
                + " choice by a new class (refused: the one-edition finish line, L1); one that went is unpinned in its"
                + " change. The measure:\n" + asPinned);
    }

    /** The plan rule sees a planted plan class naming the style (the review of L1: a mistyped package would pass
     *  vacuously). */
    @Test
    void thePlanRuleSeesAPlantedPlanClass() {
        JavaClasses planted = new ClassFileImporter().importClasses(
                com.legend.executionplan.PlantedStyleInAPlan.class);
        assertEquals(Map.of("com.legend.executionplan.PlantedStyleInAPlan", Set.of("com.legend.model.ConnectionData")),
                planNames(planted, List.of("com.legend.executionplan."), notInAPlan()));
    }

    /** The finish line sees a planted mechanism: an anchor that is present. */
    @Test
    void theFinishLineSeesAPlantedAnchor() {
        JavaClasses planted = new ClassFileImporter().importClasses(com.legend.planner.PlantedEditionReader.class);
        assertTrue(present(planted, "com.legend.planner.PlantedEditionReader"), "a present class read as absent");
        assertTrue(!present(planted, "com.legend.planner.PlantedEditionReader#noSuchMember"),
                "an absent member read as present");
    }
}
