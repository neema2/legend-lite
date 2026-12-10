// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * THE ONE-EDITION FINISH LINE OVER THE WHOLE SYSTEM (the one-edition program's L1, 2026-12-02): the core's
 * {@link OneEditionFinishLineTest} reads the core's and its edge's jars; this subclass runs in compatibility's guard
 * target, whose jars are every module's, and adds the test runner's and compatibility's census rows, the test plan's
 * package, the test runner's hooks, and the harness's properties (the census's rows H01 to H12), which no jar holds: a
 * scan of the harness's sources. It inherits every check.
 */
class SystemOneEditionFinishLineTest extends OneEditionFinishLineTest {

    /** The test runner's and compatibility's rows, measured 2026-12-02 (L1): every anchor present. */
    private static final List<Row> SYSTEM_ROWS = List.of(
            // C07a and C07b's harness half (2026-12-03, L7, the user's "Yes to the first two", plan of record item 35):
            // the plan texts the tests' harness's door installs (compat.EnginePlanTexts: the step after inlining and the
            // seed SQL texts), the core's own step neutral; the core's rows of C07 are gone
            live("C07 the plan texts the harness installs", "com.legend.testplan.UpstreamPlans", Fate.HARNESS_HOOK),
            // gone 2026-12-04, the one-seam program's build 1: the arm deleted -- an assert on legend-engine's SQL text is
            // recognised where the corpus's door admits the body (compat.SqlTextAtTheDoor, Harness.CORPUS's marks) and
            // judged at the edge from its planned sides; its fate the door's input (HARNESS_HOOK until then: the arm was to
            // stay a harness hook behind the door's setting) -- the fate reclassified, RULED by the user 2026-12-04, "Hmm okay" (piece 1's batch 2, B1, B6, B7, said after "Sounds like we didn't build the referee correctly?"; the referee is one item of the list of record) (the
            // build's audit, 2026-12-04: a row's fate moves on the user's word)
            new Row("C09 the engine-text assert arm", "com.legend.testplan.EngineTestText", Fate.DOOR_INPUT, false),
            live("C26 the judge", "com.legend.testplan.PlanningOptions$JudgeMode", Fate.KEEP),
            // gone 2026-12-02, L8: the test planner asked the run's style who it was; the doors' one definition holds rule
            // 4 where a judge is chosen (HookRulingTest.theHostIsTheOnlyJudgeAtACompatibilityDoor)
            new Row("C26 the judge's link to the audience",
                    "com.legend.testplan.TestPlanner#refuseTheDatabaseJudgeInCompatibility", Fate.DELETED, false),
            live("C27 the SQL-text ledger recorder", "com.legend.testexecutionplan.Edge", Fate.HARNESS_HOOK),
            live("C28 the run hook", "com.legend.testexec.EdgeRun", Fate.HARNESS_HOOK),
            // gone 2026-12-02, L3 (P7, reworked): the body's plan names the equality function the type-checker chose for
            // its edition, and the host judge implements that function (testexec.HostEquality), asked of no audience
            new Row("C29a the host judge's equality by audience", "com.legend.testexec.HostForms#exactNumbersByValue",
                    Fate.EDITION_ROW, false),
            // gone 2026-12-03, L7: the run's hearing words a caught error itself (EdgeHearing#caught, C28's harness hook:
            // lite's its own message, the edge's PureMessages.compile), and the hook type HostForms, which held only
            // that, is deleted
            new Row("C29b a caught error's words", "com.legend.testexec.HostForms#caught", Fate.PRESENTER, false),
            // the census's HARNESS. Marked DELETED by L1 (2026-12-02), reading the plan's "folded in" as deleted; corrected
            // by L8 on the user's word the same day (option A, "Okay"): the audience is the Pure test runner's one handoff
            // of a door's parts, which the runner (below compatibility) cannot look up itself and asks for per test; it is
            // built where the doors are defined (compat.HarnessDoor.audience) and its implementations are closed below.
            // A relabelling, not a deletion: the count still to leave drops by one for it
            live("C30 the test audience", "com.legend.test.Audience", Fate.HARNESS_HOOK),
            live("C31 the plan's opaque compatibility data", "com.legend.testexecutionplan.Extension",
                    Fate.HARNESS_HOOK),
            // KEEP, not the census's HARNESS (L8's dependency read, 2026-12-02): the catalog's preload is a fact of the
            // run any caller may set (the planner reads it: planner.ProgramKinds, PlanMaker, SystemCatalog), not a
            // choice by who is asking; keyed on the door it would put a door's choice in the planner
            live("C40 the corpus's run configuration", "com.legend.testplan.PlanningOptions#catalogPreloaded",
                    Fate.KEEP),
            live("C41 the test-body rewrites at the compatibility door", "com.legend.compat.UpstreamTestBodies",
                    Fate.KEEP),
            new Row("C42 a two-form kind of one form", "com.legend.testexecutionplan.JsonGrammar", Fate.DELETED,
                    false),
            // C42 and C43 gone 2026-12-02, L2: a two-form kind of one form, and a parameter never read
            new Row("C43 the style a side's shape is asked with",
                    "com.legend.testplan.JudgePlans#shapeOf(com.legend.database.PlanStyle)", Fate.DELETED, false));

    /** The harness's switches the census found in code no jar holds (PCT's and the corpus's tests, the edge's test
     *  helper), each anchored on its text in the harness's sources (the review of L1: until then the count could reach
     *  0 with them present): a property's quoted name, or a method's name and its parenthesis. Their kept neighbours
     *  (H03, H06-H10: lanes and measurements) are the property pin's alone. */
    record SourceRow(String id, String file, String text, Fate fate, boolean live) {
    }

    private static final List<SourceRow> SOURCE_ROWS = List.of(
            // H01, H02 and H04 gone 2026-12-02, L8.2: the harness's one setting naming the door replaced them
            new SourceRow("H01 PCT channel A's audience", "pct/extension/PctPlanRoute.java", "\"pct.audience\"",
                    Fate.DELETED, false),
            new SourceRow("H01 PCT channel A's rules", "pct/extension/PctPlanRoute.java", "\"pct.channela.rules\"",
                    Fate.DELETED, false),
            new SourceRow("H02 PCT channel B's rules", "pct/channelb/ChannelB.java", "\"pct.channelb.rules\"",
                    Fate.DELETED, false),
            new SourceRow("H04 the edge tests' door", "com/legend/testing/EdgeProgram.java",
                    "\"legend.edge.program.door\"", Fate.DELETED, false),
            // gone 2026-12-02, L8.1: the corpus's judge-mode property deleted (its one accepted value was host)
            new SourceRow("H05 the corpus's judge", "com/legend/rcorpus/MinimalCorpus.java", "\"legend.judge.mode\"",
                    Fate.DELETED, false),
            // gone 2026-12-02, L2: an always-false check and a method with no caller
            new SourceRow("H11 the corpus's referee lane", "com/legend/rcorpus/MinimalCorpus.java", "refereeLane(",
                    Fate.DELETED, false),
            new SourceRow("H12 PCT's backend through the plan", "pct/extension/PctBackend.java", "throughThePlan(",
                    Fate.DELETED, false));

    /** The rows still to leave over the whole system: measured 2026-12-02 (L1), 50 of 65 (the core's 37; C26's link,
     *  C29a, C29b, C30, C42 and C43; and H01 twice, H02, H04, H05, H11 and H12). The finish line is 0. */
    // 1 -> 0, the PlanStyle build, 2026-12-06 (the orchestrator's ruling on its audit, item 3, citing AGENTS.md --
    // "Connection data (which database, its settings) is data the dialect reads, not a hook" -- and the user's "yes put
    // settings on the connection"): C01, the door's plan style, deleted; a door's connection data set by its admit
    private static final int SYSTEM_TO_GO = 0;   // 2 -> 1, the setup-SQL build, 2026-12-05: C04, the raw arm and the harness's dialects that overrode it deleted, a test's text written for H2 read into the product's tree by the test planner (testplan.ForeignSql); 3 -> 2, build 4 of the one-edition program, 2026-12-04: C16a, the planner's edition and its check; item 22 (3) of the plan of record, each a deletion: 50 -> 49, L8.1 (2026-12-02): H05 left; 49 -> 45, L8.2: H01 twice, H02, H04; 45 -> 44, L8's C26: the judge's link to the audience; 44 -> 43, L8's C30 relabelled a harness hook on the user's word (option A), not deleted; 43 -> 35, L2 (2026-12-02): C12e, C12f, C37, C42, C43, C44, H11, H12; 35 -> 34, L3 (P7 reworked): C29a, the host judge implements the equality function the body's plan names; 34 -> 33, L3: C12a, parseDecimal Pure's exact decimal in every edition (option A, S365); 33 -> 29, L4: C16d, C17, C18, C19, the tables and the stamp; 29 -> 26, L4: C02, C08, C12b; 26 -> 24, L4 (2026-12-03): C16c, C25, the flags settled by the planner; 24 -> 23, L6 (2026-12-03): C03, H2's settings a list, its connection's data; 23 -> 22, L5 (2026-12-03): C16b, legend-engine's PCT door writes the store query; 22 -> 21, L7 (2026-12-03): C38, a door words a model's compile errors; 21 -> 20, L7: C39, a mount words a store's refusal; 20 -> 19, L7: C29b, the run's hearing words a caught error; 19 -> 18, L7: C35's needsAPlan; 18 -> 17, L7: C34, legend-pure's cell text a receiver at the edge; 17 -> 16, L7 (2026-12-03): C14, every door's activity reports the SQL lite ran; 16 -> 15, L7 (2026-12-03): C05, the trace comment an edition row; 15 -> 13, L7 (2026-12-03, the user's "Yes on run id"): C35's execution and planned, the run's id a fact of every answer; 13 -> 12, L7 (2026-12-03, the user's "One object - okay"): C12c, legend-engine's one object bare printed at its door; 12 -> 10, L7 (2026-12-03, the user's "Connection - okay"): C12d, a reference's connection the door's connection data, and with it C12, the lowering's two-form kind; 10 -> 9, L7 (2026-12-03, the user's "Test data - okay"): C13, the generator's printing, the routes laying out the tables and rows the plan states; 9 -> 8, L7 (2026-12-03, the user's ruling of that day, item 35): C15, the routing activity a product fact, legend-engine's print of the routed query at its door; 8 -> 7, L7 (2026-12-03, item 35): C06, a graph key the call as Pure writes it, legend-engine's presenter re-spells it; 7 -> 5, L7 (2026-12-03, the user's "Okay let's do it"): C10, a list's text Pure's in every edition, and C11, a written DateTime's text legend-pure's a function its edition and legend-engine's write; 5 -> 3, L7 (2026-12-03, the user's "Yes to the first two", item 35): C07a and C07b, the plan texts answered after inlining by the one neutral step the harness alone installs (its door's input a harness hook, C07)

    @Override
    protected List<Row> rows() {
        List<Row> all = new ArrayList<>(super.rows());
        all.addAll(SYSTEM_ROWS);
        return all;
    }

    @Override
    protected int toGo() {
        return SYSTEM_TO_GO - (int) SOURCE_ROWS.stream().filter(r -> r.live() && r.fate().leaves()).count();
    }

    @Test
    void everyHarnessSourceRowIsLiveOrGoneAsPinned() {
        List<String> moved = new ArrayList<>();
        for (SourceRow row : SOURCE_ROWS) {
            boolean present = false;
            for (Path file : harnessSources()) {
                // the path by forward slashes on every system (CI's Windows lane: a backslash never ends with them)
                if (file.toString().replace('\\', '/').endsWith(row.file()) && read(file).contains(row.text())) {
                    present = true;
                    break;
                }
            }
            if (present != row.live()) {
                moved.add(row.id() + (present ? " is back" : " left") + " (" + row.file() + ": " + row.text() + ")");
            }
        }
        assertEquals(List.of(), moved, "a harness switch moved: one that left is pinned gone with the date and the step"
                + " (and the count still to leave lowered); one that came back fails");
    }

    private static List<Path> harnessSources() {
        List<Path> out = new ArrayList<>();
        for (Path file : com.legend.testing.Runfile.listed("legend.harness_sources")) {
            if (file.toString().endsWith(".java")
                    && !file.getFileName().toString().equals("SystemOneEditionFinishLineTest.java")) {
                // this guard's own file holds every name in its pins: it is not a harness that reads them
                out.add(file);
            }
        }
        return out;
    }

    private static String read(Path file) {
        try {
            return Files.readString(file);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    protected List<String> planPackages() {
        List<String> all = new ArrayList<>(super.planPackages());
        all.add("com.legend.testexecutionplan.");
        return all;
    }

    @Override
    protected Set<String> notInAPlan() {
        Set<String> all = new TreeSet<>(super.notInAPlan());
        // the test runner's carriers a test plan never names (L1's review): the audience, the run hook and its hearing,
        // the host judge's forms, the engine-text arm and its collector
        // (com.legend.testexec.HostForms: deleted 2026-12-03, L7's C29b)
        // (com.legend.testplan.EngineTestText and TextCollector: deleted 2026-12-04 with the arm, the one-seam program's
        // build 1)
        all.addAll(Set.of("com.legend.test.Audience", "com.legend.testexec.EdgeRun", "com.legend.testexec.EdgeHearing",
                // the plan texts the harness installs (2026-12-03, census C07a and C07b)
                "com.legend.testplan.UpstreamPlans"));
        return all;
    }

    @Override
    protected Set<String> hookTypes() {
        Set<String> all = new TreeSet<>(super.hookTypes());
        // (com.legend.testexec.HostForms: deleted 2026-12-03, L7's C29b)
        all.addAll(Set.of("com.legend.testexec.EdgeRun", "com.legend.testexecutionplan.Edge",
                "com.legend.testexecutionplan.Extension",
                // (com.legend.testplan.EngineTestText and TextCollector: deleted 2026-12-04 with the arm, the one-seam
                // program's build 1)
                // the plan texts the harness installs (2026-12-03, census C07a and C07b)
                "com.legend.testplan.UpstreamPlans",
                // closed over the census (L1's review): the audience, the engine-text collector, the run hook's hearing
                // (the one-form JSON grammar, JsonGrammar: deleted 2026-12-02, L2, census C42)
                "com.legend.test.Audience", "com.legend.testexec.EdgeHearing"));
        return all;
    }

    /** The test runner's and compatibility's implementations of every hook, measured 2026-12-02 (L1). */
    private static final Map<String, Set<String>> SYSTEM_HOOKS = Map.ofEntries(
            // beyond the core's: the harness's style, the test runner's sink of a moved run, the run hook and its
            // hearing, the host judge's forms, the ledger recorder, the plan's compatibility records, the engine-text arm
            // and its collectors, the audience, the one-form JSON grammar
            // (com.legend.database.PlanStyle -> compat.HarnessText$Style: gone build 4 of the one-edition program, 2026-12-04 -- the style a record no door
            // implements; a down move)
            // (com.legend.database.PlanStyle$Writers -> compat.HarnessText (lambda, 1), the harness's writers, grown with build 4
            // of the one-edition program, 2026-12-04, pending the user's word: gone with the setup-SQL build, 2026-12-05; a down move)
            Map.entry("com.legend.exec.ProgramRunner$ProgramSink", Set.of("com.legend.testexec.TestRunner$Moved")),
            // + the doors' one definition's, 2026-12-02 (L8, C30 option A, the user's word): the corpus's audience, written
            // in its tests' code until then (where this list could not see it)
            Map.entry("com.legend.test.Audience", Set.of("com.legend.compat.EngineProjectAudience", "com.legend.compat.HarnessDoor$HarnessAudience", "com.legend.test.Audience (anonymous, 1)")),
            // + compat.ProjectRun and its hearing, 2026-12-02 (L8, defect F01): a legend-engine project's own tests' run,
            // which prints a side a print was taken off at the edge -- until then lite's run with the compatibility host
            // forms (NoEdgeRun.with, deleted), whose hearing refused every printed side
            Map.entry("com.legend.testexec.EdgeHearing", Set.of("com.legend.compat.Appeals", "com.legend.compat.ProjectRun$Hearing", "com.legend.testexec.NoEdgeRun$Hearing")),
            Map.entry("com.legend.testexec.EdgeRun", Set.of("com.legend.compat.AppealRun", "com.legend.compat.ProjectRun", "com.legend.testexec.NoEdgeRun")),
            // (com.legend.testexec.HostForms, implemented by compat.CompiledPureHostForms and testexec.LiteHostForms:
            // deleted 2026-12-03, L7's C29b -- the hearing words a caught error)
            Map.entry("com.legend.testexecutionplan.Edge", Set.of("com.legend.compat.CompatEdge", "com.legend.testexecutionplan.NoEdge")),
            // 2026-12-04, the one-seam program's build 1: compat.Appeal (now the replay facts' holder, no record) and
            // compat.EngineTextJudgment, the old arm's records, gone; the door's record, SqlTextAtTheDoor$Judged, in their
            // place -- a record of the door's input (RULED by the user 2026-12-04, "Hmm okay" (piece 1's batch 2, B1, B6, B7, said after "Sounds like we didn't build the referee correctly?"; the referee is one item of the list of record): a listed hook type of that seam, with
            // TypedJudgedAtEdge$Judgment)
            Map.entry("com.legend.testexecutionplan.Extension", Set.of("com.legend.compat.EffectTexts", "com.legend.compat.PrintedSides$Print", "com.legend.compat.RefereeLoad", "com.legend.compat.SqlTextAtTheDoor$Judged")),
            // (com.legend.testplan.EngineTestText, by compat.EdgeEngineTestText and testplan.NoEngineTestText: deleted
            // 2026-12-04 with the arm, the one-seam program's build 1)
            // + the plan texts the harness's door installs, 2026-12-03 (census C07a and C07b of the one-edition program)
            // + the product's object, 2026-12-03 (the one-seam audit, 2026-12-03, the user's "we can do A" -- INTERIM under the one-seam goal (AGENTS.md): still a hook, its call sites counted by OneSeamLedgerTest)
            Map.entry("com.legend.testplan.UpstreamPlans", Set.of("com.legend.compat.EnginePlanTexts", "com.legend.testplan.NoUpstreamPlans")));
            // (com.legend.testplan.TextCollector, by SqlTextVerdicts$Collecting and $Deferring: deleted 2026-12-04 with
            // the arm, the one-seam program's build 1)

    @Override
    protected Map<String, Set<String>> hooks() {
        Map<String, Set<String>> all = new TreeMap<>();
        super.hooks().forEach((k, v) -> all.put(k, new TreeSet<>(v)));
        SYSTEM_HOOKS.forEach((k, v) -> all.computeIfAbsent(k, x -> new TreeSet<>()).addAll(v));
        return all;
    }

    /** A name in a namespace the harness's switches and measurements are read under; a path list's name (a guard's
     *  plumbing, {@code *.jars}) left out. */
    private static final Pattern NAMESPACED = Pattern.compile("\"((?:pct|rcorpus|doorparity)\\.[A-Za-z0-9_.]+"
            + "|legend\\.(?:judge|edge|test|harness|compat)\\.[A-Za-z0-9_.]+|(?:LEGENDLITE|LEGEND_LITE|LL)_[A-Z0-9_]+)\"");

    /** The JVM's and Bazel's own property and variable names. */
    private static final Pattern PLATFORMS = Pattern.compile("^(?:java\\.|os\\.|user\\.|org\\.graalvm\\.|TEST_|BUILD_"
            + "|TESTBRIDGE_)");

    /** A property or variable read by its written name, whatever the name (the review of L1). */
    private static final Pattern READ = Pattern.compile("(?:System\\.getProperty|System\\.getenv|Boolean\\.getBoolean"
            + "|Integer\\.getInteger|Long\\.getLong)\\(\\s*\"([^\"]+)\"");

    /** Every property or variable name the sources write or read (the harness's, the test runner's, compatibility's and
     *  the core's: the product's own environment too -- LEGEND_LITE_PURE_MEANING, deleted 2026-11-20, was one),
     *  -> its occurrences, measured 2026-12-02 (L1), the JVM's and Bazel's own names aside. The
     *  census's switches among them (H01 pct.audience and pct.channela.rules, H02 pct.channelb.rules, H04
     *  legend.edge.program.door, H05 legend.judge.mode) become the harness's one setting naming the door in L8; the
     *  rest are its lanes and measurements, kept (H03, H06, H07, H09, H10). A new name fails: a switch on who is asking
     *  is not added as a property (the one-edition finish line); a name that goes is unpinned in its change. The one
     *  planned addition is L8's: the harness's one setting naming the door ({@code legend.harness.door}, read by one
     *  class), which replaces H01, H02 and H04 in the same change; H05 is deleted (only {@code host} is accepted). */
    private static final Map<String, Integer> HARNESS_PROPERTIES = Map.ofEntries(
            Map.entry("EQUALITY_DATABASES", 2),
            Map.entry("LEGENDLITE_PCT_BACKEND", 1),
            Map.entry("LEGENDLITE_PCT_CLOUD_PROPERTIES", 1),
            Map.entry("LEGENDLITE_PROBE_CLOUD", 1),
            Map.entry("LEGENDLITE_PROBE_DATABASE", 1),
            Map.entry("LEGEND_A2_RECORD", 1),
            Map.entry("LEGEND_LITE_ALLOWED_ORIGINS", 2),
            Map.entry("LEGEND_LITE_BIND", 2),
            Map.entry("LEGEND_LITE_CARRY_TRACE", 2),
            Map.entry("LEGEND_LITE_CMP_DEBUG", 1),
            Map.entry("LEGEND_LITE_DUMP_SQL", 3),
            Map.entry("LEGEND_LITE_NAVDATE_TRACE", 3),
            Map.entry("LEGEND_LITE_SOURCE_DIRS", 2),
            Map.entry("LEGEND_LITE_SPLIT_TRACE", 3),
            Map.entry("LEGEND_LITE_STACKS", 5),
            Map.entry("LEGEND_LITE_STAMP_TRACE", 2),
            Map.entry("LL_DUMP_RESOLVED", 1),
            Map.entry("LL_FNLR_DEBUG", 1),
            Map.entry("LL_LINEAGE_DEBUG", 3),
            Map.entry("LL_ORD_COUNT", 2),
            Map.entry("LL_SHADOW", 3),
            Map.entry("LL_SQLTEXT_DEBUG", 1),
            Map.entry("LL_STAMP_COUNT", 2),
            Map.entry("LL_TDG_DEBUG", 3),
            Map.entry("LL_TMP_DEBUG", 3),   // 4 -> 3 (2026-12-07, census F10b of the goal-1 fallbacks build, a shrink: PlanAllocations.activityOrNone's debug print went with its "no SQL", refused by name)
            Map.entry("LL_TMP_SQL", 1),
            Map.entry("LL_TOL_COUNT", 2),
            Map.entry("MODEL_COMPOSER_DUMP", 1),
            Map.entry("MODEL_READER_DUMP", 1),
            Map.entry("PORT", 1),
            Map.entry("TS_BACKEND", 1),
            Map.entry("TS_REPLAY_SESSION", 1),
            Map.entry("WAREHOUSE_BINARY", 2),
            Map.entry("WAREHOUSE_DUCKDB_LIBRARY", 1),
            Map.entry("cypher.parity.native.update", 1),
            Map.entry("cypher.parity.only", 3),
            Map.entry("cypher.parity.trace", 1),
            Map.entry("cypher.parity.update", 2),
            Map.entry("cypher.showcase.update", 1),
            Map.entry("doorparity.only", 2),
            Map.entry("embedded.clickhouse.root", 1),
            // the pinned Deephaven server's fixture (testing's EmbeddedDeephaven: where Bazel unpacked it, the app it
            // runs, its update cycle, heap, TLS identity and extra flags), a lane's setting like the other servers'
            // roots, no switch on who is asking (pinned at main's merge into the Deephaven line, 2026-12-10)
            Map.entry("embedded.deephaven.application", 1),
            Map.entry("embedded.deephaven.cycleMs", 1),
            Map.entry("embedded.deephaven.heap", 1),
            Map.entry("embedded.deephaven.identity", 1),
            Map.entry("embedded.deephaven.root", 1),
            Map.entry("embedded.deephaven.serverFlags", 1),
            Map.entry("embedded.mariadb.root", 1),
            Map.entry("embedded.mongodb.root", 1),
            Map.entry("embedded.mysql.root", 1),
            Map.entry("embedded.postgres.root", 1),
            Map.entry("embedded.trino.root", 1),
            Map.entry("fixture.dump", 1),
            Map.entry("iq.corpus.answers", 1),
            Map.entry("iq.corpus.debug", 1),
            Map.entry("iq.corpus.profile", 1),
            Map.entry("iq.corpus.report", 1),
            Map.entry("iq.corpus.root", 1),
            Map.entry("iq.corpus.rows", 1),
            Map.entry("iq.corpus.suites", 1),
            Map.entry("iq.corpus.timeout.ms", 1),
            Map.entry("iq.parity.update", 2),
            Map.entry("iq.parity.verbose", 1),
            Map.entry("iq.showcase.update", 1),
            Map.entry("iq.syntax.update", 1),
            Map.entry("legend.compat.build_file", 1),
            Map.entry("legend.compat.tests_bzl", 1),
            Map.entry("legend.diagnostics", 2),
            Map.entry("legend.edge.activities", 1),
            Map.entry("legend.edge.answers", 1),
            Map.entry("legend.edge.cases", 1),
            Map.entry("legend.edge.channelb", 1),
            Map.entry("legend.edge.oneplan", 1),
            Map.entry("legend.edge.purev1", 1),
            Map.entry("legend.edge.purev1.plantext", 1),
            // the harness's one setting naming the door (L8.2, 2026-12-02), read by compat.HarnessDoor alone: it replaced
            // pct.audience and pct.channela.rules (H01), pct.channelb.rules (H02) and legend.edge.program.door (H04)
            Map.entry("legend.harness.door", 1),
            Map.entry("legend.engine.fixtures", 1),
            Map.entry("legend.guard.subject", 2),
            Map.entry("legend.judge.host.log", 1),
            Map.entry("legend.judge.host.verdict", 1),
            Map.entry("legend.judge.ledger", 1),
            Map.entry("legend.mapping.trace", 1),
            Map.entry("legend.measure.runs", 1),
            Map.entry("legend.plan.roundtrip", 1),
            Map.entry("legend.spec.trace", 1),
            Map.entry("legend.test.current", 7),
            Map.entry("legend.test.id", 2),
            Map.entry("legend.test.judge", 1),
            Map.entry("legend.test.lane", 1),
            Map.entry("legend.warehouse.data", 1),
            Map.entry("legend.warehouse.library", 1),
            Map.entry("legend.warehouse.server", 1),
            // 3 -> 1 (2026-12-07, the CI clean sheet: Phase3bProbesTest and its //spec:phase3b_probes deleted, the user's
            // "9 look okay to delete too"; its two reads went with it)
            Map.entry("manifest.census", 1),
            Map.entry("measure.backends", 1),
            Map.entry("measure.reuse", 1),
            Map.entry("measure.threads", 1),
            Map.entry("measure.timeout", 1),
            Map.entry("natives.debug", 1),
            Map.entry("pct.channelb.judge", 1),
            Map.entry("pct.channelb.judgeSql", 2),
            Map.entry("pct.channelb.twice", 2),
            Map.entry("pct.engine.suite", 1),
            Map.entry("pct.oracle.", 2),
            Map.entry("pct.oracle.Essential", 1),
            Map.entry("pct.oracle.Grammar", 1),
            Map.entry("pct.oracle.Relation", 1),
            Map.entry("pct.oracle.Standard", 1),
            Map.entry("pct.oracle.Unclassified", 1),
            Map.entry("pct.suite.", 1),
            Map.entry("pct.suite.Essential", 1),
            Map.entry("pct.suite.Grammar", 1),
            Map.entry("pct.suite.Relation", 1),
            Map.entry("pct.suite.Standard", 1),
            Map.entry("pct.suite.Unclassified", 1),
            Map.entry("pe.reachable", 1),
            Map.entry("pe.roster", 1),
            // probe.servers (1) went with FrameOffsetProbeTest (2026-12-07, the CI clean sheet, the user's "9 look okay to
            // delete too")
            Map.entry("rcorpus.backend", 3),
            Map.entry("rcorpus.committed", 1),
            Map.entry("rcorpus.measured.out", 2),
            Map.entry("rcorpus.test", 2),
            Map.entry("rcorpus.tests", 2),
            Map.entry("seam.crc", 1),
            Map.entry("seam.heap", 1),
            Map.entry("seam.jfr", 1),
            Map.entry("seam.rows", 1),
            Map.entry("seam.rows.h2", 1),
            Map.entry("seam.sample", 1),
            Map.entry("seam.small.measureMs", 1),
            Map.entry("seam.small.sizes", 1),
            Map.entry("seam.small.warmMs", 1),
            Map.entry("sql.corpus.files", 1),
            Map.entry("sql.corpus.regress", 1),
            Map.entry("sql.corpus.report", 1),
            Map.entry("sql.corpus.timeout.s", 1),
            Map.entry("sql.parity.snap", 1),
            Map.entry("sql.parity.update", 2),
            Map.entry("stress.pg.url", 1),
            Map.entry("stress.timeout", 1),
            Map.entry("ts.adversarial.update", 1),
            Map.entry("ts.backend", 7),
            Map.entry("ts.documents.session", 1),
            Map.entry("ts.gsquant.only", 1),
            Map.entry("ts.gsquant.update", 1),
            // 2026-12-08, the nightly redesign (docs/records/ci-clean-sheet-2026-12-07/NIGHTLY-DESIGN.md §9.3): a
            // measurement's partition, not a switch on who is asking -- TsReplayTest.part replays every n-th statement,
            // so the Snowflake replay (2,017 s as one method) runs as four targets at once
            Map.entry("ts.replay.part", 1),
            Map.entry("ts.replay.session", 1),
            Map.entry("ts.scale.barInstruments", 1),
            Map.entry("ts.scale.basket", 1),
            Map.entry("ts.scale.dates", 1),
            Map.entry("ts.scale.handForms", 1),
            Map.entry("ts.scale.instruments", 1),
            Map.entry("ts.scale.minutes", 1),
            Map.entry("ts.scale.timeoutSeconds", 1),
            Map.entry("ts.scale.wideLines", 1));

    /** A door named in a harness's source: the setting's constant, a switch arm over a door (either arrow), a door looked
     *  up by its word, or the constants imported bare (the independent audit of L8, finding 3: the first cut saw the
     *  constant and the arrow arm alone). */
    private static final Pattern DOOR_NAMED = Pattern.compile(
            "HarnessDoor\\.(?:LITE|PURE|ENGINE)\\b|case (?:LITE|PURE|ENGINE|LEGEND_PURE|LEGEND_ENGINE)(?:\\s*,\\s*\\w+)*"
                    + "\\s*(?:->|:)|HarnessDoor\\.named\\(|import static com\\.legend\\.compat\\.HarnessDoor\\b");

    /** Each harness file -> the places it names a door, measured 2026-12-02 (L8, the two axes): the doors defined
     *  once ({@code compat.HarnessDoor}) and the harnesses defined once ({@code compat.Harness}); every harness -- PCT's
     *  channels A and B, the edge's tests, the corpus -- asks its run's door for its parts. Named elsewhere only where a
     *  run's identity is a door (door parity's legend-pure comparison, the two one-door lanes, the LITE ratchet's
     *  generator) and in the doors' tests. A new place fails: a harness asks its door's record, never which door
     *  it is (the user, 2026-12-02: "Want to make sure we don't just replace one if with another if"). */
    private static final Map<String, Integer> DOOR_NAMINGS = Map.ofEntries(
            // the harnesses' definition: each harness's default door and the doors it runs (compat.Harness); the doors'
            // own definition names none by its type (compat.HarnessDoor: its constants are its own)
            Map.entry("Harness.java", 10),
            // door parity's explicit comparison of legend-pure's door with the product (A10): the door named, its
            // parts asked
            Map.entry("ChannelB.java", 3),   // 2 -> 3 (2026-12-02, the independent audit of L8, finding 6): door parity's
            // legend-pure options take legend-pure's own judge, never the lane's
            // the lanes that run at one door alone, refused at any other by HarnessDoor.require
            Map.entry("LiteRulesLedger.java", 1),
            Map.entry("Test_LegendLite_Engine_PCT.java", 2),
            // the LITE-PCT ratchet's generator sets lite's own door before channel B is first read
            Map.entry("PctRatchets.java", 1),
            // the tests of the doors: channel A's, and the edge's ties at each edition
            Map.entry("PctPlanRouteAudienceTest.java", 14),   // 11 -> 14 (the audit of build 4 (one-edition program), 2026-12-04, fix 1; GROWN, RULED by the user 2026-12-04, "Okay" (piece 1's batch 2, B2)):
            // its PCT case admitted at each of the three doors, the edition each types it in   // 6 -> 11 (2026-12-02, the audit of L8, finding 3): its
            // five lookups of a door by its word, which the first pattern did not see
            Map.entry("UpstreamTiesTest.java", 1),
            // + the audit of build 4 (one-edition program), 2026-12-04, fix 1 (GROWN, RULED by the user 2026-12-04, "Okay" (piece 1's batch 2, B2)): each harness door's admit pinned to its edition
            // 5 -> 3 (2026-12-06, the PlanStyle build's independent audit, 4b; a down move): the test's two reads of
            // HarnessDoor.PURE's and ENGINE's connection data gone with the accessor -- each admit's data is measured
            Map.entry("DoorEditionsTest.java", 3),   // 4 -> 1 (build 4 of the one-edition program, 2026-12-04, a down move: the test names each case's door,
            // and its reads of the style's edition went with editionOf); 3 -> 4 (2026-12-03, the one-edition program's L5, census C16b):
            // legend-engine's PCT door sends its typed case as the harness's door does (HarnessDoor.ENGINE.sent), where
            // its own style said its programs ran in the store
            // the body router's engine-text programs, run with legend-pure's door's parts for the corpus's harness (L8's
            // C09, 2026-12-02: the SQL-text arm installed by the door, no longer a facet of the harness's style)
            Map.entry("BodyRouterParityTest.java", 1),
            // not a door: a switch arm of the dyna-function registry's own enum that shares the name PURE
            Map.entry("DynaFnRegistryTest.java", 1));


    @Test
    void everyPlaceAHarnessNamesADoorIsPinned() {
        Map<String, Integer> measured = new TreeMap<>();
        for (Path file : harnessSources()) {
            if (("/" + file.toString().replace('\\', '/')).contains("/core/src/")) {
                // the core's: its arms over the edition are the type-checker's (EditionReadsLedgerTest), its tests'
                // over other enums no harness's
                continue;
            }
            Matcher m = DOOR_NAMED.matcher(read(file));
            int n = 0;
            while (m.find()) {
                n++;
            }
            if (n > 0) {
                measured.put(file.getFileName().toString(), n);
            }
        }
        StringBuilder asPinned = new StringBuilder();
        measured.forEach((k, v) -> asPinned.append("            Map.entry(\"").append(k).append("\", ").append(v)
                .append("),\n"));
        assertEquals(new TreeMap<>(DOOR_NAMINGS), measured, "a harness names a door outside its one table: a harness"
                + " asks its door's record what to do, never which door it is (L8.3); a table's arms move with a"
                + " dated note. The measure:\n" + asPinned);
    }

    @Test
    void everyHarnessPropertyIsPinned() {
        Map<String, Integer> measured = new TreeMap<>();
        for (Path file : harnessSources()) {
            String text = read(file);
            Matcher m = NAMESPACED.matcher(text);
            while (m.find()) {
                if (!m.group(1).endsWith(".jars")) {
                    measured.merge(m.group(1), 1, Integer::sum);
                }
            }
            Matcher r = READ.matcher(text);
            while (r.find()) {
                // a read under another name (a namespaced one was counted above); the JVM's and Bazel's own names are
                // the platform's, not a switch of ours
                if (!NAMESPACED.matcher("\"" + r.group(1) + "\"").matches() && !PLATFORMS.matcher(r.group(1)).find()) {
                    measured.merge(r.group(1), 1, Integer::sum);
                }
            }
        }
        StringBuilder asPinned = new StringBuilder();
        measured.forEach((k, v) -> asPinned.append("            Map.entry(\"").append(k).append("\", ").append(v)
                .append("),\n"));
        assertEquals(new TreeMap<>(HARNESS_PROPERTIES), measured, "the harness's properties moved: a new one is a"
                + " switch by another road (the one-edition finish line, L1; L8 puts the harness behind one setting"
                + " naming the door); one that went is unpinned in its change. Each name -> its occurrences:\n"
                + asPinned);
    }
}
