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
            live("C09 the engine-text assert arm", "com.legend.testplan.EngineTestText", Fate.HARNESS_HOOK),
            live("C26 the judge", "com.legend.testplan.PlanningOptions$JudgeMode", Fate.KEEP),
            live("C26 the judge's link to the audience",
                    "com.legend.testplan.TestPlanner#refuseTheDatabaseJudgeInCompatibility", Fate.DELETED),
            live("C27 the SQL-text ledger recorder", "com.legend.testexecutionplan.Edge", Fate.HARNESS_HOOK),
            live("C28 the run hook", "com.legend.testexec.EdgeRun", Fate.HARNESS_HOOK),
            live("C29a the host judge's equality by audience", "com.legend.testexec.HostForms#exactNumbersByValue",
                    Fate.EDITION_ROW),
            live("C29b a caught error's words", "com.legend.testexec.HostForms#caught", Fate.PRESENTER),
            live("C30 the test audience", "com.legend.test.Audience", Fate.DELETED),
            live("C31 the plan's opaque compatibility data", "com.legend.testexecutionplan.Extension",
                    Fate.HARNESS_HOOK),
            // KEEP, not the census's HARNESS (L8's dependency read, 2026-12-02): the catalog's preload is a fact of the
            // run any caller may set (the planner reads it: planner.ProgramKinds, PlanMaker, SystemCatalog), not a
            // choice by who is asking; keyed on the door it would put a door's choice in the planner
            live("C40 the corpus's run configuration", "com.legend.testplan.PlanningOptions#catalogPreloaded",
                    Fate.KEEP),
            live("C41 the test-body rewrites at the compatibility door", "com.legend.compat.UpstreamTestBodies",
                    Fate.KEEP),
            live("C42 a two-form kind of one form", "com.legend.testexecutionplan.JsonGrammar", Fate.DELETED),
            live("C43 the style a side's shape is asked with",
                    "com.legend.testplan.JudgePlans#shapeOf(com.legend.database.PlanStyle)", Fate.DELETED));

    /** The rows still to leave over the whole system: measured 2026-12-02 (L1), 40 of 55 (the core's 34, and C26's
     *  link, C29a, C29b, C30, C42 and C43). The finish line is 0. */
    private static final int SYSTEM_TO_GO = 40;

    @Override
    protected List<Row> rows() {
        List<Row> all = new ArrayList<>(super.rows());
        all.addAll(SYSTEM_ROWS);
        return all;
    }

    @Override
    protected int toGo() {
        return SYSTEM_TO_GO;
    }

    @Override
    protected List<String> planPackages() {
        List<String> all = new ArrayList<>(super.planPackages());
        all.add("com.legend.testexecutionplan.");
        return all;
    }

    @Override
    protected Set<String> hookTypes() {
        Set<String> all = new TreeSet<>(super.hookTypes());
        all.addAll(Set.of("com.legend.testexec.EdgeRun", "com.legend.testexecutionplan.Edge",
                "com.legend.testexec.HostForms", "com.legend.testexecutionplan.Extension",
                "com.legend.testplan.EngineTestText"));
        return all;
    }

    /** The test runner's and compatibility's implementations of every hook, measured 2026-12-02 (L1). */
    private static final Map<String, Set<String>> SYSTEM_HOOKS = Map.ofEntries(
            // the harness's style (step 9's S11) and the test runner's sink of a moved run
            Map.entry("com.legend.database.PlanStyle", Set.of("com.legend.compat.HarnessText$Style")),
            Map.entry("com.legend.exec.ProgramRunner$ProgramSink", Set.of("com.legend.testexec.TestRunner$Moved")),
            // the run hook, the host judge's forms and the ledger recorder: the product's none, compatibility's one
            Map.entry("com.legend.testexec.EdgeRun", Set.of("com.legend.compat.AppealRun", "com.legend.testexec.NoEdgeRun")),
            Map.entry("com.legend.testexec.HostForms",
                    Set.of("com.legend.compat.CompiledPureHostForms", "com.legend.testexec.LiteHostForms")),
            Map.entry("com.legend.testexecutionplan.Edge",
                    Set.of("com.legend.compat.CompatEdge", "com.legend.testexecutionplan.NoEdge")),
            // the plan's opaque compatibility data: compatibility's five records
            Map.entry("com.legend.testexecutionplan.Extension", Set.of("com.legend.compat.Appeal",
                    "com.legend.compat.EffectTexts", "com.legend.compat.EngineTextJudgment",
                    "com.legend.compat.PrintedSides$Print", "com.legend.compat.RefereeLoad")),
            // the engine-text assert arm
            Map.entry("com.legend.testplan.EngineTestText", Set.of("com.legend.compat.EdgeEngineTestText")));

    @Override
    protected Map<String, Set<String>> hooks() {
        Map<String, Set<String>> all = new TreeMap<>();
        super.hooks().forEach((k, v) -> all.put(k, new TreeSet<>(v)));
        SYSTEM_HOOKS.forEach((k, v) -> all.computeIfAbsent(k, x -> new TreeSet<>()).addAll(v));
        return all;
    }

    /** A property name of the harness's: a namespace the harness's switches and measurements are read under. */
    private static final Pattern PROPERTY = Pattern.compile(
            "\"((?:pct|rcorpus)\\.[A-Za-z0-9_.]+|legend\\.(?:judge|edge|test)\\.[A-Za-z0-9_.]+|LEGENDLITE_[A-Z0-9_]+)\"");

    /** Every property name the harness's sources write, -> the files that write it, measured 2026-12-02 (L1). The
     *  census's switches among them (H01 pct.audience and pct.channela.rules, H02 pct.channelb.rules, H04
     *  legend.edge.program.door, H05 legend.judge.mode) become the harness's one setting naming the door in L8; the
     *  rest are its lanes and measurements, kept (H03, H06, H07, H09, H10). A new name fails: a switch on who is asking
     *  is not added as a property (the one-edition finish line); a name that goes is unpinned in its change. The one
     *  planned addition is L8's: the harness's one setting naming the door ({@code legend.harness.door}, read by one
     *  class), which replaces H01, H02 and H04 in the same change; H05 is deleted (only {@code host} is accepted). */
    private static final Map<String, Integer> HARNESS_PROPERTIES = Map.ofEntries(
            Map.entry("LEGENDLITE_PCT_BACKEND", 1),
            Map.entry("LEGENDLITE_PCT_CLOUD_PROPERTIES", 1),
            Map.entry("LEGENDLITE_PROBE_CLOUD", 1),
            Map.entry("LEGENDLITE_PROBE_DATABASE", 1),
            Map.entry("legend.edge.activities", 1),
            Map.entry("legend.edge.answers", 1),
            Map.entry("legend.edge.cases", 1),
            Map.entry("legend.edge.channelb", 1),
            Map.entry("legend.edge.jars", 13),
            Map.entry("legend.edge.oneplan", 1),
            Map.entry("legend.edge.program.door", 1),
            Map.entry("legend.edge.purev1", 1),
            Map.entry("legend.edge.purev1.plantext", 1),
            Map.entry("legend.judge.host.log", 1),
            Map.entry("legend.judge.host.verdict", 1),
            Map.entry("legend.judge.ledger", 1),
            Map.entry("legend.judge.mode", 4),
            Map.entry("legend.test.current", 5),
            Map.entry("legend.test.id", 1),
            Map.entry("legend.test.jars", 2),
            Map.entry("legend.test.judge", 1),
            Map.entry("legend.test.lane", 1),
            Map.entry("pct.audience", 2),
            Map.entry("pct.channela.rules", 2),
            Map.entry("pct.channelb.judge", 1),
            Map.entry("pct.channelb.judgeSql", 2),
            Map.entry("pct.channelb.rules", 2),
            Map.entry("pct.channelb.twice", 1),
            Map.entry("pct.engine.suite", 1),
            Map.entry("pct.oracle.", 1),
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
            Map.entry("rcorpus.backend", 3),
            Map.entry("rcorpus.committed", 1),
            Map.entry("rcorpus.measured.out", 1),
            Map.entry("rcorpus.test", 2),
            Map.entry("rcorpus.tests", 2));

    @Test
    void everyHarnessPropertyIsPinned() {
        Map<String, Integer> measured = new TreeMap<>();
        for (Path file : com.legend.testing.Runfile.listed("legend.harness_sources")) {
            if (!file.toString().endsWith(".java")
                    || file.getFileName().toString().equals("SystemOneEditionFinishLineTest.java")) {
                // this guard's own file holds every name in its pin: it is not a harness that reads them
                continue;
            }
            String text;
            try {
                text = Files.readString(file);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            Set<String> inFile = new TreeSet<>();
            Matcher m = PROPERTY.matcher(text);
            while (m.find()) {
                inFile.add(m.group(1));
            }
            inFile.forEach(name -> measured.merge(name, 1, Integer::sum));
        }
        StringBuilder asPinned = new StringBuilder();
        measured.forEach((k, v) -> asPinned.append("            Map.entry(\"").append(k).append("\", ").append(v)
                .append("),\n"));
        assertEquals(new TreeMap<>(HARNESS_PROPERTIES), measured, "the harness's properties moved: a new one is a"
                + " switch by another road (the one-edition finish line, L1; L8 puts the harness behind one setting"
                + " naming the door); one that went is unpinned in its change. Each name -> the files that write it:\n"
                + asPinned);
    }
}
