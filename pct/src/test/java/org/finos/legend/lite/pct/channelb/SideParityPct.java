// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package org.finos.legend.lite.pct.channelb;

import com.legend.sideparity.SideParity;
import com.legend.testdoor.ExecuteOptions;
import com.legend.testplan.PlanningOptions;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Runs {@link SideParity} over every PCT test body channel B discovers, in its five suites, on the lane's database.
 *
 * <p>Each body is typed under lite's own setting and planned by lite's own test door, once under the host judge and
 * once under the database judge. Planning only. Run it by hand:
 * {@code bazel run //pct:side_parity_pct -- <an existing folder>}; it writes one file of sides a judge there
 * ({@code side-parity-pct-<judge>.tsv}) and prints each judge's counts. With
 * {@code -- explain <HOST|DATABASE> <a part of a test's name>} it prints the two plans of the bodies named instead.
 */
final class SideParityPct {

    private SideParityPct() {
    }

    /** Every side of every PCT body under {@code judge}; a body channel B declines or cannot resolve has no side. */
    static List<SideParity.Side> measure(PlanningOptions.JudgeMode judge) throws Exception {
        ExecuteOptions options = ChannelB.productOptions().withJudgeMode(judge);
        List<SideParity.Side> out = new ArrayList<>();
        ChannelB.BodyVisitor visitor = (fqn, ctx, resolved) -> out.addAll(SideParity.measure(fqn,
                ChannelB.typedAt(ctx, resolved, false), com.legend.testbackend.StorelessRuntime.RUNTIME, options));
        List<String> walls = new ArrayList<>();
        ChannelB.visiting(visitor, () -> ChannelBEssentialTest.runSuite(walls));
        ChannelB.visiting(visitor, () -> ChannelBGrammarTest.runSuite(walls));
        ChannelB.visiting(visitor, () -> ChannelBRelationTest.runSuite(walls));
        ChannelB.visiting(visitor, () -> ChannelBStandardTest.runSuite(walls));
        ChannelB.visiting(visitor, () -> ChannelBUnclassifiedTest.runSuite(walls));
        return out;
    }

    /** The two plans of every PCT body whose name holds {@code part}, under {@code judge}, in full. */
    static String explain(String part, PlanningOptions.JudgeMode judge) throws Exception {
        ExecuteOptions options = ChannelB.productOptions().withJudgeMode(judge);
        StringBuilder out = new StringBuilder();
        ChannelB.BodyVisitor visitor = (fqn, ctx, resolved) -> {
            if (fqn.contains(part)) {
                out.append(SideParity.explain(fqn, ChannelB.typedAt(ctx, resolved, false),
                        com.legend.testbackend.StorelessRuntime.RUNTIME, options));
            }
        };
        List<String> walls = new ArrayList<>();
        ChannelB.visiting(visitor, () -> ChannelBEssentialTest.runSuite(walls));
        ChannelB.visiting(visitor, () -> ChannelBGrammarTest.runSuite(walls));
        ChannelB.visiting(visitor, () -> ChannelBRelationTest.runSuite(walls));
        ChannelB.visiting(visitor, () -> ChannelBStandardTest.runSuite(walls));
        ChannelB.visiting(visitor, () -> ChannelBUnclassifiedTest.runSuite(walls));
        return out.toString();
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 3 && args[0].equals("explain")) {
            System.out.print(explain(args[2], PlanningOptions.JudgeMode.valueOf(args[1])));
            return;
        }
        if (args.length != 1 || !Files.isDirectory(Path.of(args[0]))) {
            throw new IllegalStateException("run it with bazel run //pct:side_parity_pct -- <an existing folder>, or"
                    + " -- explain <HOST|DATABASE> <a part of a test's name>");
        }
        for (PlanningOptions.JudgeMode judge : List.of(PlanningOptions.JudgeMode.HOST,
                PlanningOptions.JudgeMode.DATABASE)) {
            List<SideParity.Side> sides = measure(judge);
            Path file = Path.of(args[0], "side-parity-pct-" + judge.name().toLowerCase(java.util.Locale.ROOT)
                    + ".tsv");
            Files.write(file, sides.stream().map(SideParity.Side::line).toList());
            System.out.println("== " + judge + " judge, " + file);
            System.out.print(SideParity.summary(sides));
        }
    }
}
