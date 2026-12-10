// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package org.finos.legend.lite.pct.channelb;

import com.legend.doorparity.DoorParity;
import com.legend.doorparity.DoorParityPins;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * LEGEND-PURE'S DOOR-VERSUS-PRODUCT PLAN COMPARISON, ON PCT (A10 of step 8, part B, round 1; {@link DoorParity}): every
 * door-versus-product plan difference attributed to a named part of the door's style and pinned -- every PCT test body channel B discovers, in its five suites, admitted as the compatibility rules'
 * run admits it (legend-pure's door: {@code UpstreamTestBodies.admittedForPure}, the print door's marks) and planned,
 * with no database, in legend-pure's style ({@code PureText.ENGINE_CONNECTION_DATA}, channel B's) and in the product's, the host
 * judge both, on the lane's database (DuckDB unless {@code LEGENDLITE_PCT_BACKEND} names another). The bodies whose
 * plans differ where no row of legend-pure's table explains it are pinned in {@code channelb/door-parity-pct-<backend>.tsv}
 * ({@link DoorParityPins}); re-pin with {@code bazel run //pct:update_door_parity_pct}, the list read.
 */
class DoorParityPctTest {

    /** The pins' file of this lane's database (LEGENDLITE_PCT_BACKEND, the platform's when unset), in the source tree
     *  and as a resource. */
    static String pinsResource() {
        return "/org/finos/legend/lite/pct/channelb/door-parity-pct-"
                + org.finos.legend.lite.pct.extension.PctBackend.name() + ".tsv";
    }

    static String pins() {
        return "pct/src/test/resources" + pinsResource();
    }

    /** Every PCT body of the five suites compared. */
    static List<DoorParity.Result> measure() throws Exception {
        List<DoorParity.Result> out = new ArrayList<>();
        ChannelB.BodyVisitor visitor = (fqn, ctx, resolved) -> {
            com.legend.TypedQuery door;
            try {
                door = ChannelB.typedAt(ctx, resolved, true);
                door.body();
            } catch (RuntimeException e) {
                out.add(new DoorParity.Result(fqn, DoorParity.Verdict.DOOR_REFUSES, List.of(), List.of(), List.of(),
                        e.getClass().getSimpleName()));
                return;
            }
            out.add(DoorParity.compare(fqn, door, ChannelB.typedAt(ctx, resolved, false),
                    com.legend.testbackend.StorelessRuntime.RUNTIME, ChannelB.doorOptions(), ChannelB.productOptions()));
        };
        List<String> walls = new ArrayList<>();
        List<ChannelB.Outcome> outcomes = new ArrayList<>();
        outcomes.addAll(ChannelB.visiting(visitor, () -> ChannelBEssentialTest.runSuite(walls)));
        outcomes.addAll(ChannelB.visiting(visitor, () -> ChannelBGrammarTest.runSuite(walls)));
        outcomes.addAll(ChannelB.visiting(visitor, () -> ChannelBRelationTest.runSuite(walls)));
        outcomes.addAll(ChannelB.visiting(visitor, () -> ChannelBStandardTest.runSuite(walls)));
        outcomes.addAll(ChannelB.visiting(visitor, () -> ChannelBUnclassifiedTest.runSuite(walls)));
        // a body channel B declines, or whose resolution fails, reaches no visitor: counted as the door's refusal
        // (the audit of 2026-12-01: until then it left the proof in silence)
        for (ChannelB.Outcome o : outcomes) {
            if (o.status() != ChannelB.Status.PASS) {
                out.add(new DoorParity.Result(o.testFqn(), DoorParity.Verdict.DOOR_REFUSES, List.of(), List.of(),
                        List.of(), "channel B " + o.status() + ": " + o.detail()));
            }
        }
        return out;
    }

    @Test
    void everyDoorVersusProductPlanDifferenceIsAttributedAndPinned() throws Exception {
        DoorParityPins.hold(measure(), DoorParityPctTest.class.getResourceAsStream(pinsResource()), pins(),
                "bazel run //pct:update_door_parity_pct -- '<the date and the reason>'");
    }

    /** {@code bazel run //pct:update_door_parity_pct}: the pins and findings written again. */
    public static void main(String[] args) throws Exception {
        String workspace = System.getenv("BUILD_WORKSPACE_DIRECTORY");
        if (workspace == null || args.length != 1) {
            throw new IllegalStateException("run it with bazel run //pct:update_door_parity_pct -- '<the date and the"
                    + " reason>' (each pinning is justified, AGENTS.md: guard files move with a dated reason)");
        }
        long t0 = System.nanoTime();
        List<DoorParity.Result> results = measure();
        DoorParityPins.write(results, Path.of(workspace, pins()), args[0]);
        System.out.println(DoorParityPins.summary(results) + " in " + (System.nanoTime() - t0) / 1_000_000 + " ms");
    }
}
