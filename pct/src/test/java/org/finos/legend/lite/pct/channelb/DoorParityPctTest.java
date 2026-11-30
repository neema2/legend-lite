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
 * THE PROOF THAT LEGEND-PURE'S DOOR WRITES NO PRESENTATION SQL, ON PCT (A10 of step 8, part B, round 1;
 * {@link DoorParity}): every PCT test body channel B discovers, in its five suites, admitted as the compatibility rules'
 * run admits it (legend-pure's door: {@code UpstreamTestBodies.admittedForPure}, the print door's marks) and planned,
 * with no database, in legend-pure's style ({@code PureText.UPSTREAM}, channel B's) and in the product's, the host
 * judge both, on the lane's database (DuckDB unless {@code LEGENDLITE_PCT_BACKEND} names another). The bodies whose
 * plans differ where no row of legend-pure's table explains it are pinned in {@code channelb/door-parity-pct.tsv}
 * ({@link DoorParityPins}); re-pin with {@code bazel run //pct:update_door_parity_pct}, the list read.
 */
class DoorParityPctTest {

    /** The pins' file in the source tree. */
    static final String PINS = "pct/src/test/resources/org/finos/legend/lite/pct/channelb/door-parity-pct.tsv";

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
        ChannelB.visiting(visitor, () -> ChannelBEssentialTest.runSuite(walls));
        ChannelB.visiting(visitor, () -> ChannelBGrammarTest.runSuite(walls));
        ChannelB.visiting(visitor, () -> ChannelBRelationTest.runSuite(walls));
        ChannelB.visiting(visitor, () -> ChannelBStandardTest.runSuite(walls));
        ChannelB.visiting(visitor, () -> ChannelBUnclassifiedTest.runSuite(walls));
        return out;
    }

    @Test
    void legendPuresDoorWritesNoSqlItsRowsDoNotName() throws Exception {
        DoorParityPins.hold(measure(), DoorParityPctTest.class.getResourceAsStream("/org/finos/legend/lite/pct/channelb/door-parity-pct.tsv"),
                PINS, "bazel run //pct:update_door_parity_pct");
    }

    /** {@code bazel run //pct:update_door_parity_pct}: the pins and findings written again. */
    public static void main(String[] args) throws Exception {
        String workspace = System.getenv("BUILD_WORKSPACE_DIRECTORY");
        if (workspace == null) {
            throw new IllegalStateException("run it with bazel run //pct:update_door_parity_pct");
        }
        long t0 = System.nanoTime();
        List<DoorParity.Result> results = measure();
        DoorParityPins.write(results, Path.of(workspace, PINS));
        System.out.println(DoorParityPins.summary(results) + " in " + (System.nanoTime() - t0) / 1_000_000 + " ms");
    }
}
