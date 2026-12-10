// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.rcorpus;

import com.legend.Compiler;
import com.legend.doorparity.DoorParity;
import com.legend.doorparity.DoorParityPins;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * THE CORPUS'S DOOR-VERSUS-PRODUCT PLAN COMPARISON (A10 of step 8, part B, round 1; {@link DoorParity}): every
 * door-versus-product plan difference attributed to a named part of the door's style and pinned. The corpus's door is
 * legend-engine's tests' style, not legend-pure's; 926 bodies on DuckDB (1019 on H2) are refused and not compared.
 * every corpus body, as the corpus's runner admits it (the door's own entry, {@code HarnessDoor#admittedBody} for
 * {@code Harness.CORPUS}, as {@link LeanSqlCorpusTest} plans it, G11; a copy of it until 2026-12-04), planned with no database in its door's style
 * ({@code PureText.ENGINE_CONNECTION_DATA}, as the corpus's runner plans it: legend-engine's own tests' edition, the corpus's door) and in the product's, under
 * the host judge both. The bodies whose two plans differ where the door's edition does not explain it are pinned with
 * their parts in {@code rcorpus/door-parity-<lane>.tsv} ({@link DoorParityPins}): a new one fails, and so does one that
 * went away (re-pin with {@code bazel run //spec:update_door_parity_corpus_<lane> -- '<the date and the reason>'}, the
 * list read). The refusals' counts are held exactly; the other verdicts' counts are recorded.
 */
@Tag("heavy")
class DoorParityCorpusTest {

    /** The pins' file in the source tree, this lane's. */
    static String pins() {
        return "spec/src/test/resources/rcorpus/door-parity-" + MinimalCorpus.BACKEND.type().name().toLowerCase(
                java.util.Locale.ROOT) + ".tsv";
    }

    /** Every corpus body compared. */
    static List<DoorParity.Result> measure() throws IOException {
        MinimalCorpus corpus = new MinimalCorpus();
        // the door's planning parts for the corpus, from the one definition of the doors (L8, 2026-12-02: its style and
        // its SQL-text arm), at the corpus's default door always: its pins are that door's (the independent audit of L8,
        // finding 5: whatever door a lane names)
        com.legend.testdoor.ExecuteOptions door = com.legend.compat.Harness.CORPUS.byDefault()
                .dressed(options(), com.legend.compat.Harness.CORPUS);
        com.legend.testdoor.ExecuteOptions product = options();
        List<DoorParity.Result> out = new ArrayList<>();
        String only = System.getProperty("doorparity.only");
        for (com.legend.test.PureTests.TestCase t : corpus.tests()) {
            if (only != null && !t.fqn().contains(only)) {
                continue;
            }
            com.legend.TypedQuery admitted;
            com.legend.TypedQuery own;
            try {
                var resolved = Compiler.resolveQuery(List.copyOf(t.fn().body()), t.imports(), corpus.context());
                // admitted by the corpus's door itself, its one entry (2026-12-04: a copy of the door's admission
                // stood here and had drifted from it, as LeanSqlCorpusTest's had)
                admitted = com.legend.compat.Harness.CORPUS.byDefault().admittedBody(
                        Compiler.queryResolved(corpus.context(), resolved), com.legend.compat.Harness.CORPUS);
                own = Compiler.queryResolved(corpus.context(), resolved);
                admitted.body();
            } catch (RuntimeException e) {
                out.add(new DoorParity.Result(t.fqn(), DoorParity.Verdict.DOOR_REFUSES, List.of(), List.of(),
                        List.of(), e.getClass().getSimpleName()));
                continue;
            }
            out.add(DoorParity.compare(t.fqn(), admitted, own, MinimalCorpus.RUNTIME, door, product));
        }
        return out;
    }

    /** The corpus's planning options under the host judge, the product's style (a door's is given by
     *  {@code withStyle}): its resource store, as its run has, so a body that loads a CSV plans its load. The edge is
     *  {@code NoEdge.NONE}, as {@link LeanSqlCorpusTest} plans: the corpus's runner carries the compatibility edge
     *  ({@code MinimalCorpus}'s options, {@code CompatEdge}), which hears a run's appeals and plans no statement the
     *  proof compares (its appeal legs are the plan's extensions, uncompared: {@code DoorParity.UNCOMPARED}). */
    private static com.legend.testdoor.ExecuteOptions options() {
        return new com.legend.testdoor.ExecuteOptions(com.legend.testexecutionplan.NoEdge.NONE,
                com.legend.executionplan.DataStores.resources(Corpus.RELATIONAL.getParent().getParent()),
                java.util.Set.of()).withJudgeMode(com.legend.testplan.PlanningOptions.JudgeMode.HOST);
    }

    @Test
    void everyDoorVersusProductPlanDifferenceIsAttributedAndPinned() throws Exception {
        DoorParityPins.hold(measure(), DoorParityCorpusTest.class.getResourceAsStream(
                "/rcorpus/door-parity-" + MinimalCorpus.BACKEND.type().name().toLowerCase(java.util.Locale.ROOT)
                        + ".tsv"), pins(), "bazel run //spec:update_door_parity_corpus_<lane> -- '<the date and the reason>'");
    }

    /** {@code bazel run //spec:update_door_parity_corpus_<lane>}: the lane's pins and findings written again. */
    public static void main(String[] args) throws IOException {
        String workspace = System.getenv("BUILD_WORKSPACE_DIRECTORY");
        if (workspace == null || args.length != 1) {
            throw new IllegalStateException("run it with bazel run //spec:update_door_parity_corpus_<lane> -- '<the date"
                    + " and the reason>' (each pinning is justified, AGENTS.md: guard files move with a dated reason)");
        }
        long t0 = System.nanoTime();
        List<DoorParity.Result> results = measure();
        if (System.getProperty("doorparity.only") != null) {
            // a scoped run (a debugging aid): its results printed, the pins left alone
            results.forEach(r -> System.out.println(r.line()));
            System.out.println(DoorParityPins.findings(results));
            return;
        }
        DoorParityPins.write(results, Path.of(workspace, pins()), args[0]);
        System.out.println(DoorParityPins.summary(results) + " in " + (System.nanoTime() - t0) / 1_000_000 + " ms");
    }
}
