// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.testing.SourceFiles;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * THE WRITERS' CARRIAGE GUARD OVER THE WHOLE SYSTEM (step 9's S6, count 8, 2026-11-30): the core's {@link WriterCarriageGuardTest} reads the core alone
 * (its target declares the core's sources and jars), and its rows that named a class or file of the test runner or of
 * compatibility moved here with their dated notes -- a path move, no row re-valued. This subclass adds them and
 * inherits every check, run by compatibility's guard target over the system's sources (the core's, the test runner's
 * and compatibility's), so nothing is read less than before the move.
 */
class SystemWriterCarriageGuardTest extends WriterCarriageGuardTest {

    private static final String MOVED = "moved from the core's WriterCarriageGuardTest by step 9's S6, count 8, 2026-11-30: a path move";

    /** Compatibility's writers ({@value #MOVED}). */
    @Override
    List<Path> moreWriters() {
        List<Path> more = new ArrayList<>(super.moreWriters());
        // track Z, 2026-10-29 (the final audit's finding 2): the service test runner spelled a program's last side
        // itself; since door 1 (2026-10-29) it reads its answer from the boundary's writers -- scanned here with an
        // empty register so that it never spells a cell again
        // (2026-11-26, the edition program's step 9, slice 1: the runner and its writer are test machinery, in the edge's harness root
        // core/src/edge_harness; the two paths move with their files, still scanned)
        more.add(SourceFiles.file("compatibility/test-runner/src/main/java/com/legend/compat/ServiceTestRunner.java"));
        // legend-engine's PURE_TDSOBJECT writer, moved from result/ to the edge with its runner (D1.4, 2026-11-15)
        more.add(SourceFiles.file("compatibility/test-runner/src/main/java/com/legend/compat/TdsObjectsWriter.java"));
        // the collector and its rows, scanned under the core's result/ and exec/ until they left for the test runner
        // (step 9's S11): scanned where they stand (2026-12-01, the final audit of step 9, S1)
        more.add(SourceFiles.file("test-runner/src/main/java/com/legend/testexec/Collector.java"));
        more.add(SourceFiles.file("test-runner/src/main/java/com/legend/testexec/Rows.java"));
        return more;
    }
}
