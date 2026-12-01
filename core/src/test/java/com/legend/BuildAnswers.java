// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import java.util.Set;
import java.util.TreeSet;

/**
 * A build query's answer a guard reads: the file a system property names, one label a line (step 9's S6, count 8,
 * 2026-11-30: EdgeSeparationTest.buildFound until that guard left the core's tests for compatibility's system guards;
 * the core's ShippedArtifactRootsTest and it read the same answers).
 */
final class BuildAnswers {

    private BuildAnswers() {
    }

    /** The non-blank lines of the file {@code property} names, each trimmed. */
    static Set<String> lines(String property) {
        try {
            Set<String> out = new TreeSet<>();
            for (String l : java.nio.file.Files.readAllLines(com.legend.testing.Runfile.property(property))) {
                if (!l.isBlank()) {
                    out.add(l.trim());
                }
            }
            return out;
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }
}
