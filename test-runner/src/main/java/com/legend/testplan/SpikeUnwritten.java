// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * SPIKE MEASURE ONLY (piece 2A's spike, 2026-12-05; never for landing): one row per host side the written road did
 * not write, and why, appended to {@code $LEGEND_SPIKE_VERDICTS.unwritten} (nothing where the variable is unset). The
 * test is the one the corpus names running ({@code legend.test.current}).
 */
final class SpikeUnwritten {

    private static final @com.legend.base.Nullable String FILE = System.getenv("LEGEND_SPIKE_VERDICTS");

    private SpikeUnwritten() {
    }

    static void note(String assertName, String reason) {
        String file = FILE;
        if (file == null || file.isEmpty()) {
            return;
        }
        String row = System.getProperty("legend.test.current", "?") + "\t" + assertName + "\t" + reason + "\n";
        synchronized (SpikeUnwritten.class) {
            try {
                Files.writeString(Path.of(file + ".unwritten"), row, StandardCharsets.UTF_8, StandardOpenOption.CREATE,
                        StandardOpenOption.APPEND);
            } catch (IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        }
    }
}
