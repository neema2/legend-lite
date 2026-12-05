// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.sql;

/** SPIKE ONLY (claude/spike-setup-sql-f4703r, never lands): every raw statement a plan sends, appended to the file
 *  {@code $SPIKE_CAPTURE} names, one line each: the running test, the site, the declared database, the statement with
 *  its newlines escaped. */
public final class SpikeCapture {

    private SpikeCapture() {
    }

    private static final String FILE = System.getenv("SPIKE_CAPTURE");

    public static boolean on() {
        return FILE != null;
    }

    public static synchronized void raw(String site, @com.legend.base.Nullable String writtenFor, String statement) {
        if (FILE == null) {
            return;
        }
        String test = System.getProperty("legend.test.current", "");
        String line = test + "\t" + site + "\t" + writtenFor + "\t"
                + statement.replace("\\", "\\\\").replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t") + "\n";
        try {
            java.nio.file.Files.writeString(java.nio.file.Path.of(FILE), line,
                    java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND);
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }
}
