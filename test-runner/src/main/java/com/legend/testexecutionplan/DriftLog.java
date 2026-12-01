// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexecutionplan;

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * THROWAWAY MEASUREMENT PROBE (the drift probe, 2026-12-01; never landed): TSV rows of what an assert's side yields on
 * its judge's lane beside what the product answers for the same expression, and the asserts that skip the function they
 * name. Off unless {@code LL_DRIFT} is set. Rows go to {@code $TEST_UNDECLARED_OUTPUTS_DIR/drift.tsv} under Bazel, else
 * to the path {@code LL_DRIFT} names (when it is not "1"), else to stderr. JDK only.
 */
public final class DriftLog {

    private DriftLog() {
    }

    public static final String SWITCH = System.getenv("LL_DRIFT");
    public static final boolean ON = SWITCH != null && !SWITCH.isEmpty();

    public static final String HEADER = String.join("\t", "body", "judge", "assert", "role", "flags", "outcome",
            "laneSql", "productSql", "sqlEqual", "laneAnswer", "productAnswer");

    private static final class Sink {
        static final PrintWriter OUT = open();

        private static PrintWriter open() {
            String dir = System.getenv("TEST_UNDECLARED_OUTPUTS_DIR");
            Path path = dir != null ? Path.of(dir, "drift.tsv") : "1".equals(SWITCH) ? null : Path.of(SWITCH);
            if (path == null) {
                return new PrintWriter(System.err, true, StandardCharsets.UTF_8);
            }
            try {
                boolean fresh = !Files.exists(path) || Files.size(path) == 0;
                PrintWriter w = new PrintWriter(Files.newBufferedWriter(path, StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND), true);
                if (fresh) {
                    w.println(HEADER);
                }
                return w;
            } catch (IOException e) {
                throw new IllegalStateException("drift sink " + path, e);
            }
        }
    }

    /** The body being run: the test lanes' current test, else the census's attribution. */
    public static String body() {
        String t = System.getProperty("legend.test.current");
        return t != null ? t : com.legend.base.Attribution.now();
    }

    /** One row: each cell escaped (tabs, newlines) and cut to 300 characters. */
    public static synchronized void row(@com.legend.base.Nullable String judge, @com.legend.base.Nullable String assertName, @com.legend.base.Nullable String role, @com.legend.base.Nullable String flags,
            @com.legend.base.Nullable String outcome, @com.legend.base.Nullable String laneSql, @com.legend.base.Nullable String productSql, @com.legend.base.Nullable String sqlEqual, @com.legend.base.Nullable String laneAnswer,
            @com.legend.base.Nullable String productAnswer) {
        if (!ON) {
            return;
        }
        Sink.OUT.println(String.join("\t", cell(body()), cell(judge), cell(assertName), cell(role), cell(flags),
                cell(outcome), cell(laneSql), cell(productSql), cell(sqlEqual), cell(laneAnswer), cell(productAnswer)));
    }

    /** A skip row (an assert that does not run the function it names), counted at planning. */
    public static void skip(String judge, String assertName, String kind, String detail) {
        row(judge, assertName, "skip", kind, "skip", detail, "", "", "", "");
    }

    static String cell(@com.legend.base.Nullable String s) {
        if (s == null) {
            return "";
        }
        String t = s.replace("\\", "\\\\").replace("\t", "\\t").replace("\r", "\\r").replace("\n", "\\n");
        return t.length() > 300 ? t.substring(0, 297) + "..." : t;
    }
}
