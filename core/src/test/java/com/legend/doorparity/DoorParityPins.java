// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.doorparity;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE PINS OF {@link DoorParity}'S PROOF: a file per suite and database, its first line the verdicts' counts, then
 * one line per body that is not IDENTICAL (its test, verdict and explanations), sorted. What is HELD is the set of
 * bodies a door's SQL differs on where no row names it ({@code UNEXPLAINED}) and of bodies whose observation moved
 * the plan ({@code OBSERVER_MOVED}): a new one fails, and so does one that went away (re-pinned, the list read). The
 * counts and the other lines are recorded, for the reader. Beside the pins, the updater writes the unexplained
 * bodies' two plans' statements ({@code <pins>.findings.txt}), the evidence a finding is read from.
 */
public final class DoorParityPins {

    private DoorParityPins() {
    }

    /** The verdicts' counts, in the verdicts' order. */
    public static String summary(List<DoorParity.Result> results) {
        Map<DoorParity.Verdict, Integer> counts = new EnumMap<>(DoorParity.Verdict.class);
        for (DoorParity.Verdict v : DoorParity.Verdict.values()) {
            counts.put(v, 0);
        }
        for (DoorParity.Result r : results) {
            counts.merge(r.verdict(), 1, Integer::sum);
        }
        StringBuilder b = new StringBuilder("bodies=" + results.size());
        counts.forEach((v, n) -> b.append('\t').append(v).append('=').append(n));
        return b.toString();
    }

    /** Whether a verdict is held by the pins. */
    static boolean held(DoorParity.Verdict v) {
        return v == DoorParity.Verdict.UNEXPLAINED || v == DoorParity.Verdict.OBSERVER_MOVED;
    }

    /** The held lines of {@code lines}: a held verdict's test and verdict alone. */
    private static TreeSet<String> heldOf(List<String> lines) {
        TreeSet<String> out = new TreeSet<>();
        for (String l : lines) {
            String[] f = l.split("\t", -1);
            if (f.length > 1 && !l.startsWith("#")) {
                try {
                    if (held(DoorParity.Verdict.valueOf(f[1]))) {
                        out.add(f[0] + "\t" + f[1]);
                    }
                } catch (IllegalArgumentException notAVerdict) {
                    // the counts' line
                }
            }
        }
        return out;
    }

    /** The pins' text for {@code results}. */
    public static String text(List<DoorParity.Result> results) {
        TreeSet<String> lines = new TreeSet<>();
        for (DoorParity.Result r : results) {
            if (r.verdict() != DoorParity.Verdict.IDENTICAL) {
                lines.add(r.line());
            }
        }
        return "# DoorParity's pins (A10 of step 8): the counts, then each body that is not IDENTICAL; the UNEXPLAINED"
                + " and OBSERVER_MOVED bodies are held\n" + "#" + summary(results) + "\n" + String.join("\n", lines)
                + "\n";
    }

    /** The unexplained bodies' two plans' statements, the findings' evidence. */
    public static String findings(List<DoorParity.Result> results) {
        StringBuilder b = new StringBuilder();
        for (DoorParity.Result r : results) {
            if (!held(r.verdict())) {
                continue;
            }
            b.append("=== ").append(r.test()).append('\t').append(r.verdict()).append('\t')
                    .append(String.join(",", r.explanations())).append('\t').append(r.note()).append('\n');
            int n = Math.max(r.door().size(), r.product().size());
            for (int i = 0; i < n; i++) {
                String d = i < r.door().size() ? r.door().get(i) : "<none>";
                String p = i < r.product().size() ? r.product().get(i) : "<none>";
                if (d.equals(p)) {
                    b.append("--- statement ").append(i).append(": the same\n");
                    continue;
                }
                b.append("--- statement ").append(i).append(", the door's:\n").append(d).append('\n')
                        .append("--- statement ").append(i).append(", the product's:\n").append(p).append('\n');
            }
        }
        return b.toString();
    }

    /** {@code results} written to {@code file}, and their findings beside it. */
    public static void write(List<DoorParity.Result> results, Path file) throws IOException {
        Files.writeString(file, text(results), StandardCharsets.UTF_8);
        Path findings = file.resolveSibling(file.getFileName() + ".findings.txt");
        String f = findings(results);
        if (f.isEmpty()) {
            Files.deleteIfExists(findings);
        } else {
            Files.writeString(findings, f, StandardCharsets.UTF_8);
        }
    }

    /** {@code results} held to the pins {@code pinned} (null where there is no file): the held bodies exactly. */
    public static void hold(List<DoorParity.Result> results, java.io.@com.legend.base.Nullable InputStream pinned,
            String pinsFile, String repin) throws IOException {
        List<String> was = new ArrayList<>();
        if (pinned != null) {
            try (InputStream in = pinned) {
                was.addAll(List.of(new String(in.readAllBytes(), StandardCharsets.UTF_8).split("\n")));
            }
        }
        TreeSet<String> now = heldOf(List.of(text(results).split("\n")));
        TreeSet<String> before = heldOf(was);
        TreeSet<String> added = new TreeSet<>(now);
        added.removeAll(before);
        TreeSet<String> gone = new TreeSet<>(before);
        gone.removeAll(now);
        StringBuilder evidence = new StringBuilder();
        for (DoorParity.Result r : results) {
            if (added.contains(r.test() + "\t" + r.verdict())) {
                evidence.append(findings(List.of(r)));
            }
        }
        assertTrue(added.isEmpty() && gone.isEmpty(), "the door's SQL differs from the product's where no row of its"
                + " table names it (" + pinsFile + "; " + summary(results) + "):\n  new: " + String.join("\n       ",
                        added) + "\n  gone (re-pin, " + repin + "): " + String.join("\n       ", gone) + "\n"
                + evidence);
    }
}
