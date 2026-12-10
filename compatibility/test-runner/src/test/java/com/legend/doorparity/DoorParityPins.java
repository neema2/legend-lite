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
import java.util.TreeMap;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE PINS OF {@link DoorParity}'S COMPARISON: a file per suite and database. Its lines: a dated justification, the
 * verdicts' counts, then one line per body that is neither IDENTICAL nor refused (its test, verdict and the parts or
 * rows that account for it), sorted. What is HELD:
 * <ul>
 *   <li>every body that is FEWER, UNEXPLAINED or OBSERVER_MOVED, WITH the parts named: a new one fails, one
 *       that went away fails, and a held body whose parts change fails (a leak through a part not yet named in a body
 *       already held moves its pin; a second leak through a part already named does not: a gap, BURNDOWN's A10);</li>
 *   <li>the refusals' counts, exactly: DOOR_REFUSES and PRODUCT_REFUSES may not grow (the comparison's coverage
 *       cannot shrink in silence), and a shrink re-pins.</li>
 * </ul>
 * (EXPLAINED bodies, a difference the door's edition accounted for, were recorded for the reader until the one-edition
 * program's L5, 2026-12-03, when no planning of a door's differed by its edition any more; their table's rows until L4
 * deleted the table, 2026-12-02, and its STAMPS, an edition's difference with no row, held until then.) Beside the pins the
 * updater writes the findings
 * ({@code <pins>.findings.txt}): each held body's parts and where its two plans first differ, and every refusal grouped
 * by its first line, with the tests it holds.
 */
public final class DoorParityPins {

    private DoorParityPins() {
    }

    /** The verdicts' counts, in the verdicts' order. */
    public static Map<DoorParity.Verdict, Integer> counts(List<DoorParity.Result> results) {
        Map<DoorParity.Verdict, Integer> counts = new EnumMap<>(DoorParity.Verdict.class);
        for (DoorParity.Verdict v : DoorParity.Verdict.values()) {
            counts.put(v, 0);
        }
        for (DoorParity.Result r : results) {
            counts.merge(r.verdict(), 1, Integer::sum);
        }
        return counts;
    }

    /** The verdicts' counts as one line. */
    public static String summary(List<DoorParity.Result> results) {
        StringBuilder b = new StringBuilder("bodies=" + results.size());
        counts(results).forEach((v, n) -> b.append('\t').append(v).append('=').append(n));
        return b.toString();
    }

    /** Whether a verdict's bodies are held by the pins. */
    static boolean held(DoorParity.Verdict v) {
        return v == DoorParity.Verdict.UNEXPLAINED || v == DoorParity.Verdict.OBSERVER_MOVED
                || v == DoorParity.Verdict.FEWER;
    }

    /** Whether a verdict's bodies are listed. */
    static boolean listed(DoorParity.Verdict v) {
        return held(v);
    }

    /** The held lines of {@code lines}: a held verdict's test, verdict and parts. */
    private static TreeSet<String> heldOf(List<String> lines) {
        TreeSet<String> out = new TreeSet<>();
        for (String l : lines) {
            String[] f = l.split("\t", -1);
            if (f.length > 2 && !l.startsWith("#")) {
                if (held(DoorParity.Verdict.valueOf(f[1]))) {
                    out.add(f[0] + "\t" + f[1] + "\t" + f[2]);
                }
            }
        }
        return out;
    }

    /** The refusals' pinned counts of {@code lines}: the counts line's DOOR_REFUSES and PRODUCT_REFUSES. */
    private static Map<String, Integer> ceilingsOf(List<String> lines) {
        Map<String, Integer> out = new TreeMap<>();
        for (String l : lines) {
            if (l.startsWith("#bodies=")) {
                for (String field : l.substring(1).split("\t")) {
                    String[] kv = field.split("=");
                    if (kv[0].equals("DOOR_REFUSES") || kv[0].equals("PRODUCT_REFUSES")) {
                        out.put(kv[0], Integer.parseInt(kv[1]));
                    }
                }
            }
        }
        return out;
    }

    /** The pins' text for {@code results}, its first line {@code why}: the dated justification of this pinning. */
    public static String text(List<DoorParity.Result> results, String why) {
        TreeSet<String> lines = new TreeSet<>();
        for (DoorParity.Result r : results) {
            if (listed(r.verdict())) {
                lines.add(r.line());
            }
        }
        return "# DoorParity's pins (A10 of step 8): the counts, then each"
                + " held body (FEWER, UNEXPLAINED, OBSERVER_MOVED) with the parts that account for it; the"
                + " refusals' counts are ceilings\n# " + why + "\n#" + summary(results) + "\n"
                + String.join("\n", lines) + "\n";
    }

    /** The evidence: each held body with its parts and where its two plans first differ, then every refusal grouped
     *  by its first line. */
    public static String findings(List<DoorParity.Result> results) {
        StringBuilder b = new StringBuilder();
        for (DoorParity.Result r : results) {
            if (!held(r.verdict())) {
                continue;
            }
            b.append(r.test()).append('\t').append(r.verdict()).append('\t')
                    .append(String.join(",", r.explanations())).append('\n')
                    .append("    ").append(r.note().contains("beyond the style") ? r.note()
                            : DoorParity.firstDifference(r.door(), r.product())).append('\n');
        }
        Map<String, List<String>> refused = new TreeMap<>();
        for (DoorParity.Result r : results) {
            if (r.verdict() == DoorParity.Verdict.DOOR_REFUSES || r.verdict() == DoorParity.Verdict.PRODUCT_REFUSES) {
                String reason = r.note().replaceAll("[0-9a-f]{8}-[0-9a-f-]{27}", "<id>");
                refused.computeIfAbsent(r.verdict() + "\t" + (reason.length() > 200 ? reason.substring(0, 200)
                        : reason), k -> new ArrayList<>()).add(r.test());
            }
        }
        if (!refused.isEmpty()) {
            b.append("=== the refusals, by their first line (count, then the tests)\n");
            refused.entrySet().stream()
                    .sorted((x, y) -> x.getValue().size() != y.getValue().size()
                            ? Integer.compare(y.getValue().size(), x.getValue().size()) : x.getKey().compareTo(y.getKey()))
                    .forEach(e -> {
                        b.append(e.getValue().size()).append('\t').append(e.getKey()).append('\n');
                        e.getValue().forEach(t -> b.append("    ").append(t).append('\n'));
                    });
        }
        return b.toString();
    }

    /** {@code results} written to {@code file} under {@code why}, and their findings beside it. */
    public static void write(List<DoorParity.Result> results, Path file, String why) throws IOException {
        Files.writeString(file, text(results, why), StandardCharsets.UTF_8);
        Path findings = file.resolveSibling(file.getFileName() + ".findings.txt");
        String f = findings(results);
        if (f.isEmpty()) {
            Files.deleteIfExists(findings);
        } else {
            Files.writeString(findings, f, StandardCharsets.UTF_8);
        }
    }

    /** {@code results} held to the pins {@code pinned} (null where there is no file): the held bodies with their parts
     *  exactly, and the refusals' counts no higher than pinned. */
    public static void hold(List<DoorParity.Result> results, java.io.@com.legend.base.Nullable InputStream pinned,
            String pinsFile, String repin) throws IOException {
        List<String> was = new ArrayList<>();
        if (pinned != null) {
            try (InputStream in = pinned) {
                was.addAll(List.of(new String(in.readAllBytes(), StandardCharsets.UTF_8).split("\n")));
            }
        }
        TreeSet<String> now = heldOf(List.of(text(results, "").split("\n")));
        TreeSet<String> before = heldOf(was);
        TreeSet<String> added = new TreeSet<>(now);
        added.removeAll(before);
        TreeSet<String> gone = new TreeSet<>(before);
        gone.removeAll(now);
        StringBuilder evidence = new StringBuilder();
        for (DoorParity.Result r : results) {
            if (added.contains(r.test() + "\t" + r.verdict() + "\t" + String.join(",", r.explanations()))) {
                evidence.append(findings(List.of(r)));
            }
        }
        List<String> grown = new ArrayList<>();
        Map<DoorParity.Verdict, Integer> counts = counts(results);
        ceilingsOf(was).forEach((verdict, ceiling) -> {
            int n = counts.get(DoorParity.Verdict.valueOf(verdict));
            if (n != ceiling) {
                grown.add(verdict + " " + ceiling + " -> " + n);
            }
        });
        assertTrue(added.isEmpty() && gone.isEmpty() && grown.isEmpty(), "the door's plans left their pins ("
                + pinsFile + "; " + summary(results) + "):\n  new: " + String.join("\n       ", added)
                + "\n  gone: " + String.join("\n       ", gone)
                + "\n  refusals moved (a growth is coverage lost; a shrink re-pins): " + grown
                + "\n  (re-pin with " + repin + ", the list read and the reason dated)\n" + evidence);
    }
}
