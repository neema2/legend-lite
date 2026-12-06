// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package org.finos.legend.lite.pct.channelb;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Map;
import java.util.LinkedHashMap;
import java.util.List;

/**
 * PCT'S MEASURED RATCHET VALUES (Bazel workplan P2-16, decision D9 (b)): each Channel B suite's discovery count, which
 * its test pinned by a hand-copied constant, measured by running the suite into {@code ratchets.tsv}
 * ({@code key<TAB>value}, one fixed order: the PCT module carries no comparison machinery, PctDisciplineTest). {@code //pct:ratchets} runs it -- manual, like the suites' cost: it compiles the
 * platform once per suite -- and {@code bazel run //pct:update_ratchets} writes the committed copy. Each Channel B test
 * compares its live discovery with the committed value, so gate 9 fails when the file is stale. Pass floors and
 * divergence ceilings stay hand-owned in the tests.
 *
 * <p>PIN MOVES (the file is generated whole, so a move's dated note is kept here, AGENTS.md's guard-file rule):
 * <ul>
 * <li>2026-12-04, {@code channel_b.essential.judge.chars} 667950 -> 667997 (+47): C10 ({@code 0784e1c}, "a list prints
 * [a, b] in every edition", register S466). One test grew, {@code toString::testPairCollectionToString} (1070 -> 1117
 * characters, one statement): a Pair's list-valued {@code second} is printed
 * {@code concat('[', coalesce(list_aggregate(CAST(x AS VARCHAR[]), 'string_agg', ', '), ''), ']')} where it was a JSON
 * cast. DuckDB's shorter {@code array_to_string(x, sep)} was tried first and dropped: it answers {@code ''} where
 * {@code list_aggregate(x, 'string_agg', sep)} answers NULL for an empty list (DuckDB 1.5.6). The user's word: "Size
 * pin is fine" (the user, 2026-12-04).</li>
 * <li>2026-12-04, {@code channel_b.essential.judge.plan} 13233727 -> 13234573 (+846): the same C10 change and the same
 * one test, {@code toString::testPairCollectionToString} (its verdict step's plan JSON 20332 -> 21178), measured per test
 * at {@code 4b82c42} and {@code 0784e1c}. It was hidden behind the chars pin, which the test checks first. All 846 are
 * in that one fused step: its statement's text (+47) and the same query's typed tree (+799: seven more nodes, each
 * carrying its type). Put to the user as its own decision, with that explanation; the user's word: "Yes to 7" (the
 * user, 2026-12-04; decision 7 of the list put to them that day).</li>
 * </ul>
 *
 * <pre>
 *   PctRatchets &lt;output&gt;
 * </pre>
 */
public final class PctRatchets {

    private PctRatchets() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            throw new IllegalArgumentException("usage: PctRatchets <output>");
        }
        Map<String, Integer> out = new LinkedHashMap<>();
        // E-5d: each suite's judge statements and characters under BOTH, planned as the suite runs -- under lite's own
        // rules, the LITE-PCT lane's (since A4 of the compatibility program, stage A ratified by the user 2026-11-19:
        // the host judge is the only judge in compatibility, so the compatibility rules plan no database-judge
        // statement to measure); the user's ruling of 2026-11-19 ~20:05, "Keep judge yes and rebase": kept, re-based at
        // the merged batch's numbers, shrink-only from here). Set before ChannelB is first read: its rules are read
        // once, at its class's initialisation (lite's own door: the harness's one setting since L8, 2026-12-02)
        System.setProperty(com.legend.compat.HarnessDoor.PROPERTY, com.legend.compat.HarnessDoor.LITE.value());
        System.setProperty("pct.channelb.judgeSql", "true");
        out.put("channel_b.essential.discovered", ChannelBEssentialTest.runSuite(new ArrayList<>()).size());
        judge(out, "essential");
        out.put("channel_b.grammar.discovered", ChannelBGrammarTest.runSuite(new ArrayList<>()).size());
        judge(out, "grammar");
        out.put("channel_b.relation.discovered", ChannelBRelationTest.runSuite(new ArrayList<>()).size());
        judge(out, "relation");
        out.put("channel_b.standard.discovered", ChannelBStandardTest.runSuite(new ArrayList<>()).size());
        judge(out, "standard");
        out.put("channel_b.unclassified.discovered", ChannelBUnclassifiedTest.runSuite(new ArrayList<>()).size());
        judge(out, "unclassified");
        StringBuilder text = new StringBuilder("# pct's measured ratchet values (PctRatchets) -- regenerate: bazel run"
                + " //pct:update_ratchets\n");
        Map<String, List<String>> notes = notes();
        out.forEach((k, v) -> {
            notes.getOrDefault(k, List.of()).forEach(n -> text.append(n).append('\n'));
            text.append(k).append('\t').append(v).append('\n');
        });
        Files.writeString(Path.of(args[0]), text.toString(), StandardCharsets.UTF_8);
    }

    /** The committed file's notes -- each {@code #} line after its header, kept before the key it stood before: a pin
     *  raised on the user's word carries its dated note there (2026-12-06), and a regeneration keeps it. Read leniently,
     *  the notes alone (no file, no notes), so a damaged copy still cannot block its own regeneration. */
    private static Map<String, List<String>> notes() {
        Map<String, List<String>> notes = new LinkedHashMap<>();
        try (InputStream in = PctRatchets.class.getResourceAsStream("ratchets.tsv")) {
            if (in == null) {
                return notes;
            }
            List<String> pending = new ArrayList<>();
            boolean header = true;
            for (String line : new String(in.readAllBytes(), StandardCharsets.UTF_8).split("\n")) {
                if (line.startsWith("#")) {
                    if (!header) {
                        pending.add(line);
                    }
                } else if (!line.isBlank()) {
                    notes.put(line.split("\t", -1)[0], List.copyOf(pending));
                    pending.clear();
                }
                header = false;
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return notes;
    }

    /** The judge SQL the suite just run summed (E-5d), as its two pins. */
    private static void judge(Map<String, Integer> out, String suite) {
        long[] j = ChannelB.judgeSql();
        out.put("channel_b." + suite + ".judge.statements", Math.toIntExact(j[0]));
        out.put("channel_b." + suite + ".judge.chars", Math.toIntExact(j[1]));
        out.put("channel_b." + suite + ".judge.plan", Math.toIntExact(j[2]));
    }

    /** The committed file, read on first use only: the generator ({@link #main}) never reads it, so a damaged copy
     *  cannot block its own regeneration. */
    private static final class Committed {
        static final Map<String, Integer> VALUES = load();

        private static Map<String, Integer> load() {
            Map<String, Integer> m = new LinkedHashMap<>();
            try (InputStream in = PctRatchets.class.getResourceAsStream("ratchets.tsv")) {
                if (in == null) {
                    throw new IllegalStateException("ratchets.tsv is not on the classpath -- bazel run //pct:update_ratchets");
                }
                int n = 0;
                for (String line : new String(in.readAllBytes(), StandardCharsets.UTF_8).split("\n")) {
                    n++;
                    if (line.isBlank() || line.startsWith("#")) {
                        continue;
                    }
                    String[] kv = line.split("\t", -1);
                    if (kv.length != 2 || !kv[1].matches("-?\\d+")) {
                        throw new IllegalStateException("ratchets.tsv line " + n + " is no key<TAB>integer: " + line
                                + " -- bazel run //pct:update_ratchets");
                    }
                    m.put(kv[0], Integer.parseInt(kv[1]));
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return m;
        }
    }

    /** The committed measured value for {@code key}. */
    static int measured(String key) {
        Integer v = Committed.VALUES.get(key);
        if (v == null) {
            throw new IllegalStateException("ratchets.tsv has no " + key + " -- bazel run //pct:update_ratchets");
        }
        return v;
    }
}
