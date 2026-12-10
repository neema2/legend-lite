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
 * <li>2026-12-10, the heavy-failures program's C3 (the user's word, "C3 yes raise"): the price of a defined list order.
 * A side that is a one-row {@code UNNEST(<list>)} was numbered by its arrival ({@code ROW_NUMBER() OVER ()}), which
 * MariaDB's window filesort rotated (PCT channel B's zip tests, 2 runs in 4); it is now read from
 * {@code SqlSource.ListElements}, the list's elements with their places (DuckDB: {@code UNNEST(xs) WITH ORDINALITY}),
 * and its reader orders by the place. A list literal of written values is written uncompacted (it holds no NULL).
 * Only a list LITERAL is read so (a computed list keeps its unnest: H2 writes list functions only through the passes
 * that place a lone unnest; #179's round on b9afc1e1), which brought two suites below their old pins. {@code judge.chars}:
 * essential 667997 -> 666668 (-1329), grammar 364142 -> 362908 (-1234), relation 1162880 -> 1162954 (+74), standard
 * 728307 -> 728418 (+111), unclassified 75260 -> 75334 (+74). {@code judge.plan} (the node's JSON): essential 13234573
 * -> 13178821 (-55752), grammar 7413842 -> 7380073 (-33769), relation 21320443 -> 21320823 (+380), standard 12152587 ->
 * 12153155 (+568), unclassified 1502130 -> 1502506 (+376). Statements unchanged.</li>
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
        out.forEach((k, v) -> text.append(k).append('\t').append(v).append('\n'));
        Files.writeString(Path.of(args[0]), text.toString(), StandardCharsets.UTF_8);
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
