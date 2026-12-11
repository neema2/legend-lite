// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.equivalence;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;

/**
 * PARSER-EQUIVALENCE'S MEASURED RATCHET VALUES (Bazel workplan P2-16, decision D9 (b)): counts tests pinned by
 * hand-copied constants -- the mutant deck's size, the own-corpus elements matching the referee and rejected by it,
 * each by test file since 2026-12-09 -- measured by this
 * program into {@code ratchets.tsv} ({@code key<TAB>value}, sorted, a blank line between values since 2026-12-09). {@code //parser-equivalence:ratchets} runs it,
 * {@code bazel run //parser-equivalence:update_ratchets} writes the committed copy and {@code //:generated} fails when
 * it is stale; a test compares its live value with the committed one ({@link #measured}). Allowances (the per-host
 * and per-file pins) stay hand-owned in Java.
 *
 * <pre>
 *   PeRatchets &lt;output&gt;
 * </pre>
 */
public final class PeRatchets {

    private PeRatchets() {}

    /** The notes, dated, written into the file as comments above the values (AGENTS.md: a pin moves only with one).
     *  Since 2026-12-09 (the user: "We only want justification for bad changes") only a BAD move needs one: a test file's
     *  own-corpus matches down or gone, or its rejections up or new. Its note names the file's simple name and holds the
     *  date, and tools/guards/shrink_only.py (ratchet_moves; CI's shrink-only job) fails a bad move without one. A good
     *  move -- more matches, fewer rejections, the deck -- needs none: THE USER'S STANDING WORD, 2026-11-24 (relayed by
     *  the orchestrator, verbatim: "Int as float agree, parser bumps are always okay"). The single total's moves, 3090
     *  to 3462, each with its dated line until 2026-12-09, are in git (git log -p on ratchets.tsv). */
    static final java.util.List<String> HISTORY = java.util.List.of(
            "own_corpus.matched split by test file (2026-12-09, the contribution-friction fixes; the user, of a loose"
                    + " floor in its place: \"I really don't like the loosening of the guard\"): own_corpus.matched:<file>"
                    + " and own_corpus.rejected:<file>, each exact, one line a file with a blank line between, so two"
                    + " changes to different test files rarely meet; a bad move needs a dated line here naming the file",
            "own_corpus.rejected:src/test/java/com/legend/platform/ComparisonProvenanceTest.java 0 -> 1 (2026-12-10,"
                    + " heavy failures A1's follow-up): its model of functions generic over relations, lite's own grammar"
                    + " (legend-engine refuses a function's type parameters; S112), declared an extension host"
                    + " (OwnDialectCensusTest); the file's other 7 elements still match",
            "the Deephaven branch's test files' rejections, new against main (2026-12-10, main 8348b1f9 merged into"
                    + " claude/deephaven-3-browser, found by PR #204's shrink-only check: the branch kept only the"
                    + " total, split by file since main's 2026-12-09 change), each lite's own declared grammar that"
                    + " legend-engine refuses, kept on the user's word (docs/OWN_CORPUS_DECISIONS.md §15"
                    + " LITE-DESIGN-deephaven-backend, §16 LITE-DESIGN-lakehouse): DeephavenConnectionTest.java 0 -> 1"
                    + " and StressOnDeephaven.java 0 -> 1 (type: Deephaven, PreSharedKey; §15);"
                    + " KafkaConnectionTest.java 0 -> 1 (lite's own Kafka connection; §16);"
                    + " DataProductTest.java 0 -> 1 (###DataProduct, register data-product-shape; §16);"
                    + " LakehouseIngestTest.java 0 -> 2,"
                    + " src/test/java/com/legend/planner/DeploymentPlannerTest.java 0 -> 4, DuckDbIngestPlansTest.java"
                    + " 0 -> 1 and IngestTopicsTest.java 0 -> 1 (###Lakehouse ingests, a Deployment, lite's own Kafka,"
                    + " Files and Simulated connections; §16, OwnDialectCensusTest's extension hosts);"
                    + " src/test/java/com/legend/server/PureV1ApiTest.java 0 -> 2 (a Deephaven connection, §15, and a Kafka"
                    + " connection, §16)");

    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            throw new IllegalArgumentException("usage: PeRatchets <output>");
        }
        Map<String, Integer> out = new TreeMap<>();
        out.put("mutation.deck", MutationFuzzTest.deckSize());
        out.putAll(OwnCorpusLedgerDraft.diffs().byFile());
        StringBuilder text = new StringBuilder("# parser-equivalence's measured ratchet values (PeRatchets) --"
                + " regenerate: bazel run //parser-equivalence:update_ratchets\n");
        HISTORY.forEach(h -> text.append("# ").append(h).append('\n'));
        // a blank line between values (2026-12-09): git merges two changes to neighbouring lines only when an unchanged
        // line stands between them, and two changes to neighbouring test files' counts are the common pair
        String sep = "";
        for (Map.Entry<String, Integer> e : out.entrySet()) {
            text.append(sep).append(e.getKey()).append('\t').append(e.getValue()).append('\n');
            sep = "\n";
        }
        Files.writeString(Path.of(args[0]), text.toString(), StandardCharsets.UTF_8);
    }

    /** The committed file, read on first use only: the generator ({@link #main}) never reads it, so a damaged copy
     *  cannot block its own regeneration. */
    private static final class Committed {
        static final Map<String, Integer> VALUES = load();

        private static Map<String, Integer> load() {
            Map<String, Integer> m = new TreeMap<>();
            try (InputStream in = PeRatchets.class.getResourceAsStream("ratchets.tsv")) {
                if (in == null) {
                    throw new IllegalStateException("ratchets.tsv is not on the classpath -- bazel run //parser-equivalence:update_ratchets");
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
                                + " -- bazel run //parser-equivalence:update_ratchets");
                    }
                    m.put(kv[0], Integer.parseInt(kv[1]));
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return m;
        }
    }

    /** The committed values whose keys start with {@code prefix}, sorted. */
    static Map<String, Integer> measuredUnder(String prefix) {
        Map<String, Integer> out = new TreeMap<>();
        Committed.VALUES.forEach((k, v) -> {
            if (k.startsWith(prefix)) {
                out.put(k, v);
            }
        });
        return out;
    }

    /** The committed measured value for {@code key}. */
    static int measured(String key) {
        Integer v = Committed.VALUES.get(key);
        if (v == null) {
            throw new IllegalStateException("ratchets.tsv has no " + key
                    + " -- bazel run //parser-equivalence:update_ratchets");
        }
        return v;
    }
}
