// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.equivalence;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * THE OWN-CORPUS BYTE PARITY (upstream boundary batch 6, workstream F): every
 * Pure snippet our own tests embed (core / spec / pct, the same extraction the
 * mirror corpus uses) goes through the SAME positional byte comparison the
 * upstream corpus gets — the referee's element JSON against ours, element by
 * element ({@link ParserEquivalence#compare}). Until this test the own corpus
 * reached the referee for ACCEPTANCE only ({@link OwnCorpusConformanceTest});
 * the wire shape of what our tests write was pinned by 17 hand-copied JSON
 * strings in core, captured at engine 4.133.0 and re-derived by nothing.
 *
 * <p>The verdicts: every source the referee accepts and we parse must MATCH;
 * a DIFF is a row in {@code docs/own-corpus-protocol-diffs.tsv} with a reason
 * (shrink-only: a row that no longer diffs is stale and fails); PARSE_FAIL
 * and REFERENCE_REJECTED are counted, never silent (the mirror corpus
 * classifies the refusals). {@link OwnCorpusLedgerDraft} writes a DRAFT of the
 * ledger from the current diffs, reasons kept where the row survives and new rows
 * marked for a human ({@code bazel run //docs:draft_own_corpus_ledger}) — never
 * part of //:update_generated, because the reasons ARE the review.
 */
class OwnCorpusParityTest {

    /** The ledger, as the BUILD file passes it (-Dledger.own-corpus-protocol-diffs); read lazily, so a program that
     *  only calls {@link #readLedger(Path)} (OwnCorpusLedgerDraft, given the path) needs no such flag. */
    static Path ledger() {
        return com.legend.testing.ProgramPaths.file("ledger.own-corpus-protocol-diffs");
    }
    // THE MATCHES, EXACT, BY TEST FILE (2026-12-09, the contribution-friction fixes): each test file's MATCH and
    // REFERENCE_REJECTED counts are measured into ratchets.tsv (own_corpus.matched:<file>, own_corpus.rejected:<file>;
    // //parser-equivalence:update_ratchets, diff-tested in //:generated) and compared here exactly, so every element is
    // accounted for: a parser regression (a DIFF, a PARSE_FAIL), a test tree no longer read, a referee that rejects more.
    // One line a file, a blank line between, so two changes to different test files' models merge as text, except two
    // brand-new files sorting into one gap, or a new file beside another change's line (then: regenerate); until
    // 2026-12-09 one total (2292 on 2026-09-11 to 3462 on 2026-12-08) conflicted on every pair. A move is noted only
    // when it is bad (fewer matches, more rejections): PeRatchets.HISTORY, held by tools/guards/shrink_only.py.

    @Test
    @DisplayName("every own-corpus snippet the oracle accepts emits the oracle's bytes, element by element")
    void ownSnippetsMatchTheRefereeByteForByte() throws Exception {
        OwnCorpusLedgerDraft.Diffs pass = OwnCorpusLedgerDraft.diffs();
        Map<String, Integer> kinds = pass.kinds();
        Map<String, String> diffs = pass.diffs();
        int matched = pass.matched();
        System.out.println("[own-parity] " + kinds + " matched=" + matched + " diffs=" + diffs.size());
        Files.createDirectories(com.legend.testing.TestOutputs.dir());
        StringBuilder report = new StringBuilder();
        diffs.forEach((k, d) -> report.append(k).append('\t').append(d).append('\n'));
        Files.writeString(com.legend.testing.TestOutputs.file("own-corpus-protocol-diffs.txt"), report.toString());
        // the sources the reference parser rejected, and why: two runs whose matched counts differ by one diff here
        // to the source that flipped (a load-sensitive throw in the reference parse, the compiler line's reading)
        StringBuilder rejections = new StringBuilder();
        pass.rejected().forEach((k, d) -> rejections.append(k).append('\t').append(d.replace('\n', ' ')).append('\n'));
        Files.writeString(com.legend.testing.TestOutputs.file("own-corpus-reference-rejected.tsv"), rejections.toString());
        Map<String, String> ledger = readLedger();
        List<String> unledgered = new ArrayList<>();
        diffs.forEach((k, d) -> {
            if (!ledger.containsKey(k)) {
                unledgered.add(k + " — " + d);
            }
        });
        List<String> stale = new ArrayList<>();
        ledger.keySet().forEach(k -> {
            if (!diffs.containsKey(k)) {
                stale.add(k);
            }
        });
        assertEquals(List.of(), unledgered, "own-corpus protocol DIFFs not in the ledger (target/own-corpus-protocol-diffs.txt has"
                + " the JSON path of each; fix the emitter, or add the row WITH A REASON — a draft with every"
                + " current diff: bazel run //docs:draft_own_corpus_ledger)");
        assertEquals(List.of(), stale, "ledger rows that no longer diff — remove them (a stale row is a ledger lying)");
        List<String> parseFails = new ArrayList<>();
        pass.parseFails().forEach((k, d) -> parseFails.add(k + " — " + d));
        assertEquals(List.of(), parseFails, "own-corpus sources the referee reads and lite's parser cannot: fix the"
                + " parser (a PARSE_FAIL is a regression; until 2026-12-09 it showed only as a smaller match count)");
        Map<String, Integer> committed = new TreeMap<>(PeRatchets.measuredUnder("own_corpus.matched:"));
        committed.putAll(PeRatchets.measuredUnder("own_corpus.rejected:"));
        List<String> moved = new ArrayList<>();
        Set<String> keys = new TreeSet<>(committed.keySet());
        keys.addAll(pass.byFile().keySet());
        for (String k : keys) {
            if (!Objects.equals(committed.get(k), pass.byFile().get(k))) {
                moved.add(k + ": committed " + committed.get(k) + ", measured " + pass.byFile().get(k));
            }
        }
        assertEquals(List.of(), moved, "own-corpus elements moved, by test file -- a model that joined, left or"
                + " stopped matching, a test tree no longer read, or a referee that rejects more: bazel run"
                + " //parser-equivalence:update_ratchets, and say which in the commit");
    }

    static Map<String, String> readLedger() throws IOException {
        return readLedger(ledger());
    }

    static Map<String, String> readLedger(Path ledger) throws IOException {
        Map<String, String> out = new LinkedHashMap<>();
        if (!Files.exists(ledger)) {
            return out;
        }
        for (String line : Files.readAllLines(ledger, StandardCharsets.UTF_8)) {
            if (line.startsWith("#") || line.isBlank()) {
                continue;
            }
            String[] f = line.split("\t", 3);
            out.put(f[0], f.length > 2 ? f[2] : "");
        }
        return out;
    }

}
