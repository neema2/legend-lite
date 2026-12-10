// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.rcorpus;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * How an accepted failure's message is pinned and matched (the honest-verdicts build's part 3 and its audit, 1e and S5,
 * 2026-12-05): the whole message, its per-run ids and its line breaks normalized and nothing else; a witness of lite's
 * own SQL text pins upstream's side and the kind of the difference.
 */
class AcceptedWitnessTest {

    @Test
    void whiteSpaceInsideALineStillCounts() {
        assertNotEquals(MinimalCorpusTest.pinnedMessage("actual: | |"), MinimalCorpusTest.pinnedMessage("actual: ||"));
        assertNotEquals(MinimalCorpusTest.pinnedMessage("a  b"), MinimalCorpusTest.pinnedMessage("a b"));
    }

    @Test
    void lineBreaksAndTheFramesIndentationAreOneMark() {
        assertEquals("expected:<NL>a<NL>b", MinimalCorpusTest.pinnedMessage("expected:\n   a  \r\n\tb\n"));
        assertEquals("x @_ <id>", MinimalCorpusTest.pinnedMessage(
                "x @_0030heh 123e4567-e89b-12d3-a456-426614174000"));
    }

    @Test
    void aWitnessOfOurSqlTextPinsUpstreamsSideAndTheKind() {
        String witness = "AssertFailed: expected: \"select 1\", " + MinimalCorpusTest.OUR_SQL_TEXT;
        assertTrue(MinimalCorpusTest.witnessed("AssertFailed: expected: \"select 1\", actual: \"WITH t AS (SELECT 1)\"",
                witness));
        assertTrue(MinimalCorpusTest.witnessed("AssertFailed: expected: \"select 1\", actual: \"SELECT 2\"", witness));
        // upstream's side moved: not witnessed
        assertFalse(MinimalCorpusTest.witnessed("AssertFailed: expected: \"select 2\", actual: \"SELECT 2\"", witness));
        // our side is no SQL text (an error, a value): not witnessed
        assertFalse(MinimalCorpusTest.witnessed("AssertFailed: expected: \"select 1\", actual: \"[1, 2]\"", witness));
        // a plain witness is matched whole
        assertFalse(MinimalCorpusTest.witnessed("a b", "a  b"));
        assertTrue(MinimalCorpusTest.witnessed("a b", "a b"));
    }
}
