// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

/** legend-engine's keys of a graph's JSON ({@link Presenter#engineKeys}), re-spelled at its door from the call as Pure writes it (census C06 of the
 *  one-edition program, 2026-12-03). The expected texts are legend-engine's own goldens: the relational corpus's
 *  {@code testGraphFetchMilestoning.pure}, {@code testInlineEmbeddedNested.pure} and the router printer's arms for a
 *  String and a variable ({@code meta::pure::router::printer::asString}). */
class PresenterGraphKeysTest {

    @Test
    void eachArgumentAsLegendEngineSpellsIt() {
        assertEquals("synonyms(2023-10-15T00:00:00+0000)", Presenter.engineKey("synonyms(%2023-10-15T00:00:00)"));
        assertEquals("product(2019-08-26T00:00:00.000000000+0000)",
                Presenter.engineKey("product(%2019-08-26T00:00:00.000000000)"));
        assertEquals("unit(2022-10-20T23:59:59+0000)", Presenter.engineKey("unit(%2022-10-20T23:59:59)"));
        assertEquals("product(2015-08-20)", Presenter.engineKey("product(%2015-08-20)"));
        assertEquals("at(2023-10-15T10:30+0000)", Presenter.engineKey("at(%2023-10-15T10:30)"));
        assertEquals("byName('Smith')", Presenter.engineKey("byName('Smith')"));
        assertEquals("byName('O'Brien, a\\b')", Presenter.engineKey("byName('O\\'Brien, a\\\\b')"));
        assertEquals("classification($bd)", Presenter.engineKey("classification($bd)"));
        assertEquals("between(2020-01-01, 3, true, 'x%y', 2020-01-01T00:00:00+0000)",
                Presenter.engineKey("between(%2020-01-01, 3, true, 'x%y', %2020-01-01T00:00:00)"));
    }

    @Test
    void aKeyWithNoArgumentToReSpellIsAsWritten() {
        for (String k : new String[] {"name", "initials()", "fullName(false)", "top(3)", "classification($bd)",
                "division"}) {
            assertSame(k, Presenter.engineKey(k));
        }
    }

    @Test
    void eachKeyIsReSpelledAndNothingElse() {
        String json = "[{\"id\":2,\"name\":\"synonyms(%2023-10-15T00:00:00)\","
                + "\"synonyms(%2023-10-15T00:00:00)\" : [{\"synonym\":\"GS-Mod-S1\"}]},"
                + " {\"id\":3,\"synonyms(%2023-10-15T00:00:00)\":[]}]";
        assertEquals("[{\"id\":2,\"name\":\"synonyms(%2023-10-15T00:00:00)\","
                + "\"synonyms(2023-10-15T00:00:00+0000)\" : [{\"synonym\":\"GS-Mod-S1\"}]},"
                + " {\"id\":3,\"synonyms(2023-10-15T00:00:00+0000)\":[]}]", Presenter.engineKeys(json));
    }

    @Test
    void noKeyToReSpellLeavesTheTextAsWritten() {
        String json = "[{\"id\":1,\"name\":\"a(%2020-01-01)\",\"initials()\":\"ab\"}]";
        assertSame(json, Presenter.engineKeys(json));
    }
}
