// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.legend.testbackend.TestBackends;
import com.legend.testing.Lean;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

/**
 * PURE'S {@code lastIndexOf}, IN THE DATABASE: legend-pure's {@code lastIndexOf(str, toFind[, fromIndex])} is Java's
 * {@code String.lastIndexOf} -- 0-based, -1 on a miss, the 2-argument form searching from
 * {@code length(str) - length(toFind)} (legend-pure's own body, essential/string/index/lastIndexOf.pure). The cases are
 * legend-pure's own tests ({@code testSimple}, {@code testFromIndex}, {@code testEmptyString}); the expected answer of
 * each row is Java's own {@code String.lastIndexOf}, on every in-process database.
 */
class LastIndexOfTest {

    /** (text, search, from): legend-pure's testSimple and testFromIndex cases, and a from below 0 and past the end. */
    private static final List<Object[]> CASES = List.of(
            new Object[] {"the quick brown fox jumps over the lazy dog", "quick", 40},
            new Object[] {"the quick brown fox jumps over the lazy dog", "fox", 16},
            new Object[] {"the quick brown fox jumps over the lazy dog", "happy", 40},
            new Object[] {"the the", "h", 7},
            new Object[] {"the the", "h", 3},
            new Object[] {"abc", "d", 3},
            new Object[] {"abc", "b", 3},
            new Object[] {"abcbc", "b", 5},
            new Object[] {"abcbc", "b", 2},
            new Object[] {"abcdef", "ab", 6},
            new Object[] {"abcdefabcdef", "ab", 6},
            new Object[] {"abcdefabcdef", "ab", 5},
            new Object[] {"abcdefabcdefabcdef", "ab", 15},
            new Object[] {"abcbc", "b", -1},
            new Object[] {"abcbc", "abcbcx", 2},
            new Object[] {"aaaa", "aa", 100});

    private static final String MODEL = """
            ###Pure
            Class p::Row { id: Integer[1]; s: String[1]; sub: String[1]; start: Integer[1]; }
            ###Relational
            Database p::DB ( Table T (ID INTEGER PRIMARY KEY, S VARCHAR(64), SUB VARCHAR(64), FROM_ INTEGER) )
            ###Mapping
            Mapping p::M ( p::Row: Relational { ~mainTable [p::DB] T id: T.ID, s: T.S, sub: T.SUB, start: T.FROM_ } )
            ###Connection
            RelationalDatabaseConnection p::C { store: p::DB; type: %s;
                specification: LocalH2 { testDataSetupCSV: '%s'; };
                auth: DefaultH2; }
            ###Runtime
            Runtime p::RT { mappings: [p::M]; connections: [ p::DB: [ c0: p::C ] ]; }
            """;

    private static String csv() {
        StringBuilder b = new StringBuilder("default\\nT\\nID,S,SUB,FROM_\\n");
        for (int i = 0; i < CASES.size(); i++) {
            Object[] c = CASES.get(i);
            b.append(i).append(',').append(c[0]).append(',').append(c[1]).append(',').append(c[2]).append("\\n");
        }
        return b.toString();
    }

    @Test
    void lastIndexOfIsJavas() throws Exception {
        List<List<Object>> expected = new ArrayList<>();
        for (int i = 0; i < CASES.size(); i++) {
            Object[] c = CASES.get(i);
            String s = (String) c[0];
            String sub = (String) c[1];
            expected.add(List.of((long) i, (long) s.lastIndexOf(sub), (long) s.lastIndexOf(sub, (Integer) c[2])));
        }
        for (var backend : TestBackends.inProcess()) {
            String model = MODEL.formatted(backend.type(), csv());
            try (Connection c = backend.open()) {
                Lean.Result r = Lean.established(model, "|p::Row.all()->sortBy(r|$r.id)->project(~[id: r|$r.id,"
                        + " two: r|$r.s->lastIndexOf($r.sub), three: r|$r.s->lastIndexOf($r.sub, $r.start)])",
                        "p::RT", c);
                assertEquals(expected, r.rows(), backend.type() + ": " + r.text());
            }
        }
    }

    /** legend-pure's testEmptyString: an empty text and an empty search, written as literals. */
    @Test
    void theEmptyTextAndTheEmptySearch() throws Exception {
        String[][] calls = {
                {"''", "'a'", null}, {"''", "'a'", "0"}, {"''", "''", null}, {"''", "''", "0"},
                {"'a'", "''", null}, {"'a'", "''", "0"}, {"'abc'", "''", null}, {"'abc'", "''", "2"}};
        StringBuilder cols = new StringBuilder();
        List<Object> expected = new ArrayList<>();
        for (int i = 0; i < calls.length; i++) {
            String[] k = calls[i];
            String s = k[0].substring(1, k[0].length() - 1);
            String sub = k[1].substring(1, k[1].length() - 1);
            cols.append(i == 0 ? "" : ", ").append("c").append(i).append(": r|").append(k[0]).append("->lastIndexOf(")
                    .append(k[1]).append(k[2] == null ? "" : ", " + k[2]).append(')');
            expected.add((long) (k[2] == null ? s.lastIndexOf(sub) : s.lastIndexOf(sub, Integer.parseInt(k[2]))));
        }
        for (var backend : TestBackends.inProcess()) {
            String model = MODEL.formatted(backend.type(), "default\\nT\\nID,S,SUB,FROM_\\n0,x,x,0\\n");
            try (Connection c = backend.open()) {
                Lean.Result r = Lean.established(model, "|p::Row.all()->project(~[" + cols + "])", "p::RT", c);
                assertEquals(List.of(expected), r.rows(), backend.type() + ": " + r.text());
            }
        }
    }
}
