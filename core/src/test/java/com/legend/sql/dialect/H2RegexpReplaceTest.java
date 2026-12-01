// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.sql.dialect;

import com.legend.testing.Lean;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DriverManager;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pure's {@code regexpReplace} on a plain H2 session (part B of step 8, 2026-11-30). H2's {@code REGEXP_REPLACE} is
 * Java's {@code String.replaceAll}, its replacement Java's as Pure's own reads it ({@code $n} a group), and it refuses
 * a {@code 'g'} option: the dialect reads the call's options as every dialect does and writes the first match alone as
 * MariaDb's arm writes it, the pattern after the shortest prefix, which a named group keeps. The expected values are
 * legend-pure's, Java's {@code replaceFirst} and {@code replaceAll}.
 */
class H2RegexpReplaceTest {

    private static final String MODEL = """
            ###Relational
            Database local::DB ( Table t ( id INTEGER ) )
            ###Connection
            RelationalDatabaseConnection local::Conn
            { type: H2; specification: LocalH2 { }; auth: DefaultH2; }
            ###Runtime
            Runtime local::RT
            { mappings: []; connections: [ local::DB: [ c1: local::Conn ] ]; }
            """;

    private static Object run(String query) throws Exception {
        try (Connection c = DriverManager.getConnection("jdbc:h2:mem:regexp" + System.nanoTime()
                + com.legend.testbackend.TestBackends.h2UrlSettings())) {
            return Lean.run(MODEL, query, "local::RT", c).rows().get(0).get(0);
        }
    }

    @Test
    void theFirstMatchAndEveryMatch() throws Exception {
        assertEquals("aYbXc", run("|'aXbXc'->regexpReplace('X', 'Y', false)"));
        assertEquals("aYbYc", run("|'aXbXc'->regexpReplace('X', 'Y', true)"));
        // a group of the pattern, moved past the prefix the first-match form adds
        assertEquals("cd-ab ef-gh", run("|'ab-cd ef-gh'->regexpReplace('(\\\\w+)-(\\\\w+)', '$2-$1', false)"));
        // a replacement that begins with a digit, after eight groups: the prefix is named, so no group 10 is read
        assertEquals("0X", run("|'abcdefghX'->regexpReplace('(a)(b)(c)(d)(e)(f)(g)(h)', '0', false)"));
    }

    @Test
    void aBackReferenceInTheFirstMatchsPatternIsRefusedByName() {
        RuntimeException e = assertThrows(RuntimeException.class,
                () -> run("|'aab'->regexpReplace('(a)\\\\1', 'X', false)"));
        assertTrue(String.valueOf(e.getMessage()).contains("back-reference"), e.toString());
    }
}
