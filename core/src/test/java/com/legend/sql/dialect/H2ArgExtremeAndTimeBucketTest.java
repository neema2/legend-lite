// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.sql.dialect;

import com.legend.testing.Lean;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pure's {@code maxBy}/{@code minBy} over a group (SQL's ARG_MAX/ARG_MIN) and {@code timeBucket} on the product's H2
 * (2.5.252), which has none of the three: a candle's open and close and its bucket failed on H2 with "Function ARG_MIN
 * not found" and a refusal (a trader screen's VWAP and candles, 2026-10-25). H2 spells the
 * first as the group's values ordered by the key, NULL keys left out, at the first place; the second as the
 * microseconds since the origin floored to the bucket's multiple.
 */
class H2ArgExtremeAndTimeBucketTest {

    private static final String MODEL = """
            ###Relational
            Database local::DB ( Table t ( sym VARCHAR(8), seq INTEGER, px DOUBLE, tm TIMESTAMP NOT NULL ) )
            ###Connection
            RelationalDatabaseConnection local::Conn
            { type: H2; specification: LocalH2 { }; auth: DefaultH2; }
            ###Runtime
            Runtime local::RT
            { mappings: []; connections: [ local::DB: [ c1: local::Conn ] ]; }
            """;

    private static List<String> run(String query) throws Exception {
        try (Connection c = DriverManager.getConnection("jdbc:h2:mem:argext" + System.nanoTime()
                + com.legend.testbackend.TestBackends.h2UrlSettings())) {
            try (Statement st = c.createStatement()) {
                st.execute("CREATE TABLE t (sym VARCHAR(8), seq INTEGER, px DOUBLE, tm TIMESTAMP NOT NULL)");
                st.execute("INSERT INTO t VALUES ('A', 2, 10.5, TIMESTAMP '2024-06-03 09:04:59'),"
                        + " ('A', 1, 10.0, TIMESTAMP '2024-06-03 09:00:01'), ('A', 3, 11.0, TIMESTAMP '2024-06-03 09:05:00'),"
                        + " ('A', NULL, 99.0, TIMESTAMP '1969-12-31 23:58:30'), ('B', 7, 20.0, TIMESTAMP '2024-06-04 00:00:00'),"
                        + " ('B', 6, NULL, TIMESTAMP '2024-06-04 00:00:00')");
            }
            var r = Lean.run(MODEL, query, "local::RT", c);
            return r.rows().stream().map(row -> String.join("|", row.stream().map(String::valueOf).toList())).toList();
        }
    }

    @Test
    void openAndCloseOfAGroupByTheKey() throws Exception {
        // the NULL-keyed row (px 99) decides nothing: A's open is seq 1's, its close seq 3's; nor does B's NULL value
        // at seq 6, as DuckDB's arg_min skips it: B's open is seq 7's
        assertEquals(List.of("A|10.0|11.0", "B|20.0|20.0"), run("|#>{local::DB.t}#->groupBy(~[sym], ~["
                + "o: x|meta::pure::functions::math::mathUtility::rowMapper($x.px, $x.seq) : y|$y->minBy(),"
                + " c: x|meta::pure::functions::math::mathUtility::rowMapper($x.px, $x.seq) : y|$y->maxBy()])"
                + "->sort([~sym->ascending()])"));
    }

    @Test
    void fiveMinuteBucketsFloorFromTheEpoch() throws Exception {
        // 09:04:59 and 09:00:01 share 09:00, 09:05:00 opens its own, and an instant before 1970 floors DOWN
        // (each instant's text at the column's nanoseconds, as main's H2 writes a TIMESTAMP's: 2026-11-14; without
        // legend-engine's +0000 since main's merge of 2026-12-10, that suffix being the edge's, Presenter.engineJson)
        assertEquals(List.of("1969-12-31T23:55:00.000000000", "2024-06-03T09:00:00.000000000",
                        "2024-06-03T09:00:00.000000000", "2024-06-03T09:05:00.000000000",
                        "2024-06-04T00:00:00.000000000", "2024-06-04T00:00:00.000000000"),
                run("|#>{local::DB.t}#->extend(~b: x|$x.tm->timeBucket(5, DurationUnit.MINUTES))->select(~[b])"
                        + "->sort([~b->ascending()])"));
    }

    @Test
    void aBooleanValueBuiltWithOrOrAndIsOneOperand() throws Exception {
        // the NULL-keyed row's value is true under both (px 99 > 50, its sym 'A'), and a NULL key decides nothing: had
        // the value's OR not been bracketed inside IS NOT NULL, that row would be kept and sort first; had the AND's
        // not been, every row whose value is false would be dropped (A|null|null) (PR #212's audit, 2026-12-10);
        // B's NULL px makes the OR's value NULL (left out) and the AND's false (kept)
        assertEquals(List.of("A|false|false", "B|false|false"), run("|#>{local::DB.t}#->groupBy(~[sym], ~["
                + "o: x|meta::pure::functions::math::mathUtility::rowMapper(($x.px > 50.0) || ($x.sym == 'Z'), $x.seq) : y|$y->minBy(),"
                + " c: x|meta::pure::functions::math::mathUtility::rowMapper(($x.px > 50.0) || ($x.sym == 'Z'), $x.seq) : y|$y->maxBy()])"
                + "->sort([~sym->ascending()])"));
        assertEquals(List.of("A|false|false", "B|false|false"), run("|#>{local::DB.t}#->groupBy(~[sym], ~["
                + "o: x|meta::pure::functions::math::mathUtility::rowMapper(($x.px > 50.0) && ($x.sym == 'A'), $x.seq) : y|$y->minBy(),"
                + " c: x|meta::pure::functions::math::mathUtility::rowMapper(($x.px > 50.0) && ($x.sym == 'A'), $x.seq) : y|$y->maxBy()])"
                + "->sort([~sym->ascending()])"));
    }

    @Test
    void aQuantityBelowOneIsRefusedByName() {
        // Pure raises "Unsupported duration quantity"; the floored modulo would answer a bucket
        for (int q : new int[] {0, -5}) {
            var e = assertThrows(Exception.class, () -> run("|#>{local::DB.t}#->extend(~b: x|$x.tm->timeBucket(" + q
                    + ", DurationUnit.MINUTES))->select(~[b])"));
            assertTrue(String.valueOf(e.getMessage()).contains("quantity"), String.valueOf(e.getMessage()));
        }
    }

    @Test
    void aComputedQuantityIsRefusedByName() {
        // a quantity the database computes could be below 1 on some row, where Pure raises and the floored modulo
        // would answer (0 - 5 gave 09:05:00 for 09:04:59; a per-row seq - 10 gave 09:09:00 for 09:00:01: PR #212's
        // re-audit, 2026-12-11): H2's spelling takes an integer literal only
        for (String q : new String[] {"0 - 5", "$x.seq->toOne() - 10", "$x.seq->toOne() + 1"}) {
            var e = assertThrows(Exception.class, () -> run("|#>{local::DB.t}#->extend(~b: x|$x.tm->timeBucket(" + q
                    + ", DurationUnit.MINUTES))->select(~[b])"));
            assertTrue(String.valueOf(e.getMessage()).contains("not an integer literal"), String.valueOf(e.getMessage()));
        }
    }

    @Test
    void aUnitBelowASecondIsRefusedByName() {
        // Pure's timeBucket takes YEARS down to SECONDS and raises "Unsupported duration unit" below; the floored
        // modulo would answer one (PR #212's third audit, 2026-12-11: 09:04:59.123 answered 09:04:59 for 5 ms)
        for (String unit : new String[] {"MILLISECONDS", "MICROSECONDS"}) {
            var e = assertThrows(Exception.class, () -> run("|#>{local::DB.t}#->extend(~b: x|$x.tm->timeBucket(5,"
                    + " DurationUnit." + unit + "))->select(~[b])"));
            assertTrue(String.valueOf(e.getMessage()).contains("Unsupported duration unit"), String.valueOf(e.getMessage()));
        }
    }
}
