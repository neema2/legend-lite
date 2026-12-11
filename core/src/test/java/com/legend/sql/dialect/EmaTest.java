// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.sql.dialect;

import com.legend.testing.Lean;
import com.legend.error.ModelException;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Lite's {@code ema(values, alpha)} (register: ema-moving-average; the trader screens' EMA, the user, 2026-10-25):
 * an ordered window's exponential moving average, the first value and then {@code alpha * value + (1 - alpha) * so
 * far}, a null skipped, executed on DuckDB, whose spelling folds the window's values as a list; and refused by name
 * where its values have no order, a group's or an unordered window's.
 */
class EmaTest {

    private static final String MODEL = """
            ###Relational
            Database local::DB ( Table t ( sym VARCHAR(8), seq INTEGER PRIMARY KEY, px DOUBLE, qty INTEGER ) )
            ###Connection
            RelationalDatabaseConnection local::Conn
            { type: DuckDB; specification: DuckDB { }; auth: Test; }
            ###Runtime
            Runtime local::RT
            { mappings: []; connections: [ local::DB: [ c1: local::Conn ] ]; }
            """;

    private static List<String> run(String query) throws Exception {
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:")) {
            try (Statement st = c.createStatement()) {
                st.execute("CREATE TABLE t (sym VARCHAR(8), seq INTEGER PRIMARY KEY, px DOUBLE, qty INTEGER)");
                st.execute("INSERT INTO t VALUES ('A', 1, 10.0, 4), ('A', 2, 12.0, 8), ('A', 3, NULL, 2), ('A', 4, 8.0, 6),"
                        + " ('B', 5, NULL, 1), ('B', 6, 20.0, 3)");
            }
            var r = Lean.run(MODEL, query, "local::RT", c);
            return r.rows().stream().map(row -> String.join("|", row.stream().map(String::valueOf).toList())).toList();
        }
    }

    @Test
    void aRunningEmaFoldsEachPartitionsValuesInItsOrderSkippingNulls() throws Exception {
        // A: 10, then 11 (half of 12 and half of 10), held at 11 over the null, then 9.5; B: null before its first
        // value, then 20. A whole-number column's EMA is a Float.
        assertEquals(List.of("A|1|10.0|4.0", "A|2|11.0|6.0", "A|3|11.0|4.0", "A|4|9.5|5.0", "B|5|null|1.0", "B|6|20.0|2.0"),
                run("|#>{local::DB.t}#->extend(over(~sym, ~seq->ascending(), rows(unbounded(), 0)),"
                        + " ~[e:{p,w,r|$r.px}:y|$y->ema(0.5), q:{p,w,r|$r.qty}:y|$y->ema(0.5)])"
                        + "->select(~[sym, seq, e, q])->sort([~seq->ascending()])"));
    }

    private static final String SERIES_MODEL = """
            ###Relational
            Database local::DB ( Table s ( sym VARCHAR(8) NOT NULL, seq INTEGER PRIMARY KEY, px DOUBLE NOT NULL ) )
            ###Connection
            RelationalDatabaseConnection local::Conn
            { type: DuckDB; specification: DuckDB { }; auth: Test; }
            ###Runtime
            Runtime local::RT
            { mappings: []; connections: [ local::DB: [ c1: local::Conn ] ]; }
            """;

    /** A running EMA folds every value of each row's history, however long ago: an early NaN, infinity or huge value
     *  is carried as the fold carries it (PR #244's audit, M2: until then a column never null read only its last
     *  rows, and forgot each of these after 422 rows at an alpha of 0.1). Each name: its first value, then 999 ones;
     *  each row's answer is the same fold, step by step, as the test writes it here. */
    @Test
    void anEarlyNanInfinityOrHugeValueIsCarriedAsTheFoldCarriesIt() throws Exception {
        String query = "|#>{local::DB.s}#->extend(over(~sym, ~seq->ascending(), rows(unbounded(), 0)),"
                + " ~[e:{p,w,r|$r.px}:y|$y->ema(0.1)])->select(~[sym, seq, e])->sort([~seq->ascending()])";
        String sql = com.legend.Compiler.query(com.legend.Compiler.compileModel(SERIES_MODEL), query.substring(1))
                .plan("local::RT").sql();
        assertTrue(sql.contains("UNBOUNDED PRECEDING AND CURRENT ROW") && !sql.contains("ROWS BETWEEN CAST("),
                "the query's own frame, whole: " + sql);
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:")) {
            try (Statement st = c.createStatement()) {
                st.execute("CREATE TABLE s (sym VARCHAR(8) NOT NULL, seq INTEGER PRIMARY KEY, px DOUBLE NOT NULL)");
                st.execute("INSERT INTO s SELECT n.sym, n.k * 1000 + i + 1, CASE WHEN i = 0 THEN n.first ELSE 1.0 END"
                        + " FROM range(1000) r(i), (VALUES ('N', 0, 'NaN'::DOUBLE), ('I', 1, 'Infinity'::DOUBLE),"
                        + " ('H', 2, 1e30)) n(sym, k, first)");
            }
            var rows = Lean.run(SERIES_MODEL, query, "local::RT", c).rows();
            assertEquals(3000, rows.size());
            java.util.Map<String, Double> fold = new java.util.HashMap<>();
            for (var row : rows) {
                String sym = (String) row.get(0);
                int i = (((Number) row.get(1)).intValue() - 1) % 1000;
                double v = i == 0 ? (sym.equals("N") ? Double.NaN : sym.equals("I") ? Double.POSITIVE_INFINITY : 1e30) : 1.0;
                double so = fold.containsKey(sym) ? 0.1 * v + (1 - 0.1) * fold.get(sym) : v;
                fold.put(sym, so);
                assertEquals(so, ((Number) row.get(2)).doubleValue(), 0.0, sym + " row " + (i + 1));
            }
            assertTrue(Double.isNaN(fold.get("N")) && Double.isInfinite(fold.get("I")) && fold.get("H") > 1.0,
                    "the last rows still carry the first value: " + fold);
        }
    }

    /** The frame is the query's: one ending before the row folds that frame's values, none if it holds none (PR
     *  #244's audit, M1), and a bounded one -- the way to ask for an EMA of the last values, read at its length's cost
     *  -- folds just those. */
    @Test
    void anEmaFoldsTheQuerysOwnFrame() throws Exception {
        assertEquals(List.of("1|null|10.0", "2|null|11.0", "3|10.0|12.0", "4|11.0|8.0", "5|null|null", "6|null|20.0"),
                run("|#>{local::DB.t}#->extend(over(~sym, ~seq->ascending(), rows(unbounded(), -2)),"
                        + " ~[before:{p,w,r|$r.px}:y|$y->ema(0.5)])"
                        + "->extend(over(~sym, ~seq->ascending(), rows(-1, 0)), ~[last2:{p,w,r|$r.px}:y|$y->ema(0.5)])"
                        + "->select(~[seq, before, last2])->sort([~seq->ascending()])"));
    }

    @Test
    void anEmaWhoseValuesHaveNoOrderIsRefusedByName() {
        ModelException grouped = assertThrows(ModelException.class, () -> run("|#>{local::DB.t}#->groupBy(~[sym],"
                + " ~[e:x|$x.px:y|$y->ema(0.5)])"));
        assertTrue(grouped.getMessage().contains("ema folds its values in their order, and these have none"),
                grouped.getMessage());
        ModelException unordered = assertThrows(ModelException.class, () -> run("|#>{local::DB.t}#->extend(over(~sym),"
                + " ~[e:{p,w,r|$r.px}:y|$y->ema(0.5)])"));
        assertTrue(unordered.getMessage().contains("these have none"), unordered.getMessage());
        // a pivot's cell is a group's aggregate (PR #244's audit, M3)
        ModelException pivoted = assertThrows(ModelException.class, () -> run("|#>{local::DB.t}#->select(~[sym, px])"
                + "->pivot(~sym, ~[e:x|$x.px:y|$y->ema(0.5)])"));
        assertTrue(pivoted.getMessage().contains("these have none"), pivoted.getMessage());
    }

    /** What ema has no spelling for yet is refused by name: a list (an ordered window's values only) and an alpha a
     *  query's parameter gives (a literal only). PR #244's audit, S1 and S2: an internal exception each until then. */
    @Test
    void aListOrAParameterAlphaIsRefusedByName() {
        ModelException list = assertThrows(ModelException.class, () -> run("|[1.0, 2.0, 3.0]->ema(0.5)"));
        assertTrue(list.getMessage().contains("outside a window (a list, a single value) it has no spelling yet"),
                list.getMessage());
        ModelException parameter = assertThrows(ModelException.class, () -> com.legend.Compiler.query(
                com.legend.Compiler.compileModel(MODEL), "{a:Float[1]|#>{local::DB.t}#->extend(over(~sym,"
                        + " ~seq->ascending(), rows(unbounded(), 0)), ~[e:{p,w,r|$r.px}:y|$y->ema($a)])}")
                .plan("local::RT"));
        assertTrue(parameter.getMessage().contains("ema's alpha is a constant Float"), parameter.getMessage());
    }

    /** A constant alpha need not be written as one literal: ema(2.0 / (n + 1)), the usual EMA of a span of n, reads
     *  no row (PR #244's re-audit, S1: refused for a while as if a parameter gave it). */
    @Test
    void aComputedConstantAlphaFolds() throws Exception {
        assertEquals(List.of("1|10.0", "2|11.0", "3|11.0", "4|9.5"),
                run("|#>{local::DB.t}#->filter(r|$r.sym == 'A')->extend(over(~sym, ~seq->ascending(),"
                        + " rows(unbounded(), 0)), ~[e:{p,w,r|$r.px}:y|$y->ema(1.0 / 2.0)])->select(~[seq, e])"
                        + "->sort([~seq->ascending()])"));
    }

    /** The window's order is the fold's: distinct() before ema would fold values that have none, and was dropped
     *  silently (PR #244's re-audit, M2: 10, 20, 10, 2 answered the plain fold's 12.5 and 7.25). Refused by name. */
    @Test
    void aDistinctEmaIsRefusedByName() {
        ModelException distinct = assertThrows(ModelException.class, () -> run("|#>{local::DB.t}#->extend(over(~sym,"
                + " ~seq->ascending(), rows(unbounded(), 0)), ~[e:{p,w,r|$r.px}:y|$y->distinct()->ema(0.5)])"));
        assertTrue(distinct.getMessage().contains("distinct() or a sort before it has no meaning there"),
                distinct.getMessage());
    }

    /** A user's own function named {@code ema} keeps its meaning wherever the user's code sees it: its own package, an
     *  import, or another signature (the landing inventory's open question, 2026-12-10; probed 2026-12-11). Lite's
     *  {@code ema} is a candidate beside it, never in its place: the call's candidates are the user's and the
     *  platform's, and where both match, the user's visible one is the call. */
    @Test
    void aUsersOwnEmaKeepsItsMeaning() {
        String own = """
                ###Pure
                function app::ema(numbers:Number[*], alpha:Float[1]):Float[0..1] { 42.0 }
                function app::caller():Float[0..1] { ema([1.0, 2.0], 0.5) }
                """;
        String imported = """
                ###Pure
                import app::*;
                function app::ema(numbers:Number[*], alpha:Float[1]):Float[0..1] { 42.0 }
                function other::caller():Float[0..1] { ema([1.0, 2.0], 0.5) }
                """;
        String another = """
                ###Pure
                function app::ema(x:String[1]):String[1] { $x + '!' }
                function app::caller():String[1] { ema('hi') }
                """;
        assertTrue(planned(own, "|app::caller()").contains("42.0"));
        assertTrue(planned(imported, "|other::caller()").contains("42.0"));
        assertTrue(planned(another, "|app::caller()").contains("'!'"));
    }

    private static String planned(String pure, String query) {
        return com.legend.Compiler.query(com.legend.Compiler.compileModel(pure + MODEL), query).plan("local::RT").sql();
    }
}
