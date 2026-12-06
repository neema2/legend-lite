// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.legend.Compiler;
import com.legend.testbackend.StorelessRuntime;
import com.legend.testbackend.TestBackend;
import com.legend.testbackend.TestBackends;
import com.legend.testing.Lean;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

/**
 * PURE'S {@code map} OVER A VALUE THAT MAY BE EMPTY, IN LEAN SQL (2026-12-06; the user's "Pure's map, with lean SQL
 * from the compiler", the DataCube direction: a blank cell's arithmetic is {@code $x.notional->map(n | $n * 1.1)}).
 * {@code x->map(v | body)} over one value is {@code CASE WHEN x IS NULL THEN NULL ELSE body[v := x] END}, and the body
 * alone where it reaches {@code x} only through functions NULL-strict on every dialect (the comparisons and the
 * arithmetic of numbers: {@code SqlFn.NULL_STRICT}); string concatenation keeps its CASE.
 *
 * <p>On the window channel too ({@code Lowerer.windowScalar}): {@code $p->lag($r).notional->map(n | $n * 2.0)}, its
 * source lowered on that channel and its parameter bound to what it lowered to.
 *
 * <p>Measured before (2026-12-06, {@code $r.NOTIONAL->map(n|$n * 1.1)} over a table): DuckDB 149 characters, a CASE
 * around a one-element list transformed and read back; Postgres 868, an array unnested by six SELECTs (3,127 and 24
 * nested); H2 refused it ("LIST_GET reached a dialect without a list encoding").
 */
class MapOfOneTest {

    /** Three rows: a notional and a rate, each empty once. */
    static final String ROWS = "#TDS\n id, notional, rate\n 1, 10.0, 2.0\n 2, , 3.0\n 3, 5.0, \n#";

    /** Three rows: a quantity, empty twice, and a price as text, no number on the row (id 1) whose quantity, and whose
     *  row before, are empty. */
    static final String PRICES = "#TDS\n id:Integer, qty:Float, px:String\n 1, , n/a\n 2, 2.0, 1.5\n 3, , 2.0\n#";

    private static String q(String column) {
        return "|" + ROWS + "->extend(~a: r|" + column + ")->select(~[id, a])->sort(~id->ascending())";
    }

    /** {@code column} as a window column over the rows in id order: {@code $p->lag($r)} is the row before. */
    private static String w(String column) {
        return "|" + ROWS + "->extend(over(~id->ascending()), ~a:{p, w, r|" + column + "})->select(~[id, a])"
                + "->sort(~id->ascending())";
    }

    /** Each case: its answer, whether its SQL keeps the map's null test (a CASE), and whether the function the body
     *  calls is written with a SELECT of its own on some database (SQLite's parseFloat), which is no list. */
    record Case(List<List<Object>> rows, boolean keepsTheTest, boolean itsFunctionSelects) {
        Case(List<List<Object>> rows, boolean keepsTheTest) {
            this(rows, keepsTheTest, false);
        }
    }

    static Map<String, Case> cases() {
        Map<String, Case> cases = new LinkedHashMap<>();
        cases.put(q("$r.notional->map(n|$n * 1.1)"),
                new Case(List.of(List.of(1L, 11.0), Arrays.asList(2L, null), List.of(3L, 5.5)), false));
        cases.put(q("$r.notional->map(n|$r.rate->map(x|$n * $x))"),
                new Case(List.of(List.of(1L, 20.0), Arrays.asList(2L, null), Arrays.asList(3L, null)), false));
        cases.put(q("$r.notional->map(n|$n > 6.0)"),
                new Case(List.of(List.of(1L, true), Arrays.asList(2L, null), List.of(3L, false)), false));
        cases.put(q("$r.notional->map(n|-$n)"),
                new Case(List.of(List.of(1L, -10.0), Arrays.asList(2L, null), List.of(3L, -5.0)), false));
        // a body outside the strict set keeps the test: concatenation skips a NULL on some databases
        cases.put(q("$r.notional->map(n|'v' + $n->toString())"),
                new Case(List.of(List.of(1L, "v10.0"), Arrays.asList(2L, null), List.of(3L, "v5.0")), true));
        cases.put(q("$r.notional->map(n|$n->round())"),
                new Case(List.of(List.of(1L, 10L), Arrays.asList(2L, null), List.of(3L, 5L)), true));
        // on the window channel (the lag arm): the row before's value, which the first row has none of
        cases.put(w("$p->lag($r).notional->map(n|$n * 2.0)"),
                new Case(List.of(Arrays.asList(1L, null), List.of(2L, 20.0), Arrays.asList(3L, null)), false));
        cases.put(w("$r.notional->map(n|$p->lag($r).rate->map(x|$n * $x))"),
                new Case(List.of(Arrays.asList(1L, null), Arrays.asList(2L, null), List.of(3L, 15.0)), false));
        cases.put(w("$p->lag($r).notional->map(n|'v' + $n->toString())"),
                new Case(List.of(Arrays.asList(1L, null), List.of(2L, "v10.0"), Arrays.asList(3L, null)), true));
        // a body that raises outside the parameter keeps the test: an empty value is never given to the function, so
        // its toOne() is never reached (the final audit's F1, 2026-12-06: NULL + COALESCE(x, ERROR) raised)
        cases.put(q("$r.notional->map(n|$n + $r.notional->toOne())"),
                new Case(List.of(List.of(1L, 20.0), Arrays.asList(2L, null), List.of(3L, 10.0)), true));
        cases.put(w("$p->lag($r).notional->map(n|$n + $p->lag($r).notional->toOne())"),
                new Case(List.of(Arrays.asList(1L, null), List.of(2L, 20.0), Arrays.asList(3L, null)), true));
        // a parse written as a cast raises outside the parameter too: on the row whose quantity is empty the text is no
        // number, and the function is never given that row (the delta audit's B1, 2026-12-06: qty * CAST(px AS DOUBLE))
        cases.put("|" + PRICES + "->extend(~a: r|$r.qty->map(q|$q * $r.px->parseFloat()))->select(~[id, a])"
                + "->sort(~id->ascending())",
                new Case(List.of(Arrays.asList(1L, null), List.of(2L, 3.0), Arrays.asList(3L, null)), true, true));
        cases.put("|" + PRICES + "->extend(over(~id->ascending()), ~a:{p, w, r|$p->lag($r).qty->map(q|$q * $r.px"
                + "->parseFloat())})->select(~[id, a])->sort(~id->ascending())",
                new Case(List.of(Arrays.asList(1L, null), Arrays.asList(2L, null), List.of(3L, 4.0)), true, true));
        return cases;
    }

    /** The cases {@code backend} answers otherwise, or writes otherwise: no list, no subquery, the test where due. */
    static List<String> wrong(TestBackend backend) throws Exception {
        List<String> wrong = new ArrayList<>();
        String model = backend.withStorelessRuntime("");
        for (Map.Entry<String, Case> c : cases().entrySet()) {
            String sql = Compiler.query(Compiler.compileModel(model), c.getKey()).plan(StorelessRuntime.RUNTIME).sql()
                    .replace('\n', ' ');
            String body = sql.substring(0, sql.indexOf(" FROM ("));
            if (!c.getValue().itsFunctionSelects() && body.indexOf("SELECT", 1) >= 0 || body.toLowerCase(java.util.Locale.ROOT).contains("list_")
                    || body.contains("ARRAY") || body.contains(" IS NULL THEN NULL") != c.getValue().keepsTheTest()) {
                wrong.add(backend.type() + ": " + c.getKey() + " wrote " + body);
            }
            try (Connection connection = backend.open()) {
                List<List<Object>> rows = Lean.run(model, c.getKey(), StorelessRuntime.RUNTIME, connection).rows();
                if (!c.getValue().rows().equals(rows)) {
                    wrong.add(backend.type() + ": " + c.getKey() + " -> " + rows);
                }
            } catch (RuntimeException e) {
                wrong.add(backend.type() + ": " + c.getKey() + " -> " + e.getClass().getSimpleName() + ": "
                        + String.valueOf(e.getMessage()).lines().findFirst().orElse(""));
            }
        }
        return wrong;
    }

    /** Maps over a value drawn afresh, each reading its parameter twice: Pure binds the element once, so the two
     *  reads are one value (the final audit's F2, 2026-12-06: the lean form wrote the draw at each read). */
    static final Map<String, java.util.function.Predicate<Object>> DRAWN_ONCE = Map.of(
            "|random()->map(v|$v - $v)", v -> Double.valueOf(0.0).equals(v),
            "|generateGuid()->map(g|$g + '|' + $g)", v -> v instanceof String t
                    && t.substring(0, t.indexOf('|')).equals(t.substring(t.indexOf('|') + 1)));

    /** The maps of {@link #DRAWN_ONCE} {@code backend} answers otherwise. On H2, where lite's dialect does not write the
     *  list form yet, a refusal by name ("reached a dialect without a list encoding", as on main) is its answer, never
     *  two draws; on any other database a refusal is wrong (the delta audit's N5). */
    static List<String> drawnTwice(TestBackend backend) throws Exception {
        List<String> wrong = new ArrayList<>();
        String model = backend.withStorelessRuntime("");
        for (Map.Entry<String, java.util.function.Predicate<Object>> c : DRAWN_ONCE.entrySet()) {
            try (Connection connection = backend.open()) {
                List<List<Object>> rows = Lean.run(model, c.getKey(), StorelessRuntime.RUNTIME, connection).rows();
                if (rows.size() != 1 || !c.getValue().test(rows.get(0).get(0))) {
                    wrong.add(backend.type() + ": " + c.getKey() + " -> " + rows);
                }
            } catch (RuntimeException e) {
                if (backend.type() != com.legend.model.ConnectionDefinition.DatabaseType.H2
                        || !String.valueOf(e.getMessage()).contains("without a list encoding")) {
                    wrong.add(backend.type() + ": " + c.getKey() + " -> " + e.getClass().getSimpleName() + ": "
                            + String.valueOf(e.getMessage()).lines().findFirst().orElse(""));
                }
            }
        }
        return wrong;
    }

    @Test
    void aMapOverAValueDrawnAfreshBindsItOnce() throws Exception {
        List<String> wrong = new ArrayList<>();
        for (TestBackend backend : TestBackends.inProcess()) {
            wrong.addAll(drawnTwice(backend));
        }
        assertEquals(List.of(), wrong, "every case on every database");
    }

    @Test
    void aMapOverOneValueIsItsFunctionOverThatValue() throws Exception {
        List<String> wrong = new ArrayList<>();
        for (TestBackend backend : TestBackends.inProcess()) {
            wrong.addAll(wrong(backend));
        }
        assertEquals(List.of(), wrong, "every case on every database");
    }
}
