// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.integration;

import com.legend.Compiler;
import com.legend.executionplan.ExecutionPlan;
import com.legend.testbackend.TestBackend;
import com.legend.testbackend.TestBackends;
import com.legend.testcases.PlanCases;
import com.legend.testing.Runfile;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.sql.Connection;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE EXPONENTIAL AVERAGE'S TWO FORMS HELD TO EACH OTHER (docs/designs/2026-12-11-ts-exponential-averages-recursive.md,
 * signed off by the user 2026-12-11): {@code timeseries::ewmaClosed}, the closed form every word reads, and
 * {@code timeseries::ewmaRecursive}, the same average as a recursion, answer alike on every row -- within 1e-12 of the
 * case's largest value, the closed form dropping under 2^-60 of a block's weight -- over two lines longer than a block, a value
 * missing in each, and a line shorter than a start; a Float, an Integer and a Decimal value; a start past the first
 * value ({@code at} past 0), seeded by the value and by a column of its own. On DuckDB in
 * process, or the database the lane names ({@code -Dts.backend}: Postgres, ClickHouse and Snowflake,
 * {@code //core:ts_ewma_forms_postgres_test}, {@code _clickhouse_test}, {@code _snowflake_test} on a cloud job). And
 * the recursion's SQL as planned: one
 * {@code WITH RECURSIVE} an average, ClickHouse's depth setting, BigQuery's refusal.
 */
class TsEwmaFormsTest {

    /** Its columns declared quoted, so each keeps its case on every database. Declared bare, a stored column read
     *  through a let's levels is written folded at one level and labelled as declared at the next: on Postgres an
     *  upper-case one ("column t1.sym does not exist"), on Snowflake a lower-case one ("invalid identifier
     *  '"t1".SYM'"). Found by this test 2026-12-11, there before its change (the lowering's window keys switched
     *  off); a follow-up. */
    private static final String STORE = """
            ###Relational
            Database e::DB
            (
              Table p ( "sym" VARCHAR(8), "d" DATE, "x" DOUBLE, "xi" BIGINT, "xd" DECIMAL(12, 4) )
            )
            """;

    /** Rows a line: past a block of decay 0.9's (W = 395) and 0.8's (187), and past ClickHouse's default depth of a
     *  recursion, 1,000 steps (its dialect lifts it: ClickHouse.RECURSION_DEPTH). */
    private static final int ROWS = 1100;

    private static final LocalDate FIRST = LocalDate.of(2020, 1, 1);

    private static List<TestBackend> backends() {
        String named = TsAnswers.lane();
        // DuckDB in process (the platform's); the lanes name Postgres, ClickHouse and Snowflake. H2 writes no column
        // list on a recursive WITH, which it requires: not a #TS database (the design names the other four)
        return List.of(named == null ? TestBackends.platform() : TestBackends.named(named));
    }

    private static String model(String connectionBody) throws java.io.IOException {
        return STORE + """
                ###Connection
                RelationalDatabaseConnection e::Conn
                {
                  store: e::DB;
                  %s
                }
                ###Runtime
                Runtime e::RT { mappings: [ ]; connections: [ e::DB: [ c: e::Conn ] ]; }
                """.formatted(connectionBody)
                + Files.readString(Runfile.property("timeseries.library"), StandardCharsets.UTF_8);
    }

    /** A line's rows: AAA and BBB {@link #ROWS} days each, their 100th with no value; CCC three, shorter than an
     *  {@code at} of 5. */
    private static int rows(String sym) {
        return sym.equals("CCC") ? 3 : ROWS;
    }

    /** A line's values: its rows, less AAA's and BBB's 100th. */
    private static int values(String sym) {
        return sym.equals("CCC") ? 3 : ROWS - 1;
    }

    /** The lines of {@link #rows}; the 100th row of AAA and BBB has no value. */
    private static void seed(TestBackend backend, Connection c) throws java.sql.SQLException {
        com.legend.model.DatabaseDefinition.TableDefinition t = Compiler.parseModel(STORE).elements().stream()
                .filter(e -> e instanceof com.legend.model.DatabaseDefinition)
                .flatMap(e -> ((com.legend.model.DatabaseDefinition) e).tables().stream()).findFirst().orElseThrow();
        try (java.sql.Statement s = c.createStatement()) {
            s.execute(backend.dialect().render(com.legend.setup.Ddl.createTable(t, null)));
        }
        boolean javaTime = com.legend.exec.Connectors.of(com.legend.planner.ConnectionPlans.type(backend.type()))
                .decoding().bindsJavaTime();
        try (java.sql.PreparedStatement ps = c.prepareStatement("INSERT INTO "
                + backend.dialect().storedName(t.name(), t.quoted()) + " VALUES (?, ?, ?, ?, ?)")) {
            for (String sym : new String[] {"AAA", "BBB", "CCC"}) {
                double base = sym.equals("AAA") ? 100 : 40;
                for (int i = 0; i < rows(sym); i++) {
                    ps.setString(1, sym);
                    LocalDate day = FIRST.plusDays(i);
                    if (javaTime) {
                        ps.setObject(2, day);
                    } else {
                        ps.setDate(2, java.sql.Date.valueOf(day));
                    }
                    double x = Math.round(base * (1 + 0.05 * Math.sin(i / 9.0) + 0.001 * i) * 10000) / 10000.0;
                    if (i == 100) {
                        ps.setNull(3, java.sql.Types.DOUBLE);
                        ps.setNull(4, java.sql.Types.BIGINT);
                        ps.setNull(5, java.sql.Types.DECIMAL);
                    } else {
                        ps.setDouble(3, x);
                        ps.setLong(4, Math.round(x));
                        ps.setBigDecimal(5, java.math.BigDecimal.valueOf(x).setScale(4, java.math.RoundingMode.HALF_UP));
                    }
                    ps.addBatch();
                }
            }
            ps.executeBatch();
        }
    }

    /** The two forms' query over {@code value}, seeded by {@code seed}: each row's line, date, closed average and
     *  recursive one. */
    private static String query(String value, double decay, int at, String seed) {
        String args = "~sym, ~d, ~" + value + ", " + decay + ", " + at + ", ~" + seed;
        return "|#>{e::DB.p}#->timeseries::ewmaClosed(" + args + ", ~c)->timeseries::ewmaRecursive(" + args
                + ", ~r)->select(~[sym, d, c, r])";
    }

    @Test
    void theRecursionAnswersAsTheClosedFormOnEveryRow() throws Exception {
        // value, decay, at, seed: a Float, an Integer and a Decimal value; a start past the first value, seeded by
        // the value and by a column of its own whose values differ (xi, x rounded)
        String[][] cases = {{"x", "0.8", "0", "x"}, {"x", "0.9", "0", "x"}, {"xi", "0.9", "0", "xi"},
            {"xd", "0.9", "0", "xd"}, {"x", "0.8", "5", "x"}, {"x", "0.9", "5", "xi"}};
        for (TestBackend backend : backends()) {
            com.legend.compiler.element.ModelContext model = Compiler.compileModel(model(backend.connectionBody()));
            try (Connection c = backend.inProcess() ? backend.open() : backend.openWorkspace()) {
                seed(backend, c);
                for (String[] k : cases) {
                    String q = query(k[0], Double.parseDouble(k[1]), Integer.parseInt(k[2]), k[3]);
                    ExecutionPlan plan = Compiler.query(model, q).executionPlan("e::RT");
                    String text = PlanCases.write(plan, c, java.util.Map.of(), PlanCases.Written.CSV::writer);
                    List<String> lines = new ArrayList<>(Arrays.asList(text.split("\r\n")));
                    lines.remove(0);
                    assertEquals(2 * ROWS + 3, lines.size(), backend + " " + Arrays.toString(k) + ": a row each");
                    double scale = 0;
                    for (String line : lines) {
                        String[] cells = line.split(",", -1);
                        if (!cells[2].isEmpty()) {
                            scale = Math.max(scale, Math.abs(Double.parseDouble(cells[2])));
                        }
                    }
                    int valued = 0;
                    List<String> wrong = new ArrayList<>();
                    for (String line : lines) {
                        String[] cells = line.split(",", -1);
                        if (cells[2].isEmpty() != cells[3].isEmpty()) {
                            wrong.add(line);
                        } else if (!cells[2].isEmpty()) {
                            valued++;
                            if (Math.abs(Double.parseDouble(cells[2]) - Double.parseDouble(cells[3])) > 1e-12 * scale) {
                                wrong.add(line);
                            }
                        }
                    }
                    int at = Integer.parseInt(k[2]);
                    int want = 0;
                    for (String sym : new String[] {"AAA", "BBB", "CCC"}) {
                        want += Math.max(0, values(sym) - at);
                    }
                    assertEquals(want, valued, backend + " " + Arrays.toString(k)
                            + ": a value from the at-th on, none where the value is none");
                    assertEquals(List.of(), wrong, backend + " " + Arrays.toString(k) + ": the two forms alike");
                }
            }
        }
    }

    /** The recursion's SQL as each dialect writes it, planned only. */
    private static String sql(String connectionBody, String query) throws Exception {
        ExecutionPlan plan = Compiler.query(Compiler.compileModel(model(connectionBody)), query).executionPlan("e::RT");
        // the answer's statement: on ClickHouse a relation the query reads more than once is staged ahead of it
        // (PlanMaker.stagedShared), as the averages' tables are since a function's let read twice is bound once
        // (2026-12-12)
        return plan.answerSql().statement();
    }

    private static final String RECURSIVE = "|#>{e::DB.p}#->timeseries::ewmaRecursive(~sym, ~d, ~x, 0.8, 0, ~x, ~r)";

    @Test
    void theRecursionIsOneWithRecursiveAnAverageInEachDialectsSpelling() throws Exception {
        String inProcess = sql("type: DuckDB;\n  " + TestBackends.platform().specificationAndAuth() + ";", RECURSIVE
                + "->timeseries::ewmaRecursive(~sym, ~d, ~x, 0.9, 0, ~x, ~q)");
        assertEquals(2, inProcess.split("WITH RECURSIVE", -1).length - 1, inProcess);
        String deep = sql("type: ClickHouse;\n  specification: Static { name: 'default'; host: 'localhost';"
                + " port: 8123; };\n  auth: Test;", RECURSIVE);
        assertTrue(deep.contains("max_recursive_cte_evaluation_depth = 100000000"), deep);
        String closed = sql("type: ClickHouse;\n  specification: Static { name: 'default'; host: 'localhost';"
                + " port: 8123; };\n  auth: Test;", "|#>{e::DB.p}#->timeseries::ewmaClosed(~sym, ~d, ~x, 0.8, 0, ~x,"
                + " ~c)");
        assertTrue(!closed.contains("max_recursive_cte_evaluation_depth"), closed);
        // the recursion's name upper case on every dialect (Lowerer.recurse): Snowflake refuses a recursive CTE whose
        // quoted name has a lower-case letter (measured 2026-12-11)
        String upper = sql("type: Snowflake;\n  specification: Snowflake { name: 'D'; account: 'a'; warehouse: 'w';"
                + " region: 'r'; };\n  auth: SnowflakePublic { publicUserName: 'u'; privateKeyVaultReference: 'k';"
                + " passPhraseVaultReference: 'p'; };", RECURSIVE);
        assertTrue(upper.contains("WITH RECURSIVE \"__WALK0\"") && !upper.contains("\"__walk0\""), upper);
    }

    @Test
    void aDatabaseTakingARecursionAtTheTopAloneRefusesItByName() {
        Exception e = assertThrows(Exception.class, () -> sql("type: BigQuery;\n  specification: BigQuery { projectId:"
                + " 'p'; defaultDataset: 'd'; };\n  auth: GCPApplicationDefaultCredentials;", RECURSIVE));
        assertTrue(String.valueOf(e.getMessage()).contains("WITH RECURSIVE inside a query reached BigQuery"),
                String.valueOf(e.getMessage()));
    }
}
