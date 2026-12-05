// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.TypedQuery;
import com.legend.compiler.spec.typed.TypedSpec;

import java.util.ArrayList;
import java.util.List;

/**
 * A HARNESS'S SEED ROWS FOR ONE TEST, data (the private-seeds build, 2026-12-05; the user's "Rule3 yes"): the rows the
 * corpus adds to a test whose golden SQL and lite's SQL both read nothing from the package's own data, so the two
 * answers witness something. Read from the harness's table ({@code seed-rows.tsv}, beside this class): the test, the
 * Database its rows are written over, the statement. The door writes them into the body as its first statements
 * ({@link #writtenInto}), each a typed {@code executeInDb} over the Database's test connection; the connection argument
 * is never evaluated (one ambient session a run), it types the call. A body whose first statement writes runs on a
 * private workspace (the test runner's rule, {@code BodyFacts.firstStepWrites}), so no row reaches another test, and
 * the referee replays them with the rest of the test's ledger, so legend-engine's SQL sees them too.
 */
public record SeedRows(List<Row> rows) {

    /** One row: the Database its statement is written over, and the statement. */
    public record Row(String database, String sql) {
    }

    public static final SeedRows NONE = new SeedRows(List.of());

    private static final java.util.Map<String, List<Row>> TABLE = read();

    public SeedRows {
        rows = List.copyOf(rows);
    }

    /** The harness's rows for the test {@code fqn}; none where it seeds nothing. */
    public static SeedRows of(String fqn) {
        List<Row> rows = TABLE.get(fqn);
        return rows == null ? NONE : new SeedRows(rows);
    }

    /** The tests the harness seeds (its guard's: the bodies that write first are exactly these). */
    public static java.util.Set<String> seededTests() {
        return java.util.Collections.unmodifiableSet(TABLE.keySet());
    }

    private static java.util.Map<String, List<Row>> read() {
        java.util.Map<String, List<Row>> out = new java.util.LinkedHashMap<>();
        try (var in = SeedRows.class.getResourceAsStream("seed-rows.tsv")) {
            if (in == null) {
                throw new IllegalStateException("the harness's seed rows (seed-rows.tsv) are not on the class path");
            }
            String text = new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
            for (String line : text.split("\n")) {
                if (line.isBlank() || line.startsWith("#")) {
                    continue;
                }
                String[] cells = line.split("\t", 3);
                if (cells.length != 3) {
                    throw new IllegalStateException("a seed row is a test, a Database and a statement: " + line);
                }
                out.computeIfAbsent(cells[0], k -> new ArrayList<>()).add(new Row(cells[1], cells[2]));
            }
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
        return out;
    }

    /** {@code typed} with these rows written first, each typed by the type-checker in the body's context; itself where
     *  there are none, or where {@code typed} reaches no verdict (one of the package's setups, which the door admits
     *  through the same step). */
    public TypedQuery writtenInto(TypedQuery typed) {
        // the rows are the judging body's: the door admits each of the package's setups through the same step, and a
        // setup asserts nothing -- so a program that reaches no verdict (a setup) is admitted as it is, by the facts
        // the test planner states of it
        if (rows.isEmpty() || !com.legend.testplan.ProgramFacts.of(typed.body(), typed.specs()).verdicts()) {
            return typed;
        }
        List<TypedSpec> body = new ArrayList<>(rows.size() + typed.body().size());
        for (Row row : rows) {
            body.add(typed.specs().typeExpression(statement(row)));
        }
        body.addAll(typed.body());
        return typed.withBody(body);
    }

    /** {@code executeInDb(sql, testRuntime()->connectionByElement(database)->cast(@TestDatabaseConnection))}, built as
     *  the value specification the parser makes of it (no text is parsed). */
    private static com.legend.protocol.spec.ValueSpecification statement(Row row) {
        var runtime = new com.legend.protocol.spec.AppliedFunction(
                "meta::external::store::relational::tests::testRuntime", List.of(), List.of(), null, false, false);
        var connection = new com.legend.protocol.spec.AppliedFunction("meta::core::runtime::connectionByElement",
                List.of(runtime, new com.legend.protocol.spec.PackageableElementPtr(row.database())), List.of(), null,
                false, false);
        var cast = new com.legend.protocol.spec.AppliedFunction("meta::pure::functions::lang::cast",
                List.of(connection, new com.legend.protocol.spec.TypeAnnotation.Named(
                        new com.legend.protocol.TypeExpression.NameRef(
                                "meta::external::store::relational::runtime::TestDatabaseConnection", null))),
                List.of(), null, false, false);
        return new com.legend.protocol.spec.AppliedFunction("meta::relational::metamodel::execute::executeInDb",
                List.of(new com.legend.protocol.spec.CString(row.sql()), cast), List.of(), null, false, false);
    }
}
