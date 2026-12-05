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
 * answers witness something. Read from the harness's table ({@code seed-rows.tsv}, beside this class; which rows each
 * golden keeps and drops is {@code seed-rows-witness.tsv}): the test and the statement, in H2's text, as upstream's own
 * {@code executeInDb} texts are. The door writes them into the body as its first statements ({@link #writtenInto}),
 * each a typed {@code executeInDb} over the test runtime's connection store. The connection is never run (one ambient
 * session a run, {@code testplan.BodyDriver}'s executeInDb); it is read statically for the language its text is written
 * in (decision D2, {@code testplan.EffectPlanner}: H2's), so on DuckDB the existing boundary translator rewrites the
 * text ({@code RawSqlBoundary}, the harness's DuckDB raw) and the ledger records it as authored. A body whose first
 * statement reaches a database effect runs on a private workspace (the test runner's rule,
 * {@code BodyFacts.firstStepEffect}), so no row reaches another test, and the referee replays them with the rest of the
 * test's ledger, so legend-engine's SQL sees them too.
 */
public record SeedRows(List<Row> rows) {

    /** One row: its statement. */
    public record Row(String sql) {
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

    /** The tests the harness seeds (its guard's: the bodies whose first statement is a database effect are exactly
     *  these). */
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
                String[] cells = line.split("\t", 2);
                if (cells.length != 2) {
                    throw new IllegalStateException("a seed row is a test and a statement: " + line);
                }
                out.computeIfAbsent(cells[0], k -> new ArrayList<>()).add(new Row(cells[1]));
            }
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
        java.util.Map<String, List<Row>> constant = new java.util.LinkedHashMap<>();
        out.forEach((k, v) -> constant.put(k, List.copyOf(v)));
        return java.util.Collections.unmodifiableMap(constant);
    }

    /** {@code typed} with these rows written first, each typed by the type-checker in the body's context; itself where
     *  there are none, or where {@code typed} reaches no verdict (one of the package's setups, which the door admits
     *  through the same step). */
    public TypedQuery writtenInto(TypedQuery typed) {
        // the rows are the judging body's: the door admits each of the package's setups through the same step, and a
        // setup asserts nothing -- so a program that reaches no verdict (a setup) is admitted as it is, by the facts
        // the test planner states of it. A PROXY for "the body, not a setup": it holds because no corpus setup reaches
        // a verdict (not pinned); one that did would get the rows ahead of its own DDL and fail loudly, "setup failed"
        if (rows.isEmpty() || !com.legend.testdoor.TestExecution.facts(typed).verdicts()) {
            return typed;
        }
        List<TypedSpec> body = new ArrayList<>(rows.size() + typed.body().size());
        for (Row row : rows) {
            body.add(typed.specs().typeExpression(statement(row)));
        }
        body.addAll(typed.body());
        return typed.withBody(body);
    }

    /** {@code executeInDb(sql, testRuntime().connectionStores->toOne())}, built as the value specification the parser
     *  makes of it (no text is parsed); the connection store types the call and declares the text's language (read
     *  statically, decision D2), and is never run. */
    private static com.legend.protocol.spec.ValueSpecification statement(Row row) {
        var runtime = new com.legend.protocol.spec.AppliedFunction(
                "meta::external::store::relational::tests::testRuntime", List.of(), List.of(), null, false, false,
                false);
        var store = new com.legend.protocol.spec.AppliedFunction("meta::pure::functions::multiplicity::toOne",
                List.of(new com.legend.protocol.spec.AppliedProperty(runtime, "connectionStores", null, null)),
                List.of(), null, false, false, false);
        return new com.legend.protocol.spec.AppliedFunction("meta::relational::metamodel::execute::executeInDb",
                List.of(new com.legend.protocol.spec.CString(row.sql()), store), List.of(), null, false, false, false);
    }
}
