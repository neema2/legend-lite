// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.setup.CsvSeed;
import com.legend.sql.SqlDdl;
import com.legend.sql.SqlDml;
import com.legend.sql.dialect.SqlDialect;

import java.util.ArrayList;
import java.util.List;

/**
 * A TEST'S RAW SETUP SQL BY WHERE IT STANDS (the setup-SQL build, 2026-12-05): an {@code executeInDb} statement or a
 * connection's setup SQL, written for the database its connection declares ({@code writtenFor}, decision D2: connection
 * data the plan already holds), planned for the database the body's plan runs on (its target's, plan data). Two cases
 * and a refusal, compared as data, never by a door or a "what am I":
 * <ul>
 *   <li>written for the target's own database: sent AS WRITTEN (Phase 6's B4 (ii), 2026-11-17: "A raw statement as
 *   this session runs it: AS WRITTEN, on every database");</li>
 *   <li>written in the one language read here, H2's (legend-engine's test database, which every connection of its
 *   tests declares), for a plan on another database: read into the product's DDL and DML tree ({@link SetupTextReader}) and
 *   written by the target's own dialect (piece 3 of the one-edition close-out, the user's "okay": "declared by
 *   executeInDb and by a connection's setup SQL, adapted by the target database's SQL writer, the planner only
 *   carrying");</li>
 *   <li>anything else -- text of another language on another database, a statement the reader does not read -- is
 *   refused by name (invariant 4: never sent as written in the hope it runs).</li>
 * </ul>
 * A raw READ inside a query ({@code SqlSource.RawSql}, an {@code executeInDb} whose rows the body reads) is not setup: it
 * is sent as written wherever it runs, its labels each database's own (B4 (ii), register S447).
 */
final class ForeignSql {

    private ForeignSql() {
    }

    /** The one language whose text is read into the tree: the database type {@link SetupTextReader} reads the grammar of. */
    static final String READ = "H2";

    /** {@code statement}, one statement written for {@code writtenFor}, as a plan on {@code target} sends it:
     *  null when it is sent as written, else its tree (a {@link SqlDdl} or a {@link SqlDml}). */
    static @com.legend.base.Nullable Object tree(String statement, String writtenFor,
            com.legend.executionplan.DatabaseType target) {
        if (writtenFor.equals(target.name())) {
            return null;
        }
        if (!READ.equals(writtenFor)) {
            throw new com.legend.error.NotImplementedException("raw SQL written for " + writtenFor + " in a plan on "
                    + target.name() + ": only text written for " + READ + " is read into the tree for another database");
        }
        try {
            return SetupTextReader.read(statement);
        } catch (SetupTextReader.Unread u) {
            throw new com.legend.error.NotImplementedException("raw SQL written for " + writtenFor + ", in a plan on "
                    + target.name() + ", that the reader of " + READ + "'s text does not read (" + u.getMessage() + "): "
                    + statement);
        }
    }

    /** {@code statement} as the plan on {@code target} sends it, written by {@code dialect} where it is read. */
    static String sent(String statement, String writtenFor, com.legend.executionplan.DatabaseType target,
            SqlDialect dialect) {
        Object tree = tree(statement, writtenFor, target);
        return tree == null ? statement : written(tree, dialect);
    }

    /** A setup's steps as the plan on {@code target} carries them: each statement of a foreign author's text read into
     *  its tree step ({@link CsvSeed.Step.Schema}, {@link CsvSeed.Step.Clear}, {@link CsvSeed.Step.Values}). */
    static List<CsvSeed.Step> steps(List<CsvSeed.Step> steps, com.legend.executionplan.DatabaseType target) {
        List<CsvSeed.Step> out = new ArrayList<>(steps.size());
        for (CsvSeed.Step step : steps) {
            if (!(step instanceof CsvSeed.Step.Sql sql) || sql.writtenFor() == null
                    || sql.writtenFor().equals(target.name())) {
                out.add(step);
                continue;
            }
            for (String statement : com.legend.sql.RawSql.splitStatements(sql.text())) {
                Object tree = tree(statement, sql.writtenFor(), target);
                out.add(switch (tree) {
                    case SqlDdl d -> new CsvSeed.Step.Schema(d);
                    case SqlDml.DeleteAll d -> new CsvSeed.Step.Clear(d);
                    case SqlDml.InsertValues v -> new CsvSeed.Step.Values(v);
                    case null, default -> throw new IllegalStateException("the reader's statement as a setup step: "
                            + (tree == null ? "none" : tree.getClass().getSimpleName()));
                });
            }
        }
        return out;
    }

    private static String written(Object tree, SqlDialect dialect) {
        return switch (tree) {
            case SqlDdl d -> dialect.render(d);
            case SqlDml d -> dialect.render(d);
            default -> throw new IllegalStateException("the reader's statement: " + tree.getClass().getSimpleName());
        };
    }
}
