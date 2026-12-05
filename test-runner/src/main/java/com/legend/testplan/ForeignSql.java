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

    /** The meaning of an {@code executeInDb} call's text, by the call's own function (ruling 7, the user,
     *  2026-12-05): legend-engine's own ({@code Pure.Lite.EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS}, which the type-checker
     *  writes in legend-engine's edition) holds each value as the database does; {@code executeInDb} (lite's and
     *  legend-pure's) keeps every digit. Read off the function the call is, never an edition, a door or a mode. */
    static SetupTextReader.Meaning meaningOf(com.legend.model.FunctionId called) {
        return com.legend.builtin.Pure.AT_LEGEND_LITE_EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS.contains(called)
                ? SetupTextReader.Meaning.AS_THE_DATABASE_HOLDS : SetupTextReader.Meaning.EVERY_DIGIT;
    }

    /** {@code statement}, one statement written for {@code writtenFor}, as a plan on {@code target} sends it, its
     *  text's values meaning {@code meaning}: null when it is sent as written, else its tree (a {@link SqlDdl} or a
     *  {@link SqlDml}). */
    static @com.legend.base.Nullable Object tree(String statement, String writtenFor,
            com.legend.executionplan.DatabaseType target, SetupTextReader.Meaning meaning) {
        if (writtenFor.equals(target.name())) {
            return null;
        }
        if (!READ.equals(writtenFor)) {
            throw new com.legend.error.NotImplementedException("raw SQL written for " + writtenFor + " in a plan on "
                    + target.name() + ": only text written for " + READ + " is read into the tree for another database");
        }
        try {
            return SetupTextReader.read(statement, meaning);
        } catch (SetupTextReader.Unread u) {
            throw new com.legend.error.NotImplementedException("raw SQL written for " + writtenFor + ", in a plan on "
                    + target.name() + ", that the reader of " + READ + "'s text does not read (" + u.getMessage() + "): "
                    + statement);
        }
    }

    /** {@code statement} as the plan on {@code target} sends it, written by {@code dialect} where it is read, its
     *  text's values meaning {@code meaning}, the body's earlier tables in {@code columns}. */
    static String sent(String statement, String writtenFor, com.legend.executionplan.DatabaseType target,
            SqlDialect dialect, SetupTextReader.Meaning meaning, Columns columns) {
        Object tree = tree(statement, writtenFor, target, meaning);
        if (tree == null) {
            return statement;
        }
        columns.see(tree, dialect, meaning);
        return written(tree, dialect);
    }

    /**
     * THE DATE-TIME COLUMNS A BODY'S READ STATEMENTS DECLARED, by table (H2's names: case-insensitive), and the check
     * of a value against them (S181 on VALUES, ruling 7): under {@link SetupTextReader.Meaning#EVERY_DIGIT} (lite's
     * and legend-pure's {@code executeInDb}) a date-time value with more digits of a second than its column keeps on
     * the target -- a {@code TIMESTAMP} column the dialect's {@code timestampColumnDigits}, a {@code TIMESTAMP_NS} nine
     * -- is refused by name, the table, the column, the value, its digits and the digits kept, as {@code RowLoad}
     * refuses a cell; under {@link SetupTextReader.Meaning#AS_THE_DATABASE_HOLDS} (legend-engine's) the value is sent
     * whole, the database's to hold. One per body planned (the test planner's {@code TestKinds}); a table another body
     * created is not known here, and its values are the database's (the marked-tables form, BUILD.md's follow-up).
     */
    static final class Columns {
        /** Each table's columns, in their declared order, each its date-time kind or null. */
        private final java.util.Map<String, List<java.util.Map.Entry<String, SqlDdl.ColumnType.@com.legend.base.Nullable Kind>>>
                tables = new java.util.HashMap<>();

        private static String key(@com.legend.base.Nullable String schema, String table) {
            return ((schema == null ? "" : schema + ".") + table).toUpperCase(java.util.Locale.ROOT);
        }

        void see(Object tree, SqlDialect dialect, SetupTextReader.Meaning meaning) {
            switch (tree) {
                case SqlDdl.CreateTable ct -> {
                    List<java.util.Map.Entry<String, SqlDdl.ColumnType.@com.legend.base.Nullable Kind>> cols =
                            new ArrayList<>();
                    for (SqlDdl.Column c : ct.columns()) {
                        SqlDdl.ColumnType.Kind kind = c.type() instanceof SqlDdl.ColumnType.Plain p
                                && (p.kind() == SqlDdl.ColumnType.Kind.TIMESTAMP
                                        || p.kind() == SqlDdl.ColumnType.Kind.TIMESTAMP_NS) ? p.kind() : null;
                        cols.add(new java.util.AbstractMap.SimpleImmutableEntry<>(
                                c.name().toUpperCase(java.util.Locale.ROOT), kind));
                    }
                    tables.put(key(ct.schema(), ct.table()), cols);
                }
                case SqlDdl.DropTable dt -> tables.remove(key(dt.schema(), dt.table()));
                case SqlDml.InsertValues iv when meaning == SetupTextReader.Meaning.EVERY_DIGIT -> check(iv, dialect);
                default -> {
                }
            }
        }

        private void check(SqlDml.InsertValues iv, SqlDialect dialect) {
            String table = key(iv.schema(), iv.table());
            List<java.util.Map.Entry<String, SqlDdl.ColumnType.@com.legend.base.Nullable Kind>> declared =
                    tables.get(table);
            if (declared == null) {
                return;
            }
            List<String> names = new ArrayList<>();
            if (iv.columns().isEmpty()) {
                for (var c : declared) {
                    names.add(c.getKey());
                }
            } else {
                for (String c : iv.columns()) {
                    names.add(c.toUpperCase(java.util.Locale.ROOT));
                }
            }
            for (List<com.legend.sql.SqlExpr> row : iv.rows()) {
                for (int i = 0; i < row.size() && i < names.size(); i++) {
                    SqlDdl.ColumnType.@com.legend.base.Nullable Kind kind = kindOf(declared, names.get(i));
                    String text = dateTimeText(row.get(i));
                    if (kind == null || text == null) {
                        continue;
                    }
                    int kept = kind == SqlDdl.ColumnType.Kind.TIMESTAMP_NS ? 9 : dialect.timestampColumnDigits();
                    int digits = fractionDigits(text);
                    if (digits > kept) {
                        throw new com.legend.error.DataError("the table " + table + "'s column " + names.get(i)
                                + " is " + kind + ", which keeps " + kept + " fraction digits on "
                                + dialect.getClass().getSimpleName() + ", and its data holds '" + text + "', of "
                                + digits + ": refused, never cut (S181)");
                    }
                }
            }
        }

        private static SqlDdl.ColumnType.@com.legend.base.Nullable Kind kindOf(
                List<java.util.Map.Entry<String, SqlDdl.ColumnType.@com.legend.base.Nullable Kind>> declared,
                String name) {
            for (var c : declared) {
                if (c.getKey().equals(name)) {
                    return c.getValue();
                }
            }
            return null;
        }

        /** A value's date-time text where it is one: a string or a string cast to TIMESTAMP, in an ISO shape. */
        private static @com.legend.base.Nullable String dateTimeText(com.legend.sql.SqlExpr value) {
            com.legend.sql.SqlExpr v = value instanceof com.legend.sql.SqlExpr.Cast c ? c.value() : value;
            return v instanceof com.legend.sql.SqlExpr.StringLit s && ISO.matcher(s.value()).matches() ? s.value()
                    : null;
        }

        private static final java.util.regex.Pattern ISO = java.util.regex.Pattern.compile(
                "\\d{4}-\\d{2}-\\d{2}[ T]\\d{2}:\\d{2}:\\d{2}(\\.\\d{1,9})?");

        /** The digits of a second an ISO date-time's text carries, its zeros past the last other digit not counted. */
        private static int fractionDigits(String iso) {
            int dot = iso.indexOf('.');
            if (dot < 0) {
                return 0;
            }
            int end = iso.length();
            while (end > dot + 1 && iso.charAt(end - 1) == '0') {
                end--;
            }
            return end - dot - 1;
        }
    }

    /** A setup's steps as the plan on {@code target} carries them: each statement of a foreign author's text read into
     *  its tree step ({@link CsvSeed.Step.Schema}, {@link CsvSeed.Step.Clear}, {@link CsvSeed.Step.Values}). */
    static List<CsvSeed.Step> steps(List<CsvSeed.Step> steps, com.legend.executionplan.DatabaseType target,
            SqlDialect dialect) {
        // a connection's setup SQL is the connection's data, no call: lite's meaning, every digit the value's (no
        // statement of the corpus's 138 declares a column finer than a microsecond or holds such a value; BUILD.md's
        // follow-up)
        SetupTextReader.Meaning meaning = SetupTextReader.Meaning.EVERY_DIGIT;
        Columns columns = new Columns();
        List<CsvSeed.Step> out = new ArrayList<>(steps.size());
        for (CsvSeed.Step step : steps) {
            if (!(step instanceof CsvSeed.Step.Sql sql) || sql.writtenFor() == null
                    || sql.writtenFor().equals(target.name())) {
                out.add(step);
                continue;
            }
            for (String statement : com.legend.sql.RawSql.splitStatements(sql.text())) {
                Object tree = tree(statement, sql.writtenFor(), target, meaning);
                if (tree != null) {
                    columns.see(tree, dialect, meaning);
                }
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
