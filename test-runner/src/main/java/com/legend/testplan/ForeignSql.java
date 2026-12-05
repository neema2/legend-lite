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

    /**
     * What an {@code executeInDb} call's text means where the target keeps fewer digits of a second than a value holds
     * (ruling 7, the user, 2026-12-05: "the upstream compatibility editions can cut if that's what pure/engine do, we
     * should not cut timestamps in lite though"). Read off the call's own function ({@link #meaningOf}), never an
     * edition, a door or a mode: the type-checker chose the function in the code's edition.
     */
    enum Meaning {
        /** {@code executeInDb}, lite's and legend-pure's: every digit is the value's, and a value finer than its
         *  column keeps on the target is refused by name (S181: refused, never cut). */
        EVERY_DIGIT,
        /** legend-engine's {@code executeInDb} ({@code Pure.Lite.EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS}): the text is
         *  sent whole and the database holds each value as it does (Postgres and MySQL round, MariaDB cuts). */
        AS_THE_DATABASE_HOLDS
    }

    /** The meaning of a call of {@code called}: legend-engine's own function holds each value as the database does;
     *  {@code executeInDb} keeps every digit. */
    static Meaning meaningOf(com.legend.model.FunctionId called) {
        return com.legend.builtin.Pure.AT_LEGEND_LITE_EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS.contains(called)
                ? Meaning.AS_THE_DATABASE_HOLDS : Meaning.EVERY_DIGIT;
    }

    /** A statement as a plan on its target carries it: as written, or read into the product's tree. */
    sealed interface Placed permits Placed.AsWritten, Placed.Tree {
        /** Written for the target's own database: sent byte for byte (B4 (ii)). */
        record AsWritten() implements Placed {
        }

        /** Written for H2 on another database: read, and written by the target's dialect. */
        record Tree(SetupTextReader.Read read) implements Placed {
        }
    }

    /** {@code statement}, one statement written for {@code writtenFor}, as a plan on {@code target} carries it; refused
     *  by name where it is neither the target's text nor H2's, or where the reader does not read it. */
    static Placed placed(String statement, String writtenFor, com.legend.executionplan.DatabaseType target) {
        if (writtenFor.equals(target.name())) {
            return new Placed.AsWritten();
        }
        if (!READ.equals(writtenFor)) {
            throw new com.legend.error.NotImplementedException("raw SQL written for " + writtenFor + " in a plan on "
                    + target.name() + ": only text written for " + READ + " is read into the tree for another database");
        }
        try {
            return new Placed.Tree(SetupTextReader.read(statement));
        } catch (SetupTextReader.Unread u) {
            throw new com.legend.error.NotImplementedException("raw SQL written for " + writtenFor + ", in a plan on "
                    + target.name() + ", that the reader of " + READ + "'s text does not read (" + u.getMessage() + "): "
                    + statement);
        }
    }

    /** A raw READ ({@code SqlSource.RawSql}: an {@code executeInDb} whose rows the body reads), written for
     *  {@code writtenFor}, in a plan on {@code target}: sent as written where it is the target's text or H2's (B4 (ii),
     *  S447: its labels each database's own); text of any other database is refused by name (invariant 4). */
    static void admitRead(String writtenFor, com.legend.executionplan.DatabaseType target) {
        if (!writtenFor.equals(target.name()) && !READ.equals(writtenFor)) {
            throw new com.legend.error.NotImplementedException("a raw read written for " + writtenFor + " in a plan on "
                    + target.name() + ": a read is sent as written only on its own database or as " + READ + "'s text");
        }
    }

    /**
     * ONE BODY'S RAW SETUP, as its plan carries it: the plan's target and dialect, and the date-time columns the body's
     * read statements declared (by table, H2's names: case-insensitive), against which a value is checked under
     * {@link Meaning#EVERY_DIGIT}: a value with more digits of a second than its column keeps on the target -- a
     * {@code TIMESTAMP} the dialect's {@code timestampColumnDigits}, the database's finest its
     * {@code finestTimestampDigits} -- is refused by name, the table, the column, the value, its digits and the digits
     * kept, as {@code RowLoad} refuses a cell; under {@link Meaning#AS_THE_DATABASE_HOLDS} the value is sent whole. A
     * table another body created is not known here, and its values are the database's (the marked-tables form,
     * BUILD.md's follow-up).
     */
    static final class Body {
        private final com.legend.executionplan.DatabaseType target;
        private final SqlDialect dialect;
        /** Each table's columns in declared order, each its date-time kind, or null for any other. */
        private final java.util.Map<String, List<java.util.Map.Entry<String, SqlDdl.ColumnType.@com.legend.base.Nullable Kind>>>
                tables = new java.util.HashMap<>();

        Body(com.legend.executionplan.DatabaseType target, SqlDialect dialect) {
            this.target = target;
            this.dialect = dialect;
        }

        /** An {@code executeInDb} call's statements ({@code text}, written for {@code writtenFor}, the call's function
         *  {@code called}), each as the plan sends it and as its author wrote it (the ledger's record). */
        List<EffectPlanner.Statement> statements(String text, String writtenFor, com.legend.model.FunctionId called) {
            Meaning meaning = meaningOf(called);
            List<EffectPlanner.Statement> out = new ArrayList<>();
            for (String statement : com.legend.sql.RawSql.splitStatements(text)) {
                out.add(new EffectPlanner.Statement(sent(statement, writtenFor, meaning), statement, false));
            }
            return out;
        }

        /** {@code statement} as the plan on the target sends it, its values meaning {@code meaning}. */
        String sent(String statement, String writtenFor, Meaning meaning) {
            return switch (placed(statement, writtenFor, target)) {
                case Placed.AsWritten ignored -> statement;
                case Placed.Tree(SetupTextReader.Read read) -> written(see(read, meaning));
            };
        }

        /** A setup's steps as the plan carries them: each statement of a foreign author's text read into its tree step
         *  ({@link CsvSeed.Step.Schema}, {@link CsvSeed.Step.Clear}, {@link CsvSeed.Step.Values}). A connection's setup
         *  SQL is the connection's data, no call: lite's meaning, every digit the value's (no statement of the corpus's
         *  138 declares a column finer than a microsecond or holds such a value; BUILD.md's follow-up). */
        List<CsvSeed.Step> steps(List<CsvSeed.Step> steps) {
            List<CsvSeed.Step> out = new ArrayList<>(steps.size());
            for (CsvSeed.Step step : steps) {
                if (!(step instanceof CsvSeed.Step.Sql sql) || sql.writtenFor() == null
                        || sql.writtenFor().equals(target.name())) {
                    // not raw text, or the target's own: carried as it is, sent as written (B4 (ii))
                    out.add(step);
                    continue;
                }
                for (String statement : com.legend.sql.RawSql.splitStatements(sql.text())) {
                    Placed placed = placed(statement, sql.writtenFor(), target);
                    if (!(placed instanceof Placed.Tree(SetupTextReader.Read read))) {
                        throw new IllegalStateException("text written for " + sql.writtenFor() + " on " + target.name()
                                + " is read or refused, never sent as written");
                    }
                    out.add(switch (see(read, Meaning.EVERY_DIGIT)) {
                        case SetupTextReader.Read.Ddl(SqlDdl d) -> new CsvSeed.Step.Schema(d);
                        case SetupTextReader.Read.Delete(SqlDml.DeleteAll d) -> new CsvSeed.Step.Clear(d);
                        case SetupTextReader.Read.Insert(SqlDml.InsertValues v) -> new CsvSeed.Step.Values(v);
                    });
                }
            }
            return out;
        }

        private String written(SetupTextReader.Read read) {
            return switch (read) {
                case SetupTextReader.Read.Ddl(SqlDdl d) -> dialect.render(d);
                case SetupTextReader.Read.Insert(SqlDml.InsertValues v) -> dialect.render(v);
                case SetupTextReader.Read.Delete(SqlDml.DeleteAll d) -> dialect.render(d);
            };
        }

        /** {@code read}, seen: a table's date-time columns recorded, a row's values checked under {@code meaning}. */
        SetupTextReader.Read see(SetupTextReader.Read read, Meaning meaning) {
            switch (read) {
                case SetupTextReader.Read.Ddl(SqlDdl.CreateTable ct) -> {
                    List<java.util.Map.Entry<String, SqlDdl.ColumnType.@com.legend.base.Nullable Kind>> cols =
                            new ArrayList<>();
                    for (SqlDdl.Column c : ct.columns()) {
                        SqlDdl.ColumnType.Kind kind = c.type() instanceof SqlDdl.ColumnType.Plain p
                                && (p.kind() == SqlDdl.ColumnType.Kind.TIMESTAMP
                                        || p.kind() == SqlDdl.ColumnType.Kind.TIMESTAMP_FINEST) ? p.kind() : null;
                        cols.add(new java.util.AbstractMap.SimpleImmutableEntry<>(
                                c.name().toUpperCase(java.util.Locale.ROOT), kind));
                    }
                    tables.put(key(ct.schema(), ct.table()), cols);
                }
                case SetupTextReader.Read.Ddl(SqlDdl.DropTable dt) -> tables.remove(key(dt.schema(), dt.table()));
                case SetupTextReader.Read.Ddl ignored -> {
                }
                case SetupTextReader.Read.Insert(SqlDml.InsertValues iv) -> {
                    if (meaning == Meaning.EVERY_DIGIT) {
                        check(iv);
                    }
                }
                case SetupTextReader.Read.Delete ignored -> {
                }
            }
            return read;
        }

        private static String key(@com.legend.base.Nullable String schema, String table) {
            return ((schema == null ? "" : schema + ".") + table).toUpperCase(java.util.Locale.ROOT);
        }

        private void check(SqlDml.InsertValues iv) {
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
                    int kept = kind == SqlDdl.ColumnType.Kind.TIMESTAMP_FINEST ? dialect.finestTimestampDigits()
                            : dialect.timestampColumnDigits();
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

        /** A value's date-time text where it is one: a string, or a string cast to TIMESTAMP, in an ISO shape. */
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
}
