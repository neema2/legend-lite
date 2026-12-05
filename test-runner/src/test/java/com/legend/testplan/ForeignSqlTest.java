// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.executionplan.DatabaseType;
import com.legend.sql.SqlDdl;
import com.legend.sql.SqlDml;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A test's raw setup SQL by where it stands ({@link ForeignSql}) and the reader of H2's text ({@link SetupTextReader}): the
 *  setup-SQL build, 2026-12-05. */
class ForeignSqlTest {

    private static final SetupTextReader.Meaning EVERY = SetupTextReader.Meaning.EVERY_DIGIT;
    private static final SetupTextReader.Meaning HELD = SetupTextReader.Meaning.AS_THE_DATABASE_HOLDS;

    @Test
    void textWrittenForThePlansOwnDatabaseIsSentAsWritten() {
        String s = "insert into T (else) values (1)";
        assertNull(ForeignSql.tree(s, "H2", DatabaseType.H2, EVERY));
        assertEquals(s, ForeignSql.sent(s, "H2", DatabaseType.H2, new com.legend.sql.dialect.H2(), EVERY, new ForeignSql.Columns()));
        assertEquals("select 1", ForeignSql.sent("select 1", "DuckDB", DatabaseType.DuckDB,
                new com.legend.sql.dialect.DuckDb(), EVERY, new ForeignSql.Columns()));
    }

    @Test
    void h2TextOnAnotherDatabaseIsReadAndWrittenByItsDialect() {
        String created = ForeignSql.sent("Create Table testTable(quantity INT, else INT, f FLOAT)", "H2",
                DatabaseType.Postgres, new com.legend.sql.dialect.Postgres(), EVERY, new ForeignSql.Columns());
        // the dialect's names and types: a keyword quoted, H2's FLOAT a double
        assertTrue(created.contains("\"else\"") && created.contains("DOUBLE PRECISION"), created);
        assertInstanceOf(SqlDml.InsertValues.class,
                ForeignSql.tree("insert into addressTable (id, name) values (1, 'Hoboken')", "H2", DatabaseType.DuckDB, EVERY));
        assertInstanceOf(SqlDdl.DropSchema.class,
                ForeignSql.tree("Drop schema schemaB if exists cascade", "H2", DatabaseType.DuckDB, EVERY));
        assertEquals(false, ((SqlDdl.CreateSchema) ForeignSql.tree("Create schema productSchema", "H2",
                DatabaseType.DuckDB, EVERY)).ifNotExists());
    }

    @Test
    void whatTheReaderDoesNotReadIsRefusedByName_neverSentAsWritten() {
        for (String s : new String[] {"select count(*) from bar_t", "alter table T add column c INT",
                "drop table T", "Drop schema S cascade", "Drop schema if exists S", "Create Table T(t TIME)",
                "Create Table T(t TIMESTAMP(3))", "insert into T select * from U", "insert into T values (f(1))"}) {
            com.legend.error.NotImplementedException e = assertThrows(com.legend.error.NotImplementedException.class,
                    () -> ForeignSql.tree(s, "H2", DatabaseType.DuckDB, EVERY), s);
            assertTrue(e.getMessage().contains("does not read"), e.getMessage());
        }
    }

    @Test
    void textOfAnotherLanguageOnAnotherDatabaseIsRefusedByName() {
        com.legend.error.NotImplementedException e = assertThrows(com.legend.error.NotImplementedException.class,
                () -> ForeignSql.tree("select 1", "Postgres", DatabaseType.DuckDB, EVERY));
        assertTrue(e.getMessage().contains("only text written for H2"), e.getMessage());
    }

    @Test
    void h2sNanosecondTimestampIsTheProductsNanosecondColumn() {
        SqlDdl.CreateTable t = (SqlDdl.CreateTable) ForeignSql.tree("Create Table T(ts TIMESTAMP(9), d TIMESTAMP)",
                "H2", DatabaseType.Postgres, EVERY);
        assertEquals(new SqlDdl.ColumnType.Plain(SqlDdl.ColumnType.Kind.TIMESTAMP_NS), t.columns().get(0).type());
        assertEquals(new SqlDdl.ColumnType.Plain(SqlDdl.ColumnType.Kind.TIMESTAMP), t.columns().get(1).type());
    }

    /** Ruling 7 (the user, 2026-12-05): legend-engine's executeInDb holds each value as the database does -- H2's
     *  TIMESTAMP(9) is the database's finest date-time, and a finer value is sent whole for the database to hold;
     *  lite's and legend-pure's keep every digit. The meaning is the call's own function's. */
    @Test
    void legendEnginesExecuteInDbHoldsEachValueAsTheDatabaseDoes() {
        assertEquals(HELD, ForeignSql.meaningOf(com.legend.builtin.Pure.AT_LEGEND_LITE_EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS.get(1)));
        assertEquals(EVERY, ForeignSql.meaningOf(com.legend.builtin.Pure.AT_RELATIONAL_METAMODEL_EXECUTE_EXECUTE_IN_DB.get(1)));
        String created = "Create Table tradeTable(id INT, settlementDateTime TIMESTAMP(9))";
        assertEquals(new SqlDdl.ColumnType.Plain(SqlDdl.ColumnType.Kind.TIMESTAMP_FINEST),
                ((SqlDdl.CreateTable) ForeignSql.tree(created, "H2", DatabaseType.Postgres, HELD)).columns().get(1).type());
        ForeignSql.Columns columns = new ForeignSql.Columns();
        String onPostgres = ForeignSql.sent(created, "H2", DatabaseType.Postgres, new com.legend.sql.dialect.Postgres(),
                HELD, columns);
        assertTrue(onPostgres.contains("TIMESTAMP") && !onPostgres.contains("TIMESTAMP_NS"), onPostgres);
        assertTrue(ForeignSql.sent(created, "H2", DatabaseType.MariaDB, new com.legend.sql.dialect.MariaDb(), HELD,
                new ForeignSql.Columns()).contains("DATETIME(6)"));
        assertTrue(ForeignSql.sent(created, "H2", DatabaseType.DuckDB, new com.legend.sql.dialect.DuckDb(), HELD,
                new ForeignSql.Columns()).contains("TIMESTAMP_NS"));
        // the value sent whole: the database's to round (Postgres) or cut (MariaDB), never refused here
        String insert = "insert into tradeTable (id, settlementDateTime) values (7, '2014-12-04 15:22:23.123456789')";
        assertTrue(ForeignSql.sent(insert, "H2", DatabaseType.Postgres, new com.legend.sql.dialect.Postgres(), HELD,
                columns).contains("'2014-12-04 15:22:23.123456789'"));
    }

    /** Lite's and legend-pure's meaning (S181 on VALUES): a value with more digits of a second than its column keeps
     *  on the target is refused by name, the column read from the body's own CREATE; one the column keeps is sent. */
    @Test
    void underEveryDigitAValueFinerThanItsColumnKeepsIsRefusedByName() {
        com.legend.sql.dialect.DuckDb duck = new com.legend.sql.dialect.DuckDb();
        ForeignSql.Columns columns = new ForeignSql.Columns();
        ForeignSql.sent("Create Table T(id INT, ts TIMESTAMP, ns TIMESTAMP(9))", "H2", DatabaseType.DuckDB, duck, EVERY,
                columns);
        // a TIMESTAMP keeps six on DuckDB: nine digits refused, naming the value and the digits kept
        com.legend.error.DataError e = assertThrows(com.legend.error.DataError.class, () -> ForeignSql.sent(
                "insert into T (id, ts) values (1, '2014-12-04 15:22:23.123456789')", "H2", DatabaseType.DuckDB, duck,
                EVERY, columns));
        assertTrue(e.getMessage().contains("'2014-12-04 15:22:23.123456789'") && e.getMessage().contains("keeps 6")
                && e.getMessage().contains("S181"), e.getMessage());
        // the nanosecond column keeps nine; zeros past the last digit are no digit
        assertTrue(ForeignSql.sent("insert into T (id, ns) values (1, '2014-12-04 15:22:23.123456789')", "H2",
                DatabaseType.DuckDB, duck, EVERY, columns).contains("123456789"));
        assertTrue(ForeignSql.sent("insert into T values (1, '2014-12-04 15:22:23.123456000', null)", "H2",
                DatabaseType.DuckDB, duck, EVERY, columns).contains("123456000"));
        // legend-engine's meaning sends the same value whole
        assertTrue(ForeignSql.sent("insert into T (id, ts) values (1, '2014-12-04 15:22:23.123456789')", "H2",
                DatabaseType.DuckDB, duck, HELD, columns).contains("123456789"));
    }

    /** Part 3 of the setup-SQL build: H2's TIMESTAMP(9) on a database whose timestamps keep microseconds is refused by
     *  name, never cut and never sent for the database to round (register S181, RULED 2026-11-10: "refused, never
     *  cut"); where the database keeps nanoseconds, its own nanosecond type. */
    @Test
    void aNanosecondColumnIsRefusedByNameWhereTheDatabaseKeepsMicroseconds() {
        String created = "Create Table tradeTable(id INT, settlementDateTime TIMESTAMP(9))";
        for (var refusing : java.util.List.of(new Object[] {DatabaseType.Postgres, new com.legend.sql.dialect.Postgres()},
                new Object[] {DatabaseType.MariaDB, new com.legend.sql.dialect.MariaDb()},
                new Object[] {DatabaseType.MySQL, new com.legend.sql.dialect.MySql()})) {
            RuntimeException e = assertThrows(RuntimeException.class, () -> ForeignSql.sent(created, "H2",
                    (DatabaseType) refusing[0], (com.legend.sql.dialect.SqlDialect) refusing[1], EVERY, new ForeignSql.Columns()));
            assertTrue(e.getMessage().contains("TIMESTAMP_NS") && e.getMessage().contains("microseconds"),
                    e.getMessage());
        }
        assertTrue(ForeignSql.sent(created, "H2", DatabaseType.DuckDB, new com.legend.sql.dialect.DuckDb(), EVERY, new ForeignSql.Columns())
                .contains("TIMESTAMP_NS"));
    }

    /** The Snowflake fold (decision D8's shape): a name the store declares bare is folded to upper case; a name
     *  declared quoted keeps its case. */
    @Test
    void snowflakeFoldsABareDeclaredNameAndKeepsAQuotedOne() {
        com.legend.sql.dialect.Snowflake sf = new com.legend.sql.dialect.Snowflake();
        assertEquals("\"PERSONTABLE\"", sf.physicalName("personTable"));
        assertEquals("\"firstName\"", sf.physicalName("\"firstName\""));
        assertTrue(sf.bareNameReaches("PERSONTABLE") && !sf.bareNameReaches("PersonTable"));
        String created = ForeignSql.sent("Create Table personTable(id INT, \"lastName\" VARCHAR(20))", "H2",
                DatabaseType.Snowflake, sf, EVERY, new ForeignSql.Columns());
        assertTrue(created.contains("\"PERSONTABLE\"") && created.contains("\"ID\"")
                && created.contains("\"lastName\""), created);
    }

    /** Part 4: a schema's drop takes what it holds on every database that reads it; MariaDB's and MySQL's schema is a
     *  database, dropped whole without the word CASCADE their grammars refuse. */
    @Test
    void aSchemasDropTakesWhatItHoldsInEachDatabasesOwnWords() {
        String drop = "Drop schema schemaB if exists cascade";
        assertTrue(ForeignSql.sent(drop, "H2", DatabaseType.DuckDB, new com.legend.sql.dialect.DuckDb(), EVERY, new ForeignSql.Columns())
                .endsWith(" cascade;"));
        for (var mariaLike : java.util.List.of(new Object[] {DatabaseType.MariaDB, new com.legend.sql.dialect.MariaDb()},
                new Object[] {DatabaseType.MySQL, new com.legend.sql.dialect.MySql()})) {
            String sent = ForeignSql.sent(drop, "H2", (DatabaseType) mariaLike[0],
                    (com.legend.sql.dialect.SqlDialect) mariaLike[1], EVERY, new ForeignSql.Columns());
            assertTrue(sent.startsWith("Drop schema if exists ") && !sent.contains("cascade"), sent);
        }
    }

    /** Part 5: Snowflake's CREATE SCHEMA, an arm of the DDL switch, puts the session back in the schema it began in;
     *  the schema declared bare is folded to upper case (the fold, "Yes on fold"). The text only: the build ran
     *  nothing against Snowflake; the arm and the fold need the Snowflake lanes. */
    @Test
    void snowflakesSchemaCreationKeepsTheSessionsSchema() {
        String sent = ForeignSql.sent("Create schema productSchema", "H2", DatabaseType.Snowflake,
                new com.legend.sql.dialect.Snowflake(), EVERY, new ForeignSql.Columns());
        assertEquals("EXECUTE IMMEDIATE $$ DECLARE s VARCHAR DEFAULT CURRENT_SCHEMA(); BEGIN CREATE SCHEMA"
                + " \"PRODUCTSCHEMA\"; IF (s IS NOT NULL) THEN EXECUTE IMMEDIATE 'USE SCHEMA \"' || REPLACE(:s, '\"',"
                + " '\"\"') || '\"'; END IF; END; $$", sent);
    }
}
