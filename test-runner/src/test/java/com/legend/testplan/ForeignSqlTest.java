// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.executionplan.DatabaseType;
import com.legend.sql.SqlDdl;
import com.legend.sql.dialect.SqlDialect;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A test's raw setup SQL by where it stands ({@link ForeignSql}) and the reader of H2's text ({@link SetupTextReader}): the
 *  setup-SQL build, 2026-12-05. */
class ForeignSqlTest {

    private static final ForeignSql.Meaning EVERY = ForeignSql.Meaning.EVERY_DIGIT;
    private static final ForeignSql.Meaning HELD = ForeignSql.Meaning.AS_THE_DATABASE_HOLDS;

    private static String sent(String statement, DatabaseType target, SqlDialect dialect) {
        return new ForeignSql.Body(target, dialect).sent(statement, "H2", EVERY);
    }

    private static SetupTextReader.Read read(String statement) {
        return ((ForeignSql.Placed.Tree) ForeignSql.placed(statement, "H2", DatabaseType.DuckDB)).read();
    }

    private static SqlDdl ddl(String statement) {
        return ((SetupTextReader.Read.Ddl) read(statement)).ddl();
    }

    @Test
    void textWrittenForThePlansOwnDatabaseIsSentAsWritten() {
        String s = "insert into T (else) values (1)";
        assertInstanceOf(ForeignSql.Placed.AsWritten.class, ForeignSql.placed(s, "H2", DatabaseType.H2));
        assertEquals(s, new ForeignSql.Body(DatabaseType.H2, new com.legend.sql.dialect.H2()).sent(s, "H2", EVERY));
        assertEquals("select 1", new ForeignSql.Body(DatabaseType.DuckDB, new com.legend.sql.dialect.DuckDb())
                .sent("select 1", "DuckDB", EVERY));
    }

    @Test
    void h2TextOnAnotherDatabaseIsReadAndWrittenByItsDialect() {
        String created = sent("Create Table testTable(quantity INT, else INT, f FLOAT)", DatabaseType.Postgres,
                new com.legend.sql.dialect.Postgres());
        // the dialect's names and types: a keyword quoted, H2's FLOAT a double
        assertTrue(created.contains("\"else\"") && created.contains("DOUBLE PRECISION"), created);
        assertInstanceOf(SetupTextReader.Read.Insert.class, read("insert into addressTable (id, name) values (1, 'Hoboken')"));
        assertInstanceOf(SqlDdl.DropSchema.class, ddl("Drop schema schemaB if exists cascade"));
        assertEquals(false, ((SqlDdl.CreateSchema) ddl("Create schema productSchema")).ifNotExists());
        // a key named after the columns is each column's own, set before the column is built
        SqlDdl.CreateTable keyed = (SqlDdl.CreateTable) ddl("Create Table K(a INT, b INT, PRIMARY KEY(B))");
        assertTrue(!keyed.columns().get(0).primaryKey() && keyed.columns().get(1).primaryKey());
    }

    @Test
    void whatTheReaderDoesNotReadIsRefusedByName_neverSentAsWritten() {
        for (String s : new String[] {"select count(*) from bar_t", "alter table T add column c INT",
                "drop table T", "Drop schema S cascade", "Drop schema if exists S", "Create Table T(t TIME)",
                "Create Table T(t TIMESTAMP(3))", "insert into T select * from U", "insert into T values (f(1))",
                // the audit of the setup-SQL build, its S1: every partial read refused by name
                "Create Table T(t TIMESTAMP(7))", "Create Table T(t TIMESTAMP(8))",
                "Create global temporary table T(id INT)",
                // the confirming audit: H2 makes a bare CREATE TEMPORARY TABLE a GLOBAL one
                "Create temporary table T(id INT)",
                "insert into T values (CAST('2014-12-04 15:22:23' AS TIMESTAMP(9)))",
                "insert into T values (CAST('a' AS VARCHAR(10)))", "insert into T values (CAST(1.5 AS FLOAT(24)))",
                "insert into T values (CAST('10:00:00' AS TIME))",
                "insert into T values (TIMESTAMP '2014-12-04 15:22:23.1234567')",
                "insert into T values (CAST('2014-12-04 15:22:23.123456789' AS TIMESTAMP))",
                "Create Table T(v VARCHAR(99999999999))"}) {
            com.legend.error.NotImplementedException e = assertThrows(com.legend.error.NotImplementedException.class,
                    () -> ForeignSql.placed(s, "H2", DatabaseType.DuckDB), s);
            assertTrue(e.getMessage().contains("does not read"), e.getMessage());
        }
        // H2's +, - and * between numbers, the database's to compute (ExecuteInDbDuckDbTest: 'values (41 + 1)'); '/'
        // and arithmetic on what is no number refused by name (the gate of the confirming audit's fixes, 2026-12-06)
        assertTrue(sent("insert into T (id) values (41 + 1 * 2 - 3)", DatabaseType.DuckDB,
                new com.legend.sql.dialect.DuckDb()).contains("41"));
        for (String s : new String[] {"insert into T values (4 / 2)", "insert into T values ('a' + 1)"}) {
            assertThrows(com.legend.error.NotImplementedException.class,
                    () -> ForeignSql.placed(s, "H2", DatabaseType.DuckDB), s);
        }
        // the session's own temporary table is read
        assertTrue(((SqlDdl.CreateTable) ddl("Create local temporary table T(id INT)")).temporary());
        // six digits, or zeros past them, are kept by the tree's TIMESTAMP
        assertInstanceOf(SetupTextReader.Read.Insert.class,
                read("insert into T values (TIMESTAMP '2014-12-04 15:22:23.123456000')"));
    }

    @Test
    void textOfAnotherLanguageOnAnotherDatabaseIsRefusedByName() {
        com.legend.error.NotImplementedException e = assertThrows(com.legend.error.NotImplementedException.class,
                () -> ForeignSql.placed("select 1", "Postgres", DatabaseType.DuckDB));
        assertTrue(e.getMessage().contains("only text written for H2"), e.getMessage());
    }

    /** A raw read is sent as written on its own database or as H2's text; any other database's is refused by name
     *  (invariant 4; the audit's note: RawSql.writtenFor was read by nobody). */
    @Test
    void aRawReadWrittenForNeitherTheTargetNorH2IsRefusedByName() {
        ForeignSql.admitRead("H2", DatabaseType.DuckDB);
        ForeignSql.admitRead("DuckDB", DatabaseType.DuckDB);
        com.legend.error.NotImplementedException e = assertThrows(com.legend.error.NotImplementedException.class,
                () -> ForeignSql.admitRead("Postgres", DatabaseType.DuckDB));
        assertTrue(e.getMessage().contains("a raw read written for Postgres"), e.getMessage());
    }

    /** Ruling 7 (the user, 2026-12-05) and the audit's M1: H2's TIMESTAMP(9) is the database's finest date-time in every
     *  edition -- never a declaration a database refuses; legend-engine's executeInDb sends a finer value whole for the
     *  database to hold, lite's and legend-pure's refuse it by name. The meaning is the call's own function's. */
    @Test
    void timestamp9IsTheDatabasesFinest_andAFinerValueIsHeldOrRefusedByTheCallsFunction() {
        assertEquals(HELD, ForeignSql.meaningOf(com.legend.builtin.Pure.AT_LEGEND_LITE_EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS.get(1)));
        assertEquals(EVERY, ForeignSql.meaningOf(com.legend.builtin.Pure.AT_RELATIONAL_METAMODEL_EXECUTE_EXECUTE_IN_DB.get(1)));
        String created = "Create Table tradeTable(id INT, settlementDateTime TIMESTAMP(9))";
        assertEquals(new SqlDdl.ColumnType.Plain(SqlDdl.ColumnType.Kind.TIMESTAMP_FINEST),
                ((SqlDdl.CreateTable) ddl(created)).columns().get(1).type());
        String insert = "insert into tradeTable (id, settlementDateTime) values (7, '2014-12-04 15:22:23.123456789')";
        for (Object[] db : new Object[][] {{DatabaseType.Postgres, new com.legend.sql.dialect.Postgres(), "TIMESTAMP"},
                {DatabaseType.MariaDB, new com.legend.sql.dialect.MariaDb(), "DATETIME(6)"},
                {DatabaseType.MySQL, new com.legend.sql.dialect.MySql(), "DATETIME(6)"}}) {
            DatabaseType type = (DatabaseType) db[0];
            SqlDialect dialect = (SqlDialect) db[1];
            for (ForeignSql.Meaning meaning : ForeignSql.Meaning.values()) {
                ForeignSql.Body body = new ForeignSql.Body(type, dialect);
                String made = body.sent(created, "H2", meaning);
                // the declaration is the database's finest, never refused
                assertTrue(made.contains((String) db[2]) && !made.contains("TIMESTAMP_NS"), made);
                if (meaning == HELD) {
                    // legend-engine's: the value whole, the database's to round or cut
                    assertTrue(body.sent(insert, "H2", meaning).contains("'2014-12-04 15:22:23.123456789'"));
                } else {
                    // lite's and legend-pure's: a cut value refused by name, the digits kept named
                    com.legend.error.DataError e = assertThrows(com.legend.error.DataError.class,
                            () -> body.sent(insert, "H2", meaning));
                    assertTrue(e.getMessage().contains("keeps 6") && e.getMessage().contains("S181"), e.getMessage());
                }
            }
        }
        // where the database's finest keeps nine, the value is kept whole in every meaning
        ForeignSql.Body duck = new ForeignSql.Body(DatabaseType.DuckDB, new com.legend.sql.dialect.DuckDb());
        assertTrue(duck.sent(created, "H2", EVERY).contains("TIMESTAMP_NS"));
        assertTrue(duck.sent(insert, "H2", EVERY).contains("123456789"));
    }

    /** Lite's and legend-pure's meaning (S181 on VALUES): a value with more digits of a second than a TIMESTAMP column
     *  keeps on the target is refused by name, the column read from the body's own CREATE; one it keeps is sent. */
    @Test
    void underEveryDigitAValueFinerThanATimestampKeepsIsRefusedByName() {
        ForeignSql.Body body = new ForeignSql.Body(DatabaseType.DuckDB, new com.legend.sql.dialect.DuckDb());
        body.sent("Create Table T(id INT, ts TIMESTAMP)", "H2", EVERY);
        com.legend.error.DataError e = assertThrows(com.legend.error.DataError.class, () -> body.sent(
                "insert into T (id, ts) values (1, '2014-12-04 15:22:23.123456789')", "H2", EVERY));
        assertTrue(e.getMessage().contains("'2014-12-04 15:22:23.123456789'") && e.getMessage().contains("keeps 6")
                && e.getMessage().contains("S181"), e.getMessage());
        // zeros past the last digit are no digit
        assertTrue(body.sent("insert into T values (1, '2014-12-04 15:22:23.123456000')", "H2", EVERY)
                .contains("123456000"));
        // legend-engine's meaning sends the same value whole
        assertTrue(body.sent("insert into T (id, ts) values (1, '2014-12-04 15:22:23.123456789')", "H2", HELD)
                .contains("123456789"));
    }

    /** The confirming audit's lite exception, closed by refusal: under lite's and legend-pure's meaning a value finer
     *  than the target's TIMESTAMP keeps, into a table whose declaration the body does not hold, is refused by name --
     *  lite never cuts what it cannot see; legend-engine's meaning sends it whole. */
    @Test
    void underEveryDigitAFineValueIntoATableTheBodyDidNotDeclareIsRefusedByName() {
        String insert = "insert into U (id, ts) values (1, '2014-12-04 15:22:23.123456789')";
        ForeignSql.Body body = new ForeignSql.Body(DatabaseType.Postgres, new com.legend.sql.dialect.Postgres());
        com.legend.error.DataError e = assertThrows(com.legend.error.DataError.class,
                () -> body.sent(insert, "H2", EVERY));
        assertTrue(e.getMessage().contains("did not declare") && e.getMessage().contains("keeps 6")
                && e.getMessage().contains("S181"), e.getMessage());
        assertTrue(body.sent("insert into U (id, ts) values (1, '2014-12-04 15:22:23.123456')", "H2", EVERY)
                .contains("123456"));
        assertTrue(body.sent(insert, "H2", HELD).contains("123456789"));
    }

    /** The final audit (2026-12-06): under lite's and legend-pure's meaning a string cell of a DATE or date-time column
     *  that is not the strict ISO shape is refused by name -- a database may NULL it (SQLite's date('2015-8-15')) or
     *  read it otherwise; legend-engine's meaning sends it whole, the database's to hold. */
    @Test
    void underEveryDigitACellNotInTheIsoShapeIsRefusedByName() {
        ForeignSql.Body body = new ForeignSql.Body(DatabaseType.DuckDB, new com.legend.sql.dialect.DuckDb());
        body.sent("Create Table T(id INT, d DATE, ts TIMESTAMP)", "H2", EVERY);
        for (String cell : new String[] {"(1, '2015-8-15', NULL)", "(1, NULL, '2015-08-15 10:00')",
                "(1, NULL, '2015-08-15')", "(1, NULL, '2015-08-15 10:00:00.1234567891')",
                "(1, NULL, '2015-08-15 10:00:00+01:00')"}) {
            com.legend.error.DataError e = assertThrows(com.legend.error.DataError.class,
                    () -> body.sent("insert into T values " + cell, "H2", EVERY), cell);
            assertTrue(e.getMessage().contains("not the ISO") && e.getMessage().contains("S181"), e.getMessage());
            // legend-engine's meaning: the cell whole, the database's to read
            assertTrue(body.sent("insert into T values " + cell, "H2", HELD).contains(cell.substring(4, 14)), cell);
        }
        assertTrue(body.sent("insert into T values (1, '2015-08-15', '2015-08-15T10:00:00')", "H2", EVERY)
                .contains("2015-08-15T10:00:00"));
    }

    /** Part 4: a schema's drop takes what it holds on every database that reads it; MariaDB's and MySQL's schema is a
     *  database, dropped whole without the word CASCADE their grammars refuse. */
    @Test
    void aSchemasDropTakesWhatItHoldsInEachDatabasesOwnWords() {
        String drop = "Drop schema schemaB if exists cascade";
        assertTrue(sent(drop, DatabaseType.DuckDB, new com.legend.sql.dialect.DuckDb()).endsWith(" cascade;"));
        for (Object[] mariaLike : new Object[][] {{DatabaseType.MariaDB, new com.legend.sql.dialect.MariaDb()},
                {DatabaseType.MySQL, new com.legend.sql.dialect.MySql()}}) {
            String sent = sent(drop, (DatabaseType) mariaLike[0], (SqlDialect) mariaLike[1]);
            assertTrue(sent.startsWith("Drop schema if exists ") && !sent.contains("cascade"), sent);
        }
    }

    /** The Snowflake fold (decision D8's shape, the user's ruling 3): a name the store declares bare is folded to upper
     *  case; a name declared quoted keeps its case. */
    @Test
    void snowflakeFoldsABareDeclaredNameAndKeepsAQuotedOne() {
        com.legend.sql.dialect.Snowflake sf = new com.legend.sql.dialect.Snowflake();
        assertEquals("\"PERSONTABLE\"", sf.physicalName("personTable"));
        assertEquals("\"firstName\"", sf.physicalName("\"firstName\""));
        assertTrue(sf.bareNameReaches("PERSONTABLE") && !sf.bareNameReaches("PersonTable"));
        String created = sent("Create Table personTable(id INT, \"lastName\" VARCHAR(20))", DatabaseType.Snowflake, sf);
        assertTrue(created.contains("\"PERSONTABLE\"") && created.contains("\"ID\"")
                && created.contains("\"lastName\""), created);
    }

    /** Part 5: Snowflake's CREATE SCHEMA, an arm of the DDL switch, puts the session back in the schema it began in; the
     *  schema declared bare is folded to upper case (the fold). The text only: the build ran nothing against Snowflake;
     *  the arm and the fold need the Snowflake lanes. */
    @Test
    void snowflakesSchemaCreationKeepsTheSessionsSchema() {
        assertEquals("EXECUTE IMMEDIATE $$ DECLARE s VARCHAR DEFAULT CURRENT_SCHEMA(); BEGIN CREATE SCHEMA"
                + " \"PRODUCTSCHEMA\"; IF (s IS NOT NULL) THEN EXECUTE IMMEDIATE 'USE SCHEMA \"' || REPLACE(:s, '\"',"
                + " '\"\"') || '\"'; END IF; END; $$", sent("Create schema productSchema", DatabaseType.Snowflake,
                new com.legend.sql.dialect.Snowflake()));
    }
}
