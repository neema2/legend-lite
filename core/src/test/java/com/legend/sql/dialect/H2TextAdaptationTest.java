// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.sql.dialect;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * THE PRODUCT'S DUCKDB AND POSTGRES ADAPT TEXT WRITTEN FOR H2 (the one-edition program's raw-SQL build, 2026-12-04; the
 * user, that day: "Only makes sense to do both I think"; "I think the product tradeoff is worth doing to get rid of both
 * threading ... Seems way worse to have this weird threading of options and callbacks all throughput the product code
 * vs adding crappy sql rewrite into product"). Each rule of {@link H2Text}, on each of the two dialects that apply it
 * ({@link SqlDialect#raw}, the statement and the database its connection declares, the plan's own data); and every
 * other case as written: a statement written for the session's own database, one whose connection declares none, and
 * H2's text on every other dialect. Until this build the tests' harness's own subclasses of these two dialects applied
 * it, and the product ran every raw statement as written.
 */
class H2TextAdaptationTest {

    private static final String H2 = "H2";

    private static final SqlDialect DUCKDB = new DuckDb();
    private static final SqlDialect POSTGRES = new Postgres();

    private static String duck(String h2) {
        return DUCKDB.raw(h2, H2);
    }

    private static String pg(String h2) {
        return POSTGRES.raw(h2, H2);
    }

    @Test
    void currentTimestampLosesItsParentheses() {
        assertEquals("insert into t values (CURRENT_TIMESTAMP)", duck("insert into t values (CURRENT_TIMESTAMP())"));
        assertEquals("insert into t values (CURRENT_TIMESTAMP)", pg("insert into t values (current_timestamp())"));
    }

    @Test
    void h2VersionIsTheEnginesH2() {
        assertEquals("select '" + H2Text.H2_DIALECT_VERSION + "'", duck("select H2VERSION()"));
        assertEquals("select '" + H2Text.H2_DIALECT_VERSION + "'", pg("select h2version( )"));
    }

    @Test
    void anUnaliasedCountStarKeepsH2sName() {
        assertEquals("select count(*) AS \"COUNT(*)\" from t", duck("select count(*) from t"));
        assertEquals("select count(*) AS \"COUNT(*)\", 1 from t", pg("select count( * ), 1 from t"));
        // inside a larger expression an alias would be a syntax error: left alone
        assertEquals("select count(*) + 1 from t", duck("select count(*) + 1 from t"));
    }

    @Test
    void schemaStatementsTakeTheTargetsOrderAndAreIdempotent() {
        assertEquals("Drop schema if exists s cascade", duck("Drop schema s if exists cascade"));
        assertEquals("Drop schema if exists s cascade", pg("drop schema s if exists cascade"));
        assertEquals("Create schema if not exists s", duck("create schema s"));
        assertEquals("Create schema if not exists s", pg("Create schema s"));
        // already idempotent: as written
        assertEquals("create schema if not exists s", duck("create schema if not exists s"));
    }

    @Test
    void createTableQuotesItsColumnNamesAndReadsH2sKinds() {
        String h2 = "Create Table t(id INT, default VARCHAR(20), f FLOAT, b BIT, c CLOB, PRIMARY KEY(id))";
        assertEquals("Create Table t(\"id\" INT, \"default\" VARCHAR(20), \"f\" DOUBLE, \"b\" BOOLEAN, \"c\" TEXT,"
                + " PRIMARY KEY(id))", duck(h2));
        // Postgres: its own DOUBLE PRECISION, a bare name folded to lower case as Postgres folds it
        assertEquals("Create Table t(\"id\" INT, \"default\" VARCHAR(20), \"f\" DOUBLE PRECISION, \"b\" BOOLEAN,"
                + " \"c\" TEXT, PRIMARY KEY(id))", pg(h2));
    }

    @Test
    void postgresSpellsItsOwnTypesAndFoldsBareNames() {
        assertEquals("Create Table t(\"name\" VARCHAR(5), \"tiny\" SMALLINT, \"d\" DOUBLE PRECISION)",
                pg("Create Table t(NAME VARCHAR(5), TINY TINYINT, D DOUBLE)"));
        // DuckDB's names and types as H2 wrote them
        assertEquals("Create Table t(\"NAME\" VARCHAR(5), \"TINY\" TINYINT, \"D\" DOUBLE)",
                duck("Create Table t(NAME VARCHAR(5), TINY TINYINT, D DOUBLE)"));
        // a quoted name is kept; its type part is still read as H2 means it
        assertEquals("Create Table t(\"Q\" DOUBLE PRECISION)", pg("Create Table t(\"Q\" FLOAT)"));
    }

    @Test
    void insertQuotesItsColumnList() {
        assertEquals("Insert into t (\"id\", \"default\") values (7, 'x')",
                duck("Insert into t (id, default) values (7, 'x')"));
        assertEquals("Insert into t (\"id\", \"default\", \"Q\") values (7, 'x', 1)",
                pg("Insert into t (ID, DEFAULT, \"Q\") values (7, 'x', 1)"));
    }

    @Test
    void textWrittenForAnotherDatabaseRunsAsWritten() {
        String text = "Create Table t(id INT, f FLOAT); select CURRENT_TIMESTAMP(), count(*) from t";
        for (String writtenFor : new String[] {"DuckDB", "Postgres", "SQLite", null}) {
            assertEquals(text, DUCKDB.raw(text, writtenFor), "DuckDB, written for " + writtenFor);
            assertEquals(text, POSTGRES.raw(text, writtenFor), "Postgres, written for " + writtenFor);
        }
    }

    @Test
    void everyOtherDialectRunsH2sTextAsWritten() {
        String text = "Create Table t(id INT, default VARCHAR(20), f FLOAT)";
        for (SqlDialect other : List.of(new H2(), new SQLite(), new MariaDb(), new MySql(), new Trino(), new ClickHouse(),
                new Snowflake(), new Databricks(), new BigQuery())) {
            assertEquals(text, other.raw(text, H2), other.getClass().getSimpleName());
        }
    }
}
