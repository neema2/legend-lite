// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testbackend;

import com.legend.database.Databases;
import com.legend.exec.Sessions;
import com.legend.model.ConnectionDefinition.DatabaseType;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.stream.Collectors;

/**
 * THE registry of the tests' databases (the dialect program's Phase 6): each declared {@link DatabaseType} to the
 * {@link TestBackend} its tests run on, as {@code exec.Connectors} gives it its connector and {@code Databases} its
 * dialect. Every type is listed, none with a {@code default} arm: a type no backend is built for is refused by name.
 */
public final class TestBackends {

    private TestBackends() {
    }

    /** The settings a test's OWN H2 connection is opened with, on its URL ({@code ;NAME=VALUE} each): the H2 dialect's
     *  non-keywords (its session statement, which a plan's run sends first) and the settings its database must have
     *  ({@code SqlDialect.databaseSettings}, which a plan's target carries and exec writes where it opens an in-memory
     *  H2; the C checkpoint's SHOULD-FIX 3, 2026-11-12: until then {@code H2Connector.SETTINGS}). */
    public static String h2UrlSettings() {
        // the product's database, named (the audit's J22, 2026-11-17)
        return h2UrlSettings(com.legend.model.ConnectionData.PRODUCT);
    }

    /** {@link #h2UrlSettings()} for {@code style}'s H2 database (the settings its H2 dialect was made with, its
     *  connection's data: the audit's J22; a list since the one-edition program's L6, 2026-12-03). */
    public static String h2UrlSettings(com.legend.model.ConnectionData style) {
        StringBuilder url = new StringBuilder(";NON_KEYWORDS=" + com.legend.sql.dialect.H2.NON_KEYWORDS);
        for (com.legend.sql.dialect.SqlDialect.Setting s : com.legend.database.Databases.dialect(DatabaseType.H2, com.legend.database.Databases.settings(style.sessionSettings())).databaseSettings()
                .required()) {
            url.append(';').append(s.name()).append('=').append(s.value());
        }
        return url.toString();
    }

    /** The settings a plan's target on {@code type} declares its database must have, as the planner writes them
     *  ({@code planner.Targets}: the dialect's; null where it declares none): what a test that builds its own target
     *  carries (the C final audit's J4, 2026-11-12: a target on H2 that declares none is refused by name). */
    public static com.legend.executionplan.ExecutionPlan.@com.legend.base.Nullable DatabaseSettings settings(
            DatabaseType type) {
        return com.legend.planner.Targets.of(new com.legend.executionplan.ExecutionPlan.Database.Platform(
                com.legend.planner.ConnectionPlans.type(type), null), Databases.dialect(type)).settings();
    }

    /** {@link #settings(DatabaseType)} by the plan's name for the type. */
    public static com.legend.executionplan.ExecutionPlan.@com.legend.base.Nullable DatabaseSettings settings(
            com.legend.executionplan.DatabaseType type) {
        return settings(com.legend.planner.ConnectionPlans.model(type));
    }

    /** {@code type}'s backend. */
    public static TestBackend of(DatabaseType type) {
        return switch (type) {
            case DuckDB -> DuckDbBackend.INSTANCE;
            case H2 -> H2Backend.INSTANCE;
            case SQLite -> SqliteBackend.INSTANCE;
            case Postgres -> PostgresBackend.INSTANCE;
            case MariaDB -> MariaDbBackend.INSTANCE;
            case MySQL -> MySqlBackend.INSTANCE;
            case Trino -> TrinoBackend.INSTANCE;
            case ClickHouse -> ClickHouseBackend.INSTANCE;
            case Snowflake -> SnowflakeBackend.INSTANCE;
            case Databricks -> DatabricksBackend.INSTANCE;
            case BigQuery -> BigQueryBackend.INSTANCE;
            case MongoDB -> MongoDbBackend.INSTANCE;
            case DB2, MemSQL, Sybase, SybaseIQ, Composite, SqlServer, Hive, Presto, Redshift, Spanner, Athena, Oracle,
                 Aurora -> throw new com.legend.error.NotImplementedException(
                         "no test backend for database type '" + type + "': the platform does not execute on it");
        };
    }

    /** The platform's engine ({@code Databases.PLATFORM}, DuckDB) on a database in {@code file}, on a connection of its
     *  own ({@link DuckDbBackend#openFile}): the Arrow scorecard's relation and its raw read. */
    public static Connection platformFile(java.nio.file.Path file) throws SQLException {
        return DuckDbBackend.openFile(file);
    }

    /** The platform's own engine ({@code Databases.PLATFORM}): where a test that is about no database runs. */
    public static TestBackend platform() {
        return of(Databases.PLATFORM);
    }

    // (referee(), the database the SQL-text replay referee runs on: compatibility's test harness's since step 9's S7,
    // 2026-11-30 -- testbackend.RefereeBackend.instance(), in compatibility/test-harness/src/test)

    /** The backend {@code session} is on: the database whose connector names the product its driver reports
     *  ({@code exec.Sessions.jdbcProduct}). A session on no database the platform executes on is refused, as an
     *  {@link SQLException} its reader declines by. */
    public static TestBackend of(Connection session) throws SQLException {
        String product = session.getMetaData().getDatabaseProductName();
        for (DatabaseType type : Databases.implemented()) {
            if (Sessions.jdbcProduct(com.legend.planner.ConnectionPlans.type(type)).equals(product)) {
                return of(type);
            }
        }
        throw new SQLException("no test backend's database reports the product '" + product + "'");
    }

    /** Every database the platform executes on ({@code Databases.implemented()}), each one's backend. */
    public static List<TestBackend> all() {
        return Databases.implemented().stream().map(TestBackends::of).toList();
    }

    /** Every database the platform runs in-process, each one's backend: where a test that runs on each database
     *  without a server runs. */
    public static List<TestBackend> inProcess() {
        return all().stream().filter(TestBackend::inProcess).toList();
    }

    /** The backend a lane names ({@link TestBackend#name}); a name no backend has is refused, listing those there
     *  are. */
    public static TestBackend named(String name) {
        for (TestBackend b : lanes()) {
            if (b.name().equals(name)) {
                return b;
            }
        }
        throw new IllegalStateException("no test backend is named '" + name + "': the backends are "
                + lanes().stream().map(TestBackend::name).collect(Collectors.joining(", ")));
    }

    /** Every backend a lane may name: each database's, and the warehouse's (DuckDB as the warehouse serves it, no
     *  database type of its own). */
    private static List<TestBackend> lanes() {
        List<TestBackend> lanes = new java.util.ArrayList<>(all());
        lanes.add(DuckDbWarehouseBackend.INSTANCE);
        return lanes;
    }
}
