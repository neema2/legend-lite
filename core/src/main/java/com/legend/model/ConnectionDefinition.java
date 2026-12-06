package com.legend.model;

import java.util.List;
import java.util.Objects;

/**
 * A parsed Pure {@code RelationalDatabaseConnection} declaration &mdash; binds
 * a relational store to a database type, a connection specification, and an
 * authentication scheme.
 *
 * <p>Pure syntax:
 * <pre>
 *   RelationalDatabaseConnection store::InMemoryDuckDb
 *   {
 *     store:          store::PersonDb;
 *     type:           DuckDB;
 *     specification:  InMemory {};
 *     auth:           NoAuth {};
 *   }
 * </pre>
 *
 * <p>Mirrors engine's {@code com.gs.legend.model.def.ConnectionDefinition},
 * minus {@code simpleName()} / {@code packagePath()} (see
 * {@link PackageableElement}).
 *
 * @param qualifiedName  fully qualified connection name
 * @param storeName      qualified name of the {@code Database} this connection serves;
 *                       {@code null} only if absent in source (parser will still capture)
 * @param databaseType   one of the supported relational dialects
 * @param specification  how to reach the database instance
 * @param authentication how to authenticate
 * @param data           the connection's data beyond its address ({@link ConnectionData}): {@link ConnectionData#DECLARED}
 *                       as the model declares it, a door's where the door overlays its model's connections (2026-12-06)
 */
public record ConnectionDefinition(
        String qualifiedName,
        @com.legend.base.Nullable String storeName,
        DatabaseType databaseType,
        ConnectionSpecification specification,
        AuthenticationSpec authentication,
        List<String> rowMappers,
        ConnectionData data) implements PackageableElement {

    public ConnectionDefinition {
        Objects.requireNonNull(qualifiedName, "Qualified name cannot be null");
        Objects.requireNonNull(databaseType, "Database type cannot be null");
        Objects.requireNonNull(specification, "Specification cannot be null");
        Objects.requireNonNull(authentication, "Authentication cannot be null");
        rowMappers = List.copyOf(rowMappers);
        Objects.requireNonNull(data, "data");
    }

    /** A connection as the model declares it, with the post-processors that map its tables. */
    public ConnectionDefinition(String qualifiedName, @com.legend.base.Nullable String storeName,
            DatabaseType databaseType, ConnectionSpecification specification, AuthenticationSpec authentication,
            List<String> rowMappers) {
        this(qualifiedName, storeName, databaseType, specification, authentication, rowMappers,
                new ConnectionData(List.of(), modelName(qualifiedName)));
    }

    /** The name a project resolves this connection by (2026-12-06, the user: "if there is a feature in engine that
     *  people use - why dont we have a cheap version of that in the product too"): an element's path, or, for a
     *  connection written inside a runtime (no element of its own, hoisted under the reserved {@code runtime$store$id}
     *  name), where the runtime writes it -- {@code runtime[store: id]}, as its grammar does
     *  ({@code connections: [ store: [ id: ... ] ]}). Never its details: no host, port, database, user or credential.
     *  Null for a connection a harness or a door made under a reserved name of its own (no project resolves it): an
     *  object reference over it is refused by name ({@code Target.objectReferenceName}), never named some other way. */
    public static @com.legend.base.Nullable String modelName(String qualifiedName) {
        String[] parts = qualifiedName.split("\\$", -1);
        if (parts.length == 1) {
            return qualifiedName;
        }
        if (parts.length != 3 || parts[0].isEmpty() || parts[1].isEmpty() || parts[2].isEmpty()) {
            return null;
        }
        return parts[0] + "[" + parts[1] + ": " + parts[2] + "]";
    }

    /** This connection with a door's {@code data} (an overlay of the door's model, never the model's text). */
    public ConnectionDefinition withData(ConnectionData data) {
        return new ConnectionDefinition(qualifiedName, storeName, databaseType, specification, authentication,
                rowMappers, data);
    }

    /** A connection that declares no post-processor that maps its tables (the common form). */
    public ConnectionDefinition(String qualifiedName, @com.legend.base.Nullable String storeName,
            DatabaseType databaseType, ConnectionSpecification specification, AuthenticationSpec authentication) {
        this(qualifiedName, storeName, databaseType, specification, authentication, List.of());
    }

    /** Supported relational dialects. Drives downstream SQL dialect selection.
     *  Corpus-censused types beyond the executable set (Spanner, MemSQL,
     *  Databricks) parse and carry; dialect selection refuses them loudly at
     *  execution time ({@code Compiler.dialectOf}). */
    /** The ENGINE's DatabaseType enum verbatim (protocol
     *  connection/DatabaseType.java, 4.138.2) plus lite's SQLite
     *  extension flavor — the MODEL accepts what the engine parses;
     *  whether a backend can EXECUTE a type is the lowering's concern. */
    public enum DatabaseType {
        DB2,
        H2,
        MemSQL,
        Sybase,
        SybaseIQ,
        Composite,
        Postgres,
        SqlServer,
        Hive,
        Snowflake,
        Presto,
        Trino,
        BigQuery,
        Redshift,
        Databricks,
        Spanner,
        Athena,
        DuckDB,
        Oracle,
        ClickHouse,
        Aurora,
        SQLite,
        // not in legend-engine's DatabaseType (2026-10-11, docs/CLOUD_BACKENDS_PCT_2026_10_11.md §13; as SQLite before
        // them): the open databases the user asked for, each a dialect of its own
        MariaDB,
        MySQL,
        // 2026-10-16 (docs/MONGODB_PLAN_2026_10_16.md, D4): lite's own, as SQLite, MariaDB and MySQL are -- the
        // database a MongoDBConnection (legend-engine's non-relational store connection) declares, never
        // writable in a RelationalDatabaseConnection (the grammar's lite types do not list it)
        MongoDB
    }
}
