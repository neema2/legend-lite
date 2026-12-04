// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.database;

import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.sql.dialect.SqlDialect;

import java.util.List;

/**
 * THE CONNECTION DATA A DOOR HANDS THE PLANNER (build 4 of the one-edition program, 2026-12-04). Its data: the session
 * settings of the connection's database, which that database's dialect reads ({@code settings}: legend-engine's H2
 * declares MODE=LEGACY and DEFAULT_NULL_ORDERING=HIGH, P8 of the one-edition proof), and the connection an object
 * reference names ({@code objectReferenceConnection}, register S362: the product names none). And one named part that is
 * not data, {@link Writers}.
 *
 * <p>Until build 4 this was an interface each door implemented -- the dialect, the object reference's connection, and
 * the door's edition asked of it as a "two-form" kind -- a hook the edge and the harness implemented, called from 17
 * places. The edition is the type-checker's alone since ({@code TypedQuery.inEdition}, set by the door that admits the
 * code); the planner's check that the two agreed went with it.
 *
 * @param settings                  the session settings of the connection's database, read by its dialect
 * @param objectReferenceConnection the connection an object reference names: the product's none, the empty text
 * @param writers                   the SQL writers of each database
 */
public record PlanStyle(List<SqlDialect.Setting> settings, String objectReferenceConnection, Writers writers) {

    /**
     * WHICH SQL WRITER WRITES A DATABASE'S STATEMENTS: a NEW dialect each use, given the connection's settings -- the
     * product's ({@link #PRODUCTS}), or the ones the tests' harness supplies (its DuckDB and Postgres, which translate
     * legend-engine's H2 text; the user's ruling: the translation stays a dialect the harness supplies).
     *
     * <p>THIS IS A HOOK, the SQL dialect layer's one entry, and it is pending the user's ruling. It is not data because
     * a dialect holds state while it writes a statement, so each use needs a new one, which a value cannot hand out;
     * stateless dialects, which would let this be a map of values, are a follow-up outside the one-edition program.
     */
    @FunctionalInterface
    public interface Writers {
        SqlDialect of(DatabaseType type, List<SqlDialect.Setting> settings);
    }

    /** The product's writers: each database's own dialect, given the connection's settings. */
    public static final Writers PRODUCTS = Databases::dialect;

    public PlanStyle {
        settings = List.copyOf(settings);
        java.util.Objects.requireNonNull(objectReferenceConnection, "objectReferenceConnection");
        java.util.Objects.requireNonNull(writers, "writers");
    }

    /** Connection data written by the product's writers. */
    public PlanStyle(List<SqlDialect.Setting> settings, String objectReferenceConnection) {
        this(settings, objectReferenceConnection, PRODUCTS);
    }

    /** THE PRODUCT'S: each database's statements in the product's own dialect on the product's settings, and no
     *  connection named by an object reference. */
    public static final PlanStyle PRODUCT = new PlanStyle(Databases.PRODUCT_SETTINGS, "");

    /** This connection data written by {@code other} writers. */
    public PlanStyle withWriters(Writers other) {
        return new PlanStyle(settings, objectReferenceConnection, other);
    }

    /** The dialect a statement on {@code type} is written in, new for this use; a database with none refused by name,
     *  as {@link Databases#dialect} refuses it. */
    public SqlDialect dialect(DatabaseType type) {
        return writers.of(type, settings);
    }
}
