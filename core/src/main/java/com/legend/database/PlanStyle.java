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
 * reference names ({@code objectReferenceConnection}, register S362: the product names none). Data only: a statement on
 * a database is written by that database's own dialect, given the settings ({@link Databases#dialect(DatabaseType,
 * List)}).
 *
 * <p>Until build 4 this was an interface each door implemented -- the dialect, the object reference's connection, and
 * the door's edition asked of it as a "two-form" kind -- a hook the edge and the harness implemented, called from 17
 * places; the edition is the type-checker's alone since. Build 4 kept one named part that was no data, its writers,
 * through which the tests' harness supplied its own DuckDB and Postgres to adapt legend-engine's H2 text; the setup-SQL
 * build (2026-12-05) deleted it, folding the style into its two fields of ruled connection data: a test's text written
 * for H2 on a lane that runs elsewhere is read into the product's DDL/DML tree by the test planner and written by the
 * database's own dialect ({@code testplan.ForeignSql}; the user, 2026-12-04: "Seems way worse to have this weird
 * threading of options and callbacks all throughput the product code").
 *
 * @param settings                  the session settings of the connection's database, read by its dialect
 * @param objectReferenceConnection the connection an object reference names: the product's none, the empty text
 */
public record PlanStyle(List<SqlDialect.Setting> settings, String objectReferenceConnection) {

    public PlanStyle {
        settings = List.copyOf(settings);
        java.util.Objects.requireNonNull(objectReferenceConnection, "objectReferenceConnection");
    }

    /** THE PRODUCT'S: each database's statements in the product's own dialect on the product's settings, and no
     *  connection named by an object reference. */
    public static final PlanStyle PRODUCT = new PlanStyle(Databases.PRODUCT_SETTINGS, "");

    /** The dialect a statement on {@code type} is written in, new for this use (a dialect holds state while it writes):
     *  that database's own, given this connection's settings; a database with none refused by name, as
     *  {@link Databases#dialect} refuses it. */
    public SqlDialect dialect(DatabaseType type) {
        return Databases.dialect(type, settings);
    }
}
