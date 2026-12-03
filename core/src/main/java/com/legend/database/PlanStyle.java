// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.database;

import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.sql.dialect.SqlDialect;

import java.util.List;

/**
 * THE CONNECTION DATA A DOOR HANDS THE PLANNER (the one-seam program's spike A2, 2026-12-03; throwaway: the name kept so
 * the spike's diff stays small, the real build renames it). Until the spike an interface a door implemented -- the
 * dialect, an object reference's connection, and the door's edition asked of it as a "two-form" kind -- and so a hook
 * the edge and the harness implemented, called from 17 places. Now data, one class, nothing to implement: the SQL
 * writer is the product's dialect of the connection's database ({@link Databases#dialect}), given H2's session settings
 * where the connection is H2 ({@code h2Settings}: legend-engine's database declares MODE=LEGACY and
 * DEFAULT_NULL_ORDERING=HIGH, P8 of the one-edition proof); an object reference names the connection the door hands
 * ({@code objectReferenceConnection}, register S362); and the edition is the type-checker's alone (TypedQuery.inEdition,
 * set by the door that types the code; the planner's interim check that the two agree, C16a, deleted with it).
 *
 * @param h2Settings               the session settings of an H2 connection
 * @param objectReferenceConnection the connection an object reference names: the product's none, the empty text
 */
public record PlanStyle(List<SqlDialect.Setting> h2Settings, String objectReferenceConnection) {

    public PlanStyle {
        h2Settings = List.copyOf(h2Settings);
        java.util.Objects.requireNonNull(objectReferenceConnection, "objectReferenceConnection");
    }

    /** THE PRODUCT'S: each declared type's statements in the product's own dialect, H2 with its own settings, and no
     *  connection named by an object reference. */
    public static final PlanStyle PRODUCT = new PlanStyle(com.legend.sql.dialect.H2.PRODUCT_SETTINGS, "");

    /** The dialect a statement on {@code type} is written in: the product's, an H2 one given this connection's
     *  settings; a database with none refused by name, as {@link Databases#dialect} refuses it. */
    public SqlDialect dialect(DatabaseType type) {
        return type == DatabaseType.H2 ? new com.legend.sql.dialect.H2(h2Settings) : Databases.dialect(type);
    }
}
