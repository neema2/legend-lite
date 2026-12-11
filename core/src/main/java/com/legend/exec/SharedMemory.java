// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

/**
 * A JDBC driver's own way to open ANOTHER CONNECTION onto the in-memory database one of its connections holds, joined
 * through {@code ServiceLoader} as {@link DriverCells} is: core compiles against no driver, and the call is the driver's
 * own type (DuckDB's {@code DuckDBConnection.duplicate()}). The connection-per-read spike, 2026-12-10
 * (docs/CONNECTION_PER_READ_DESIGN_2026_12_10.md; step 1 of neema2/legend-lite#171; proposed by the contributor,
 * awaiting the owner's ruling): a request on a kept in-memory database reads on a connection of its own, so a slow
 * reader holds only that connection. A driver with no such call registers nothing.
 *
 * <p>Not a hook (AGENTS.md, the one-seam goal): its implementation differs by database, never by who is asking; which
 * database takes another connection is its connector's answer ({@link DatabaseConnector#takesAnotherConnection}).
 */
public interface SharedMemory {

    /** Another connection onto the in-memory database {@code holder} holds, when {@code holder} is this driver's own
     *  connection; else null (another driver's). The caller owns and closes it. */
    @com.legend.base.Nullable Connection another(Connection holder) throws SQLException;

    /** The drivers' openers joined to this JVM, found once. */
    List<SharedMemory> JOINED = java.util.stream.StreamSupport.stream(
            java.util.ServiceLoader.load(SharedMemory.class).spliterator(), false).toList();

    /** Another connection onto {@code holder}'s in-memory database of {@code type}, by the joined driver whose own
     *  connection it is; refused by name where none is joined (the driver's library is not on the class path), never
     *  served on the holder's connection instead (invariant 4). */
    static Connection anotherOf(Connection holder, com.legend.executionplan.DatabaseType type) throws SQLException {
        for (SharedMemory driver : JOINED) {
            Connection c = driver.another(holder);
            if (c != null) {
                return c;
            }
        }
        throw new com.legend.error.NotImplementedException("no driver joined to this process opens another connection"
                + " onto " + type + "'s in-memory database (" + type + "'s driver library, beside the driver: //core:"
                + "duckdb_cells for DuckDB, is not on the class path)");
    }
}
