// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import org.duckdb.DuckDBConnection;

import java.sql.Connection;
import java.sql.SQLException;

/** DuckDB's driver opens another connection onto the in-memory database one of its connections holds by
 *  {@link DuckDBConnection#duplicate()}: the same database, a connection of its own (its transactions, its temporary
 *  tables), alive while any of them is open (measured 2026-12-10, DuckDB JDBC 1.5.6.0:
 *  docs/CONNECTION_PER_READ_DESIGN_2026_12_10.md §5). The connection-per-read spike; proposed by the contributor,
 *  awaiting the owner's ruling. */
public final class DuckDbMemory implements SharedMemory {

    @Override
    public @com.legend.base.Nullable Connection another(Connection holder) throws SQLException {
        return holder.isWrapperFor(DuckDBConnection.class) ? holder.unwrap(DuckDBConnection.class).duplicate() : null;
    }
}
