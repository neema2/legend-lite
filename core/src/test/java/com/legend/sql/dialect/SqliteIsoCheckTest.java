// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.sql.dialect;

import com.legend.sql.NameQuoting;
import com.legend.sql.SqlDdl;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * SQLite's date-time column holds the ISO text the product writes, or nothing: the check its DDL writes (the setup-SQL
 * build's part 4, kept by the orchestrator's ruling of 2026-12-06) refuses any other text where it is stored, loudly,
 * never kept to compare wrongly with the product's literals. A {@code LocalDateTime} bound as exec binds one on SQLite
 * (its connector binds {@code java.time}, {@code JdbcStatements.bindable}) is stored by sqlite-jdbc as
 * {@code 2024-01-02T10:00} -- a {@code T}, and no seconds at a whole minute -- and is refused. Exec's binding on SQLite is
 * a named follow-up of that build.
 */
class SqliteIsoCheckTest {

    @Test
    void aDateTimeBoundAsExecBindsItOnSqliteIsRefusedWhereItIsStored_theProductsTextIsKept() throws Exception {
        assertTrue(com.legend.exec.Connectors.of(com.legend.executionplan.DatabaseType.SQLite).decoding().bindsJavaTime(),
                "exec binds a java.time value on SQLite as it is: the case this test holds");
        SqlDdl.CreateTable table = new SqlDdl.CreateTable(null, "T", NameQuoting.BARE, List.of(
                new SqlDdl.Column("ts", false, new SqlDdl.ColumnType.Plain(SqlDdl.ColumnType.Kind.TIMESTAMP), false,
                        false)));
        try (Connection c = DriverManager.getConnection("jdbc:sqlite::memory:"); Statement st = c.createStatement()) {
            st.execute(new SQLite().render(table));
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO T VALUES (?)")) {
                ps.setObject(1, LocalDateTime.of(2024, 1, 2, 10, 0));
                SQLException refused = assertThrows(SQLException.class, ps::execute);
                assertTrue(refused.getMessage().contains("CHECK constraint failed"), refused.getMessage());
                // the product's own text, as SQLite.timestampLit writes it, is kept
                ps.setString(1, "2024-01-02 10:00:00");
                assertFalse(ps.execute());
            }
            try (ResultSet rs = st.executeQuery("SELECT ts FROM T")) {
                assertTrue(rs.next());
                assertEquals("2024-01-02 10:00:00", rs.getString(1));
                assertFalse(rs.next());
            }
        }
    }
}
