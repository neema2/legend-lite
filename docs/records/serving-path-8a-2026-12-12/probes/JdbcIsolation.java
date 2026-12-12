// Step 8a's scratch probe: the isolation levels DuckDB's JDBC driver accepts. Not product code.
// java --enable-native-access=ALL-UNNAMED -cp duckdb_jdbc.jar JdbcIsolation.java

import java.sql.*;
public class JdbcIsolation {
    public static void main(String[] a) throws Exception {
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:")) {
            System.out.println("default " + c.getTransactionIsolation());
            for (int level : new int[] {Connection.TRANSACTION_SERIALIZABLE, Connection.TRANSACTION_REPEATABLE_READ,
                    Connection.TRANSACTION_READ_COMMITTED}) {
                try { c.setTransactionIsolation(level); System.out.println("set " + level + " -> " + c.getTransactionIsolation()); }
                catch (SQLException e) { System.out.println("set " + level + " -> refused: " + e.getMessage()); }
            }
            DatabaseMetaData md = c.getMetaData();
            System.out.println("supports serializable " + md.supportsTransactionIsolationLevel(8) + ", repeatable " + md.supportsTransactionIsolationLevel(4) + ", default " + md.getDefaultTransactionIsolation());
        }
    }
}
