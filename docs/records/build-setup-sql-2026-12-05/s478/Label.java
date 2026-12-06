import java.sql.*;
public class Label {
    public static void main(String[] a) throws Exception {
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:"); Statement s = c.createStatement()) {
            s.execute("create table bar_t (id INT, version INT, description VARCHAR(200))");
            s.execute("insert into bar_t (id, version, description) values (1, 1, 'Glorp')");
            try (ResultSet r = s.executeQuery("select count(*) from bar_t")) {
                ResultSetMetaData m = r.getMetaData(); r.next();
                System.out.println("DuckDB " + c.getMetaData().getDatabaseProductVersion() + ": label=" + m.getColumnLabel(1) + " value=" + r.getLong(1));
            }
        }
    }
}
