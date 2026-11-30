import java.sql.*;
public class J { public static void main(String[] a) throws Exception {
 try (Connection c = DriverManager.getConnection("jdbc:h2:mem:j","sa","")) {
  ResultSet r = c.createStatement().executeQuery("SELECT ARRAY[1,2], ARRAY[ROW(1,'a')], ARRAY[ARRAY[1],ARRAY[2,3]], ARRAY[CAST(1.50 AS DECIMAL(5,2))], ARRAY[TIMESTAMP '2020-01-01 10:00:00.123456789'], ARRAY[DATE '2020-01-01']");
  r.next(); ResultSetMetaData m = r.getMetaData();
  for (int i=1;i<=6;i++){ Object o=r.getObject(i); System.out.println(m.getColumnTypeName(i)+" -> "+o.getClass().getName()); if (o instanceof Array ar){ Object[] it=(Object[])ar.getArray(); for(Object x: it) System.out.println("   elem "+(x==null?"null":x.getClass().getName()+" "+x));}}
  PreparedStatement p = c.prepareStatement("SELECT CARDINALITY(CAST(? AS INTEGER ARRAY))"); p.setObject(1, new Integer[]{1,2,3}); ResultSet q=p.executeQuery(); q.next(); System.out.println("param card "+q.getInt(1));
 }}}
