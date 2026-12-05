import java.sql.*;
public class P { public static void main(String[] a) throws Exception {
 Connection c = DriverManager.getConnection("jdbc:h2:mem:x");
 Statement s = c.createStatement();
 s.execute("create table tradeTable(ID INT, prodId INT, accountID INT, quantity FLOAT, tradeDate DATE, settlementDateTime TIMESTAMP)");
 for (String d : new String[]{"2017-09-18","2017-09-21","2017-09-17","2017-09-25"}) s.execute("insert into tradeTable (ID, prodId, accountID, quantity, tradeDate) values (900, 1, 1, 10, '"+d+"')");
 for (String q : new String[]{
  "select tradeDate, date_trunc('week', tradeDate), cast(cast(date_trunc('week', tradeDate) as timestamp) as date) from tradeTable",
  "select \"root\".tradeDate as \"date\" from tradeTable as \"root\" where cast(cast(date_trunc('week', \"root\".tradeDate) as timestamp) as date) = DATE'2017-09-18'",
  "select \"root\".tradeDate as \"date\" from tradeTable as \"root\" where dateadd(DAY, -(mod(dayofweek(\"root\".tradeDate)+5, 7)), \"root\".tradeDate) = '2017-09-18'"}) {
  System.out.println("Q: "+q); ResultSet r = s.executeQuery(q); int n=r.getMetaData().getColumnCount();
  while (r.next()) { StringBuilder b=new StringBuilder("  "); for(int i=1;i<=n;i++) b.append(r.getObject(i)).append(" | "); System.out.println(b); } }
}}
