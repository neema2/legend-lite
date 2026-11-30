# H2 2.5.252 and arrays, run (2026-11-28)

*Run by the step 8 session directly against the product's H2 jar (`h2-2.5.252.jar`, a plain JDBC program, no
Bazel), after the user's word: "h2 can do lists, we have to change wherever it says it can't bc every single
session keeps getting this wrong". The two programs are below the answers. D7 of `START_HERE.md` is the fix's research.*

## Answers

```
H2 2.5.252 (2026-09-23)
OK    select array[10,20,30][2]  ->  [20] 
OK    select array_get(array[10,20,30], 2)  ->  [20] 
OK    select cardinality(array['a','b'])  ->  [2] 
OK    select array_contains(array[1,2,3], 2)  ->  [TRUE] 
OK    select array[1,2] || array[3]  ->  [[1, 2, 3]] 
OK    select array_slice(array[1,2,3,4], 2, 3)  ->  [[2, 3]] 
OK    select array_agg(x order by x desc) from (values (1),(3),(2)) t(x)  ->  [[3, 2, 1]] 
OK    select listagg(x, ',') within group (order by x) from (values ('b'),('a')) t(x)  ->  [a,b] 
OK    select x from unnest(array[10,20,30]) t(x)  ->  [10] [20] [30] 
OK    select x, n from unnest(array['a','b']) with ordinality t(x, n)  ->  [a, 1] [b, 2] 
FAIL  select t.id, u.x from (values (1, array[10,20]), (2, array[30])) t(id, arr), unnest(t.arr) u(x)  ->  Column "T.ARR" not found; SQL statement:
FAIL  select t.id, (select array_agg(u.x * 2) from unnest(t.arr) u(x)) from (values (1, array[10,20]), (2, array[30])) t(id, arr)  ->  Column "T.ARR" not found; SQL statement:
FAIL  select t.id, u.x from (values (1, array[10,20])) t(id, arr) cross join lateral (select x from unnest(t.arr) v(x)) u  ->  Function "LATERAL" not found; SQL statement:
OK    select array[row(1,'a'), row(2,'b')][2]  ->  [ROW (2, b)] 
OK    select (array[row(1,'a'), row(2,'b')][2]).c2  ->  [b] 
OK    select cast(array[1,2] as varchar array)  ->  [[1, 2]] 
OK    select array[array[1,2],array[3]][1][2]  ->  [2] 
OK    select array_agg(x) filter (where x > 1) from (values (1),(3),(2)) t(x)  ->  [[3, 2]] 
OK    select trim_array(array[1,2,3], 1)  ->  [[1, 2]] 
OK    select array[1,2,3] = array[1,2,3], array_max_cardinality(array[1])  ->  [TRUE, 1] 
OK    select id, arr[1], cardinality(arr) from t order by id  ->  [1, 10, 2] [2, 30, 1] 
FAIL  select id, (select array_agg(u.x * 2) from unnest(t.arr) u(x)) from t order by id  ->  Column "T.ARR" not found; SQL statement:
FAIL  select t.id, u.x from t, unnest(t.arr) u(x) order by 1, 2  ->  Column "T.ARR" not found; SQL statement:
FAIL  select t.id, u.x from t join unnest(t.arr) u(x) on true order by 1, 2  ->  Column "T.ARR" not found; SQL statement:
FAIL  select id, (select array_agg(arr[n] * 2 order by n) from system_range(1, cardinality(arr)) r(n)) from t order by id  ->  Column "ARR" not found; SQL statement:
OK    select t.id, t.arr[r.x] from t join system_range(1, 100) r on r.x <= cardinality(t.arr) order by 1, r.x  ->  [1, 10] [1, 20] [2, 30] 
```

**Read as:** H2 has an array type and its operations. It does not take `LATERAL`, and an `UNNEST` cannot read
another table's column (in a join or in a scalar subquery); a row's array is read by position, alone or over
`SYSTEM_RANGE`.

## The programs

```java
import java.sql.*;
public class H2Lists {
    public static void main(String[] a) throws Exception {
        try (Connection c = DriverManager.getConnection("jdbc:h2:mem:x"); Statement s = c.createStatement()) {
            System.out.println("H2 " + c.getMetaData().getDatabaseProductVersion());
            String[] qs = {
                "select array[10,20,30][2]",
                "select array_get(array[10,20,30], 2)",
                "select cardinality(array['a','b'])",
                "select array_contains(array[1,2,3], 2)",
                "select array[1,2] || array[3]",
                "select array_slice(array[1,2,3,4], 2, 3)",
                "select array_agg(x order by x desc) from (values (1),(3),(2)) t(x)",
                "select listagg(x, ',') within group (order by x) from (values ('b'),('a')) t(x)",
                "select x from unnest(array[10,20,30]) t(x)",
                "select x, n from unnest(array['a','b']) with ordinality t(x, n)",
                "select t.id, u.x from (values (1, array[10,20]), (2, array[30])) t(id, arr), unnest(t.arr) u(x)",
                "select t.id, (select array_agg(u.x * 2) from unnest(t.arr) u(x)) from (values (1, array[10,20]), (2, array[30])) t(id, arr)",
                "select t.id, u.x from (values (1, array[10,20])) t(id, arr) cross join lateral (select x from unnest(t.arr) v(x)) u",
                "select array[row(1,'a'), row(2,'b')][2]",
                "select (array[row(1,'a'), row(2,'b')][2]).c2",
                "select cast(array[1,2] as varchar array)",
                "select array[array[1,2],array[3]][1][2]",
                "select array_agg(x) filter (where x > 1) from (values (1),(3),(2)) t(x)",
                "select trim_array(array[1,2,3], 1)",
                "select array[1,2,3] = array[1,2,3], array_max_cardinality(array[1])",
            };
            for (String q : qs) {
                try (ResultSet r = s.executeQuery(q)) {
                    StringBuilder b = new StringBuilder();
                    int n = r.getMetaData().getColumnCount();
                    while (r.next()) { b.append("["); for (int i = 1; i <= n; i++) b.append(i > 1 ? ", " : "").append(r.getString(i)); b.append("] "); }
                    System.out.println("OK    " + q + "  ->  " + b);
                } catch (SQLException e) {
                    System.out.println("FAIL  " + q + "  ->  " + e.getMessage().split("\n")[0].substring(0, Math.min(150, e.getMessage().split("\n")[0].length())));
                }
            }
        }
    }
}
```

```java
import java.sql.*;
public class H2Corr {
    public static void main(String[] a) throws Exception {
        try (Connection c = DriverManager.getConnection("jdbc:h2:mem:y"); Statement s = c.createStatement()) {
            s.execute("create table t(id int, arr int array)");
            s.execute("insert into t values (1, array[10,20]), (2, array[30])");
            String[] qs = {
                "select id, arr[1], cardinality(arr) from t order by id",
                "select id, (select array_agg(u.x * 2) from unnest(t.arr) u(x)) from t order by id",
                "select t.id, u.x from t, unnest(t.arr) u(x) order by 1, 2",
                "select t.id, u.x from t join unnest(t.arr) u(x) on true order by 1, 2",
                "select id, (select array_agg(arr[n] * 2 order by n) from system_range(1, cardinality(arr)) r(n)) from t order by id",
                "select t.id, t.arr[r.x] from t join system_range(1, 100) r on r.x <= cardinality(t.arr) order by 1, r.x",
            };
            for (String q : qs) {
                try (ResultSet r = s.executeQuery(q)) {
                    StringBuilder b = new StringBuilder(); int n = r.getMetaData().getColumnCount();
                    while (r.next()) { b.append("["); for (int i = 1; i <= n; i++) b.append(i > 1 ? ", " : "").append(r.getString(i)); b.append("] "); }
                    System.out.println("OK    " + q + "  ->  " + b);
                } catch (SQLException e) { String m = e.getMessage().split("\n")[0]; System.out.println("FAIL  " + q + "  ->  " + m.substring(0, Math.min(140, m.length()))); }
            }
        }
    }
}
```
