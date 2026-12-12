"""Many lines: one EWMA (span 26) per instrument, closed form (lite's blocks, lean) against a recursive CTE."""
import sys, time, math, duckdb
lines, n = int(sys.argv[1]), int(sys.argv[2])
d = 25/27; w = math.ceil(-60*math.log(2)/math.log(d))
con = duckdb.connect()
con.execute(f"""CREATE TABLE p AS SELECT 'S' || (i % {lines}) AS sym, (i // {lines})::BIGINT AS t,
  100 + sin(i / 5000.0) * 10 + (i % 97) * 0.01 AS x FROM range({lines * n}) r(i)""")
closed = f"""WITH a AS (SELECT sym, t, x, ROW_NUMBER() OVER (PARTITION BY sym ORDER BY t) - 1 AS k FROM p),
b AS (SELECT sym, t, FLOOR(k / {w}) AS b, k - FLOOR(k / {w}) * {w} AS q,
      x * POWER({d!r}, -(k - FLOOR(k / {w}) * {w})) * CASE WHEN k = 0 THEN {1/(1-d)!r} ELSE 1.0 END AS u FROM a),
c AS (SELECT sym, t, b, q, SUM(u) OVER (PARTITION BY sym, b ORDER BY t ROWS UNBOUNDED PRECEDING) AS s FROM b),
tt AS (SELECT sym, b + 1 AS b, SUM(u) AS tot FROM b GROUP BY sym, b)
SELECT c.sym, c.t, {1-d!r} * POWER({d!r}, q) * (s + {d**w!r} * COALESCE(tt.tot, 0.0)) AS y
FROM c LEFT JOIN tt ON tt.sym = c.sym AND tt.b = c.b"""
rec = f"""WITH RECURSIVE a AS (SELECT sym, t, x, ROW_NUMBER() OVER (PARTITION BY sym ORDER BY t) - 1 AS k FROM p),
r (sym, k, t, y) AS (SELECT sym, k, t, CAST(x AS DOUBLE) FROM a WHERE k = 0
  UNION ALL SELECT a.sym, a.k, a.t, {d!r} * r.y + {1-d!r} * a.x FROM r JOIN a ON a.sym = r.sym AND a.k = r.k + 1)
SELECT sym, t, y FROM r"""
res = {}
for name, q in (('closed form', closed), ('recursive', rec)):
    t0 = time.time(); rows = con.execute(f"SELECT count(*), sum(y) FROM ({q})").fetchone(); res[name] = rows
    print(f"{lines} lines x {n} rows: {name:11s} {time.time() - t0:7.2f} s  rows {rows[0]}  sum {rows[1]:.10g}", flush=True)
