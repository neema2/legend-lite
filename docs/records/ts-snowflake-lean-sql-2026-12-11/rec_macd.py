"""macd C as a recursive CTE: the exponential averages as their own recursion, one row a step."""
import sys
t = sys.argv[1] if len(sys.argv) > 1 else 'gallery_prices'
a, b, s = 11/13, 25/27, 0.8
em = f"{a!r} * r.em + {1-a!r} * a.x"
en = f"{b!r} * r.en + {1-b!r} * a.x"
print(f"""WITH RECURSIVE a AS (
  SELECT date, close AS x, ROW_NUMBER() OVER (ORDER BY date) - 1 AS k
  FROM {t} WHERE symbol = 'SPX' AND date IS NOT NULL AND close IS NOT NULL
), r (k, date, em, en, sg) AS (
  SELECT k, date, CAST(x AS DOUBLE), CAST(x AS DOUBLE), CAST(0.0 AS DOUBLE) FROM a WHERE k = 0
  UNION ALL
  SELECT a.k, a.date, {em}, {en}, {s!r} * r.sg + {1-s!r} * (({em}) - ({en}))
  FROM r JOIN a ON a.k = r.k + 1
)
SELECT date, (em - en) - sg AS ts_value FROM r ORDER BY date""")
