"""The lean, hand-written macd C: macd(close, 12, 26, 1) - macd(close, 12, 26, 9) of SPX by date.
EWMA y_t = d*y_{t-1} + (1-d)*x_t from y_0 = x_0, in closed form with lite's own blocks of W rows
(so d^-p stays under 2^60): y_t = (1-d) * d^p * (S_t + d^W * T_prev), S_t the running sum of
u_i = x_i * d^-p_i in t's block (u_0 = x_0 / (1-d)), T_prev the previous block's total."""
import math, sys
table = sys.argv[1] if len(sys.argv) > 1 else 'gallery_prices'
def W(d): return math.ceil(-60.0 * math.log(2.0) / math.log(d))
D = {'a': 11/13, 'b': 25/27, 's': 8/10}
def lit(x): return repr(float(x))
def u(x, tag):   # u_i, the block index and position for decay D[tag]
    d, w = D[tag], W(D[tag])
    return (f"FLOOR(k / {w}) AS b{tag}, k - FLOOR(k / {w}) * {w} AS p{tag}, "
            f"{x} * POWER({lit(d)}, -(k - FLOOR(k / {w}) * {w})) * CASE WHEN k = 0 THEN {lit(1/(1-d))} ELSE 1.0 END AS u{tag}")
def y(tag):      # y_t from the block's running sum and the previous block's total
    d, w = D[tag], W(D[tag])
    return f"{lit(1-d)} * POWER({lit(d)}, p{tag}) * (s{tag} + {lit(d**w)} * COALESCE(t{tag}.t, 0.0))"
def sums(tag):
    return (f"SUM(u{tag}) OVER (PARTITION BY b{tag} ORDER BY date ROWS UNBOUNDED PRECEDING) AS s{tag}")
print(f"""WITH a AS (
  SELECT date, close AS x, ROW_NUMBER() OVER (ORDER BY date) - 1 AS k
  FROM {table} WHERE symbol = 'SPX' AND date IS NOT NULL AND close IS NOT NULL
), b AS (
  SELECT date, k, {u('x', 'a')}, {u('x', 'b')} FROM a
), c AS (
  SELECT date, k, ba, pa, bb, pb, {sums('a')}, {sums('b')} FROM b
), ta AS (SELECT ba + 1 AS blk, SUM(ua) AS t FROM b GROUP BY ba
), tb AS (SELECT bb + 1 AS blk, SUM(ub) AS t FROM b GROUP BY bb
), m AS (
  SELECT c.date, c.k, {y('a')} - {y('b')} AS df
  FROM c LEFT JOIN ta ON ta.blk = c.ba LEFT JOIN tb ON tb.blk = c.bb
), n AS (
  SELECT date, df, {u('df', 's')} FROM m
), o AS (
  SELECT date, df, bs, ps, {sums('s')} FROM n
), ts AS (SELECT bs + 1 AS blk, SUM(us) AS t FROM n GROUP BY bs
)
SELECT o.date, o.df - {y('s')} AS ts_value
FROM o LEFT JOIN ts ON ts.blk = o.bs
ORDER BY o.date""")
