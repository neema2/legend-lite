WITH a AS (
  SELECT date, close AS x, ROW_NUMBER() OVER (ORDER BY date) - 1 AS k
  FROM GALLERY_PRICES WHERE symbol = 'SPX' AND date IS NOT NULL AND close IS NOT NULL
), b AS (
  SELECT date, k, FLOOR(k / 249) AS ba, k - FLOOR(k / 249) * 249 AS pa, x * POWER(0.8461538461538461, -(k - FLOOR(k / 249) * 249)) * CASE WHEN k = 0 THEN 6.5 ELSE 1.0 END AS ua, FLOOR(k / 541) AS bb, k - FLOOR(k / 541) * 541 AS pb, x * POWER(0.9259259259259259, -(k - FLOOR(k / 541) * 541)) * CASE WHEN k = 0 THEN 13.5 ELSE 1.0 END AS ub FROM a
), c AS (
  SELECT date, k, ba, pa, bb, pb, SUM(ua) OVER (PARTITION BY ba ORDER BY date ROWS UNBOUNDED PRECEDING) AS sa, SUM(ub) OVER (PARTITION BY bb ORDER BY date ROWS UNBOUNDED PRECEDING) AS sb FROM b
), ta AS (SELECT ba + 1 AS blk, SUM(ua) AS t FROM b GROUP BY ba
), tb AS (SELECT bb + 1 AS blk, SUM(ub) AS t FROM b GROUP BY bb
), m AS (
  SELECT c.date, c.k, 0.15384615384615385 * POWER(0.8461538461538461, pa) * (sa + 8.607635737282014e-19 * COALESCE(ta.t, 0.0)) - 0.07407407407407407 * POWER(0.9259259259259259, pb) * (sb + 8.274624248876908e-19 * COALESCE(tb.t, 0.0)) AS df
  FROM c LEFT JOIN ta ON ta.blk = c.ba LEFT JOIN tb ON tb.blk = c.bb
), n AS (
  SELECT date, df, FLOOR(k / 187) AS bs, k - FLOOR(k / 187) * 187 AS ps, df * POWER(0.8, -(k - FLOOR(k / 187) * 187)) * CASE WHEN k = 0 THEN 5.000000000000001 ELSE 1.0 END AS us FROM m
), o AS (
  SELECT date, df, bs, ps, SUM(us) OVER (PARTITION BY bs ORDER BY date ROWS UNBOUNDED PRECEDING) AS ss FROM n
), ts AS (SELECT bs + 1 AS blk, SUM(us) AS t FROM n GROUP BY bs
)
SELECT o.date, o.df - 0.19999999999999996 * POWER(0.8, ps) * (ss + 7.547924849643161e-19 * COALESCE(ts.t, 0.0)) AS ts_value
FROM o LEFT JOIN ts ON ts.blk = o.bs
ORDER BY o.date
