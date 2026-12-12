WITH a AS (
  SELECT symbol, day, close,
    ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY day) - 1 AS j,
    day - DATE '1970-01-01' AS dn,
    close / NULLIF(LAG(close) OVER (PARTITION BY symbol ORDER BY day), 0) - 1 AS rt
  FROM prices WHERE symbol IS NOT NULL AND day IS NOT NULL AND close IS NOT NULL
), p AS (
  SELECT symbol, CASE WHEN g >= 1.0 AND g < 2.1 THEN 252 WHEN g >= 6 AND g < 8 THEN 52 WHEN g >= 14 AND g < 17 THEN 26
                      WHEN g >= 25 AND g < 35 THEN 12 WHEN g >= 85 AND g < 97 THEN 4 WHEN g >= 360 AND g < 386 THEN 1 END AS py
  FROM (SELECT symbol, CAST(MAX(dn) - MIN(dn) AS DOUBLE) / NULLIF(COUNT(*) - 1, 0) AS g FROM a GROUP BY symbol) AS s
), b AS (
  SELECT a.symbol, a.day, a.close, a.j, a.dn, SQRT(p.py) * 100 AS k,
    CASE WHEN COUNT(rt) OVER (PARTITION BY a.symbol ORDER BY a.day ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) >= 3
         THEN STDDEV(rt) OVER (PARTITION BY a.symbol ORDER BY a.day ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) END AS sd3,
    CASE WHEN COUNT(rt) OVER (PARTITION BY a.symbol ORDER BY a.day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) >= 2
         THEN STDDEV(rt) OVER (PARTITION BY a.symbol ORDER BY a.day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) END AS sda,
    CASE WHEN COUNT(rt) OVER (PARTITION BY a.symbol ORDER BY a.day ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) >= 2
         THEN STDDEV(rt) OVER (PARTITION BY a.symbol ORDER BY a.day ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) END AS sd4,
    FIRST_VALUE(a.close) OVER (PARTITION BY a.symbol ORDER BY a.day) AS c0,
    FIRST_VALUE(a.dn) OVER (PARTITION BY a.symbol ORDER BY a.day) AS d0,
    LAG(a.close, 2) OVER (PARTITION BY a.symbol ORDER BY a.day) AS c2,
    LAG(a.dn, 2) OVER (PARTITION BY a.symbol ORDER BY a.day) AS d2,
    LAG(a.close, 3) OVER (PARTITION BY a.symbol ORDER BY a.day) AS c3,
    LAG(a.dn, 3) OVER (PARTITION BY a.symbol ORDER BY a.day) AS d3
  FROM a JOIN p ON p.symbol = a.symbol
)
SELECT day AS "DAY", symbol AS "SYMBOL", close AS "c",
  CASE WHEN j >= 4 THEN (POWER(close / c2, 365.25 / CAST(dn - d2 AS DOUBLE)) - 1) / NULLIF(sd3 * k, 0) * 100 END AS "s",
  sd3 * k AS "v",
  CASE WHEN j >= 2 THEN (POWER(close / c0, 365.25 / CAST(dn - d0 AS DOUBLE)) - 1) / NULLIF(sda * k, 0) * 100 END AS "sa",
  sda * k AS "va",
  CASE WHEN j >= 2 THEN (POWER(close / CASE WHEN j < 4 THEN c0 ELSE c3 END,
                               365.25 / CAST(dn - CASE WHEN j < 4 THEN d0 ELSE d3 END AS DOUBLE)) - 1)
                        / NULLIF(sd4 * k, 0) * 100 END AS "sr",
  sd4 * k AS "vr"
FROM b ORDER BY day, symbol
