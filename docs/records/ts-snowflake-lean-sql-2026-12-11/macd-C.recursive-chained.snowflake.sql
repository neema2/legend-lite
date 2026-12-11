WITH RECURSIVE a AS (
  SELECT "DATE" AS date, CLOSE AS x, ROW_NUMBER() OVER (ORDER BY "DATE") - 1 AS k
  FROM GALLERY_PRICES WHERE SYMBOL = 'SPX' AND "DATE" IS NOT NULL AND CLOSE IS NOT NULL
), em (k, y) AS (
  SELECT k, x FROM a WHERE k = 0
  UNION ALL SELECT a.k, 0.8461538461538461 * em.y + 0.15384615384615385 * a.x FROM em JOIN a ON a.k = em.k + 1
), en (k, y) AS (
  SELECT k, x FROM a WHERE k = 0
  UNION ALL SELECT a.k, 0.9259259259259259 * en.y + 0.07407407407407407 * a.x FROM en JOIN a ON a.k = en.k + 1
), df AS (
  SELECT a.k, a.date, em.y - en.y AS v FROM a JOIN em ON em.k = a.k JOIN en ON en.k = a.k
), sg (k, y) AS (
  SELECT k, v FROM df WHERE k = 0
  UNION ALL SELECT df.k, 0.8 * sg.y + 0.19999999999999996 * df.v FROM sg JOIN df ON df.k = sg.k + 1
)
SELECT df.date, df.v - sg.y AS ts_value FROM df JOIN sg ON sg.k = df.k ORDER BY df.date
