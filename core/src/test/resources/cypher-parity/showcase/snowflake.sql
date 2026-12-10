SELECT "t6"."firm" AS "firm", "t6"."city" AS "city", "t6"."headcount" AS "headcount", "t6"."avgAge" AS "avgAge", "t6"."youngest" AS "youngest", "t6"."oldest" AS "oldest", CASE WHEN "t6"."avgAge" IS NOT NULL AND "t6"."avgAge" >= 32 THEN 'seasoned' ELSE 'young' END AS "band"
FROM (
  SELECT "t3"."P_LEGALNAME" AS "firm", "t3"."HQ_p_name" AS "city", COUNT(1) AS "headcount", CAST(AVG(CAST(1.0 AS NUMBER(2,1)) * "t0"."P_AGE") AS DOUBLE) AS "avgAge", MIN("t0"."P_AGE") AS "youngest", MAX("t0"."P_AGE") AS "oldest"
  FROM "N_PERSON" AS "t0"
  LEFT OUTER JOIN (
    SELECT "t1"."ID" AS "id", "t1"."P_LEGALNAME" AS "p_legalname", "t1"."R_HQ" AS "r_hq", "t2"."P_NAME" AS "HQ_p_name"
    FROM "N_FIRM" AS "t1"
    LEFT OUTER JOIN "N_CITY" AS "t2" ON "t1"."R_HQ" = "t2"."ID"
  ) AS "t3" ON "t0"."R_WORKS_AT" = "t3"."ID"
  WHERE EXISTS (SELECT * FROM "N_FIRM" AS "t4" WHERE "t0"."R_WORKS_AT" = "t4"."ID") AND EXISTS (SELECT * FROM "N_CITY" AS "t5" WHERE "t3"."R_HQ" = "t5"."ID") AND "t0"."P_AGE" IS NOT NULL AND "t3"."HQ_p_name" IS NOT NULL AND ("t3"."HQ_p_name" IS DISTINCT FROM 'Nowhere')
  GROUP BY "t3"."P_LEGALNAME", "t3"."HQ_p_name"
  HAVING COUNT(1) >= 1
) AS "t6"
ORDER BY "t6"."headcount" DESC NULLS FIRST, "t6"."firm" NULLS LAST
