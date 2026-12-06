SELECT "t7"."Row Id" AS "Row Id", (COALESCE(coalesce(CASE WHEN "t7"."VC" IS NULL THEN NULL ELSE left("t7"."VC", CASE WHEN FALSE THEN 0 ELSE 3 END) END, ''), '') || ':' || COALESCE(coalesce("t7"."labels", ''), '')) AS "Tag", "t7"."n" AS "Labels", "t7"."last_u" AS "Last u", CASE WHEN "t7"."VC" IS NOT NULL AND (startswith("t7"."VC", 'x') OR startswith('x', "t7"."VC")) AND replace("t7"."VC", ' ', '') = replace('x', ' ', '') THEN 'Y' WHEN "t7"."VC" IS NOT NULL AND NOT ((startswith("t7"."VC", 'x') OR startswith('x', "t7"."VC")) AND replace("t7"."VC", ' ', '') = replace('x', ' ', '')) THEN 'N' ELSE NULL END AS "Is x", coalesce(CASE WHEN "t7"."VC" IS NULL THEN NULL ELSE CHARINDEX('l', "t7"."VC") END, -1) AS "First l", CASE WHEN "t7"."DT" IS NULL THEN NULL WHEN MOD(MOD(DAYOFWEEKISO("t7"."DT"), 7) + 7, 7) + 1 = 1 THEN 'Sunday' WHEN MOD(MOD(DAYOFWEEKISO("t7"."DT"), 7) + 7, 7) + 1 = 2 THEN 'Monday' WHEN MOD(MOD(DAYOFWEEKISO("t7"."DT"), 7) + 7, 7) + 1 = 3 THEN 'Tuesday' WHEN MOD(MOD(DAYOFWEEKISO("t7"."DT"), 7) + 7, 7) + 1 = 4 THEN 'Wednesday' WHEN MOD(MOD(DAYOFWEEKISO("t7"."DT"), 7) + 7, 7) + 1 = 5 THEN 'Thursday' WHEN MOD(MOD(DAYOFWEEKISO("t7"."DT"), 7) + 7, 7) + 1 = 6 THEN 'Friday' ELSE 'Saturday' END AS "Day"
FROM (
  SELECT *, "t0"."ID" AS "Row Id"
  FROM "T" AS "t0"
  JOIN (
    SELECT "t1"."ID" AS "tid", COUNT("t4"."v_id") AS "n", MAX("t4"."v_id") AS "last_u", (CASE WHEN COUNT(CASE WHEN "t4"."lbl" IS NULL THEN NULL ELSE REGEXP_REPLACE("t4"."lbl", ' +$', '', 1, 1, 'c') END) = 0 THEN NULL ELSE LISTAGG(CASE WHEN "t4"."lbl" IS NULL THEN NULL ELSE REGEXP_REPLACE("t4"."lbl", ' +$', '', 1, 1, 'c') END, ',') WITHIN GROUP (ORDER BY "t4"."lbl" ASC) END) AS "labels"
    FROM "T" AS "t1"
    LEFT OUTER JOIN (
      SELECT "t2"."ID" AS "v_id", "t2"."T_ID" AS "t_id", CASE WHEN "t2"."LABEL" IS NULL THEN NULL ELSE REGEXP_REPLACE("t2"."LABEL", '(\\n|[\\t-\\r ])+$', '', 1, 1, 'c') END AS "lbl"
      FROM "U" AS "t2"
    ) AS "t4" ON "t4"."t_id" IS NOT NULL AND "t1"."ID" IS NOT NULL AND "t4"."t_id" = "t1"."ID"
    GROUP BY "t1"."ID"
  ) AS "t6" ON "t6"."tid" IS NOT NULL AND "t0"."ID" IS NOT NULL AND "t6"."tid" = "t0"."ID"
  WHERE "t0"."VC" IS NOT NULL AND NOT ((startswith("t0"."VC", 'hello') OR startswith('hello', "t0"."VC")) AND replace("t0"."VC", ' ', '') = replace('hello', ' ', '')) OR "t0"."VC" IS NULL
  ORDER BY "t0"."ID" DESC NULLS LAST
  LIMIT 6
) AS "t7"
ORDER BY "t7"."Row Id" DESC NULLS LAST
LIMIT NULL
OFFSET 1
