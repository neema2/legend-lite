WITH "__let0" AS (
  SELECT
    'all' AS "__ts_line",
    "t0"."DATE" AS "__ts_p0",
    CAST(TRUNC(
      (
        CAST(TRUNC(DATE_PART(EPOCH_MICROSECOND, CAST("t0"."DATE" AS TIMESTAMPNTZ)) / 1000) AS BIGINT) - CAST(TRUNC(
          DATE_PART(EPOCH_MICROSECOND, CAST(CAST('1970-01-01' AS DATE) AS TIMESTAMPNTZ)) / 1000
        ) AS BIGINT)
      ) / NULLIF(1000, 0)
    ) AS BIGINT) AS "__ts_ord",
    "t0"."DATE" AS "__ts_at",
    "t0"."CLOSE" AS "__ts_base_0"
  FROM "GALLERY_PRICES" AS "t0"
  WHERE
    NOT "t0"."SYMBOL" IS NULL
    AND "t0"."SYMBOL" = 'NVDA'
    AND NOT "t0"."DATE" IS NULL
    AND NOT "t0"."CLOSE" IS NULL
)
SELECT
  "t38"."date" AS "date",
  "t38"."value" AS "ts_value"
FROM (
  SELECT
    "t37"."date" AS "date",
    "t37"."value" AS "value",
    "t37"."line_src_7" AS "line_src_7",
    SUM(CASE WHEN "t37"."line_src_7" = 0 THEN 1 ELSE 0 END) OVER (
      PARTITION BY "t37"."key"
      ORDER BY "t37"."date", "t37"."line_src_7"
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS "line_at_6",
    SUM(CASE WHEN "t37"."line_src_7" = 0 THEN 1 ELSE 0 END) OVER (PARTITION BY "t37"."key") AS "line_n_5"
  FROM (
    SELECT
      "t2"."__ts_line" AS "key",
      "t2"."__ts_at" AS "date",
      "t2"."__ts_base_0" AS "value",
      0 AS "line_src_7"
    FROM "__let0" AS "t2"
    UNION ALL
    SELECT
      "t10"."key" AS "key",
      CASE WHEN "t10"."date" >= "t19"."yd_34" THEN "t10"."date" ELSE "t19"."yd_34" END AS "date",
      (
        CAST("t10"."x" AS DOUBLE) / CAST("t19"."y" AS DOUBLE)
      ) * 100 AS "value",
      1 AS "line_src_7"
    FROM (
      SELECT
        "t8"."key" AS "key",
        "t8"."date" AS "date",
        POWER(
          (
            CAST("t8"."value" AS DOUBLE) / CAST("t8"."line_e0_10" AS DOUBLE)
          ),
          (
            CAST(365.25 AS DOUBLE) / CAST("t8"."line_dn_11" - "t8"."line_d0_9" AS DOUBLE)
          )
        ) - 1 AS "x",
        COUNT(*) OVER (PARTITION BY "t8"."key", "t8"."date") AS "mx_39"
      FROM (
        SELECT
          "t7"."key" AS "key",
          "t7"."date" AS "date",
          "t7"."value" AS "value",
          "t7"."line_dn_11" AS "line_dn_11",
          "t7"."o_12" AS "line_e0_10",
          MIN(CASE WHEN NOT "t7"."value" IS NULL THEN "t7"."line_dn_11" ELSE NULL END) OVER (PARTITION BY "t7"."key") AS "line_d0_9"
        FROM (
          SELECT
            "t6"."key" AS "key",
            "t6"."date" AS "date",
            "t6"."value" AS "value",
            "t6"."line_dn_11" AS "line_dn_11",
            MAX(
              CASE
                WHEN (
                  "t6"."d_15" IS NOT DISTINCT FROM "t6"."at_13"
                )
                THEN "t6"."v_16"
                ELSE NULL
              END
            ) OVER (PARTITION BY "t6"."l_14") AS "o_12"
          FROM (
            SELECT
              "t4"."__ts_line" AS "key",
              "t4"."__ts_at" AS "date",
              "t4"."__ts_base_0" AS "value",
              DATEDIFF(DAY, CAST('1970-01-01' AS DATE), "t4"."__ts_at") AS "line_dn_11",
              "t4"."__ts_line" AS "l_14",
              "t4"."__ts_at" AS "d_15",
              "t4"."__ts_base_0" AS "v_16",
              MIN(CASE WHEN NOT "t4"."__ts_base_0" IS NULL THEN "t4"."__ts_at" ELSE NULL END) OVER (PARTITION BY "t4"."__ts_line") AS "at_13"
            FROM "__let0" AS "t4"
          ) AS "t6"
        ) AS "t7"
        QUALIFY
          NOT "t7"."value" IS NULL
          AND NOT "t7"."o_12" IS NULL
          AND "t7"."line_dn_11" > MIN(CASE WHEN NOT "t7"."value" IS NULL THEN "t7"."line_dn_11" ELSE NULL END) OVER (PARTITION BY "t7"."key")
      ) AS "t8"
    ) AS "t10"
    JOIN (
      SELECT
        "t17"."date" AS "yd_34",
        CASE
          WHEN CASE
            WHEN "t17"."lo_31" > 1
            THEN CAST(CHR(  31) || '2782:15' || CHR(  30) || (
              'a word that reads its line in order met a line with several rows on one date, which have no order: add BY or a subscript, or SAMPLE BY 1d with last(x) (D8)'
            ) || CHR(  31) AS BOOLEAN)
            ELSE TRUE
          END
          THEN "t17"."value"
          ELSE NULL
        END AS "y",
        COUNT(*) OVER (PARTITION BY "t17"."key", "t17"."date") AS "my_40"
      FROM (
        SELECT
          "t15"."key" AS "key",
          "t15"."date" AS "date",
          CASE
            WHEN COUNT(
              "t15"."m_28" * CASE
                WHEN CAST("t15"."py" AS DOUBLE) < 0
                THEN CAST(CHR(  31) || (
                  '\x1cLG#1'
                ) || CHR(  31) AS DOUBLE)
                ELSE SQRT("t15"."py")
              END * 100
            ) OVER (
              PARTITION BY "t15"."key"
              ORDER BY "t15"."date"
              ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) < 2
            THEN NULL
            ELSE STDDEV(
              "t15"."m_28" * CASE
                WHEN CAST("t15"."py" AS DOUBLE) < 0
                THEN CAST(CHR(  31) || (
                  '\x1cLG#1'
                ) || CHR(  31) AS DOUBLE)
                ELSE SQRT("t15"."py")
              END * 100
            ) OVER (
              PARTITION BY "t15"."key"
              ORDER BY "t15"."date"
              ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            )
          END AS "value",
          COUNT(*) OVER (PARTITION BY "t15"."key", "t15"."date") AS "lo_31"
        FROM (
          SELECT
            "t14"."key" AS "key",
            "t14"."date" AS "date",
            CASE
              WHEN "t14"."g_22" IS NULL
              THEN NULL
              WHEN "t14"."g_22" >= CAST(1.0 AS DECIMAL(2, 1)) AND "t14"."g_22" < 2.1
              THEN 252
              WHEN "t14"."g_22" >= CAST(6.0 AS DECIMAL(2, 1))
              AND "t14"."g_22" < CAST(8.0 AS DECIMAL(2, 1))
              THEN 52
              WHEN "t14"."g_22" >= CAST(14.0 AS DECIMAL(3, 1))
              AND "t14"."g_22" < CAST(17.0 AS DECIMAL(3, 1))
              THEN 26
              WHEN "t14"."g_22" >= CAST(25.0 AS DECIMAL(3, 1))
              AND "t14"."g_22" < CAST(35.0 AS DECIMAL(3, 1))
              THEN 12
              WHEN "t14"."g_22" >= CAST(85.0 AS DECIMAL(3, 1))
              AND "t14"."g_22" < CAST(97.0 AS DECIMAL(3, 1))
              THEN 4
              WHEN "t14"."g_22" >= CAST(360.0 AS DECIMAL(4, 1))
              AND "t14"."g_22" < CAST(386.0 AS DECIMAL(4, 1))
              THEN 1
              ELSE NULL
            END AS "py",
            CASE
              WHEN LAG("t14"."value", 1) OVER (PARTITION BY "t14"."key" ORDER BY "t14"."date") = 0
              THEN NULL
              ELSE (
                CAST("t14"."value" AS DOUBLE) / CAST(LAG("t14"."value", 1) OVER (PARTITION BY "t14"."key" ORDER BY "t14"."date") AS DOUBLE)
              ) - 1
            END AS "m_28"
          FROM (
            SELECT
              "t13"."key" AS "key",
              "t13"."date" AS "date",
              "t13"."value" AS "value",
              CASE
                WHEN "t13"."n_25" < 2
                THEN NULL
                ELSE (
                  CAST(CASE
                    WHEN CAST(TRUNC(
                      (
                        CAST(TRUNC(
                          DATE_PART(EPOCH_MICROSECOND, CAST(CAST('1970-01-02' AS DATE) AS TIMESTAMPNTZ)) / 1000
                        ) AS BIGINT) - CAST(TRUNC(
                          DATE_PART(EPOCH_MICROSECOND, CAST(CAST('1970-01-01' AS DATE) AS TIMESTAMPNTZ)) / 1000
                        ) AS BIGINT)
                      ) / NULLIF(1000, 0)
                    ) AS BIGINT) = 0
                    THEN CAST(CHR(  31) || (
                      '\x1cLG#2'
                    ) || CHR(  31) AS DOUBLE)
                    ELSE (
                      CAST("t13"."hi_23" - "t13"."lo_24" AS DOUBLE) / CAST(CAST(TRUNC(
                        (
                          CAST(TRUNC(
                            DATE_PART(EPOCH_MICROSECOND, CAST(CAST('1970-01-02' AS DATE) AS TIMESTAMPNTZ)) / 1000
                          ) AS BIGINT) - CAST(TRUNC(
                            DATE_PART(EPOCH_MICROSECOND, CAST(CAST('1970-01-01' AS DATE) AS TIMESTAMPNTZ)) / 1000
                          ) AS BIGINT)
                        ) / NULLIF(1000, 0)
                      ) AS BIGINT) AS DOUBLE)
                    )
                  END AS DOUBLE) / CAST("t13"."n_25" - 1 AS DOUBLE)
                )
              END AS "g_22"
            FROM (
              SELECT
                "t11"."__ts_line" AS "key",
                "t11"."__ts_at" AS "date",
                "t11"."__ts_base_0" AS "value",
                MAX(
                  CAST(TRUNC(
                    (
                      CAST(TRUNC(DATE_PART(EPOCH_MICROSECOND, CAST("t11"."__ts_at" AS TIMESTAMPNTZ)) / 1000) AS BIGINT) - CAST(TRUNC(
                        DATE_PART(EPOCH_MICROSECOND, CAST(CAST('1970-01-01' AS DATE) AS TIMESTAMPNTZ)) / 1000
                      ) AS BIGINT)
                    ) / NULLIF(1000, 0)
                  ) AS BIGINT)
                ) OVER (PARTITION BY "t11"."__ts_line") AS "hi_23",
                MIN(
                  CAST(TRUNC(
                    (
                      CAST(TRUNC(DATE_PART(EPOCH_MICROSECOND, CAST("t11"."__ts_at" AS TIMESTAMPNTZ)) / 1000) AS BIGINT) - CAST(TRUNC(
                        DATE_PART(EPOCH_MICROSECOND, CAST(CAST('1970-01-01' AS DATE) AS TIMESTAMPNTZ)) / 1000
                      ) AS BIGINT)
                    ) / NULLIF(1000, 0)
                  ) AS BIGINT)
                ) OVER (PARTITION BY "t11"."__ts_line") AS "lo_24",
                COUNT(
                  CAST(TRUNC(
                    (
                      CAST(TRUNC(DATE_PART(EPOCH_MICROSECOND, CAST("t11"."__ts_at" AS TIMESTAMPNTZ)) / 1000) AS BIGINT) - CAST(TRUNC(
                        DATE_PART(EPOCH_MICROSECOND, CAST(CAST('1970-01-01' AS DATE) AS TIMESTAMPNTZ)) / 1000
                      ) AS BIGINT)
                    ) / NULLIF(1000, 0)
                  ) AS BIGINT)
                ) OVER (PARTITION BY "t11"."__ts_line") AS "n_25"
              FROM "__let0" AS "t11"
            ) AS "t13"
          ) AS "t14"
        ) AS "t15"
      ) AS "t17"
    ) AS "t19"
      ON "t10"."date" = "t19"."yd_34"
    WHERE
      CASE
        WHEN NOT "t10"."mx_39" IS NULL
        AND NOT "t19"."my_40" IS NULL
        AND "t10"."mx_39" > 1
        AND "t19"."my_40" > 1
        THEN CAST(CHR(  31) || '2181:6' || CHR(  30) || (
          'two lines meet where both have several rows on one date, and no pairing of them is right: name each line\'s instrument (BY, or a subscript such as close[\'AAA\']), or add SAMPLE BY 1d and say how a date\'s rows are taken, such as last(close) (R6; the time model\'s D1)'
        ) || CHR(  31) AS BOOLEAN)
        ELSE TRUE
      END
      AND NOT "t19"."y" IS NULL
      AND NOT "t10"."x" IS NULL
      AND (
        "t19"."y" IS DISTINCT FROM 0
      )
    UNION ALL
    SELECT
      "t25"."key" AS "key",
      CASE WHEN "t25"."date" >= "t35"."yd_70" THEN "t25"."date" ELSE "t35"."yd_70" END AS "date",
      (
        CAST("t25"."x" AS DOUBLE) / CAST("t35"."y" AS DOUBLE)
      ) * 100 AS "value",
      2 AS "line_src_7"
    FROM (
      SELECT
        "t23"."key" AS "key",
        "t23"."date" AS "date",
        POWER(
          (
            CAST("t23"."value" AS DOUBLE) / CAST("t23"."line_e0_49" AS DOUBLE)
          ),
          (
            CAST(365.25 AS DOUBLE) / CAST("t23"."line_dn_50" - "t23"."line_d0_48" AS DOUBLE)
          )
        ) - 1 AS "x",
        COUNT(*) OVER (PARTITION BY "t23"."key", "t23"."date") AS "mx_75"
      FROM (
        SELECT
          "t21"."__ts_line" AS "key",
          "t21"."__ts_at" AS "date",
          "t21"."__ts_base_0" AS "value",
          DATEDIFF(DAY, CAST('1970-01-01' AS DATE), "t21"."__ts_at") AS "line_dn_50",
          LAG("t21"."__ts_base_0", 62) OVER (PARTITION BY "t21"."__ts_line" ORDER BY "t21"."__ts_at") AS "line_e0_49",
          LAG(DATEDIFF(DAY, CAST('1970-01-01' AS DATE), "t21"."__ts_at"), 62) OVER (PARTITION BY "t21"."__ts_line" ORDER BY "t21"."__ts_at") AS "line_d0_48"
        FROM "__let0" AS "t21"
        QUALIFY
          NOT "t21"."__ts_base_0" IS NULL
          AND NOT LAG("t21"."__ts_base_0", 62) OVER (PARTITION BY "t21"."__ts_line" ORDER BY "t21"."__ts_at") IS NULL
          AND DATEDIFF(DAY, CAST('1970-01-01' AS DATE), "t21"."__ts_at") > LAG(DATEDIFF(DAY, CAST('1970-01-01' AS DATE), "t21"."__ts_at"), 62) OVER (PARTITION BY "t21"."__ts_line" ORDER BY "t21"."__ts_at")
      ) AS "t23"
    ) AS "t25"
    JOIN (
      SELECT
        "t32"."date" AS "yd_70",
        CASE
          WHEN CASE
            WHEN COUNT(*) OVER (PARTITION BY "t32"."key", "t32"."date") > 1
            THEN CAST(CHR(  31) || '2782:15' || CHR(  30) || (
              'a word that reads its line in order met a line with several rows on one date, which have no order: add BY or a subscript, or SAMPLE BY 1d with last(x) (D8)'
            ) || CHR(  31) AS BOOLEAN)
            ELSE TRUE
          END
          THEN "t32"."value"
          ELSE NULL
        END AS "y",
        COUNT(*) OVER (PARTITION BY "t32"."key", "t32"."date") AS "my_76"
      FROM (
        SELECT
          "t31"."key" AS "key",
          "t31"."date" AS "date",
          "t31"."m_63" AS "value"
        FROM (
          SELECT
            "t30"."key" AS "key",
            "t30"."date" AS "date",
            CASE
              WHEN COUNT(
                "t30"."m_62" * CASE
                  WHEN CAST("t30"."py" AS DOUBLE) < 0
                  THEN CAST(CHR(  31) || (
                    '\x1cLG#3'
                  ) || CHR(  31) AS DOUBLE)
                  ELSE SQRT("t30"."py")
                END * 100
              ) OVER (
                PARTITION BY "t30"."key"
                ORDER BY "t30"."date"
                ROWS BETWEEN 62 PRECEDING AND CURRENT ROW
              ) < CASE WHEN FALSE THEN 2 ELSE 63 END
              THEN NULL
              ELSE STDDEV(
                "t30"."m_62" * CASE
                  WHEN CAST("t30"."py" AS DOUBLE) < 0
                  THEN CAST(CHR(  31) || (
                    '\x1cLG#3'
                  ) || CHR(  31) AS DOUBLE)
                  ELSE SQRT("t30"."py")
                END * 100
              ) OVER (
                PARTITION BY "t30"."key"
                ORDER BY "t30"."date"
                ROWS BETWEEN 62 PRECEDING AND CURRENT ROW
              )
            END AS "m_63"
          FROM (
            SELECT
              "t29"."key" AS "key",
              "t29"."date" AS "date",
              CASE
                WHEN "t29"."g_56" IS NULL
                THEN NULL
                WHEN "t29"."g_56" >= CAST(1.0 AS DECIMAL(2, 1)) AND "t29"."g_56" < 2.1
                THEN 252
                WHEN "t29"."g_56" >= CAST(6.0 AS DECIMAL(2, 1))
                AND "t29"."g_56" < CAST(8.0 AS DECIMAL(2, 1))
                THEN 52
                WHEN "t29"."g_56" >= CAST(14.0 AS DECIMAL(3, 1))
                AND "t29"."g_56" < CAST(17.0 AS DECIMAL(3, 1))
                THEN 26
                WHEN "t29"."g_56" >= CAST(25.0 AS DECIMAL(3, 1))
                AND "t29"."g_56" < CAST(35.0 AS DECIMAL(3, 1))
                THEN 12
                WHEN "t29"."g_56" >= CAST(85.0 AS DECIMAL(3, 1))
                AND "t29"."g_56" < CAST(97.0 AS DECIMAL(3, 1))
                THEN 4
                WHEN "t29"."g_56" >= CAST(360.0 AS DECIMAL(4, 1))
                AND "t29"."g_56" < CAST(386.0 AS DECIMAL(4, 1))
                THEN 1
                ELSE NULL
              END AS "py",
              CASE
                WHEN LAG("t29"."value", 1) OVER (PARTITION BY "t29"."key" ORDER BY "t29"."date") = 0
                THEN NULL
                ELSE (
                  CAST("t29"."value" AS DOUBLE) / CAST(LAG("t29"."value", 1) OVER (PARTITION BY "t29"."key" ORDER BY "t29"."date") AS DOUBLE)
                ) - 1
              END AS "m_62"
            FROM (
              SELECT
                "t28"."key" AS "key",
                "t28"."date" AS "date",
                "t28"."value" AS "value",
                CASE
                  WHEN "t28"."n_59" < 2
                  THEN NULL
                  ELSE (
                    CAST(CASE
                      WHEN CAST(TRUNC(
                        (
                          CAST(TRUNC(
                            DATE_PART(EPOCH_MICROSECOND, CAST(CAST('1970-01-02' AS DATE) AS TIMESTAMPNTZ)) / 1000
                          ) AS BIGINT) - CAST(TRUNC(
                            DATE_PART(EPOCH_MICROSECOND, CAST(CAST('1970-01-01' AS DATE) AS TIMESTAMPNTZ)) / 1000
                          ) AS BIGINT)
                        ) / NULLIF(1000, 0)
                      ) AS BIGINT) = 0
                      THEN CAST(CHR(  31) || (
                        '\x1cLG#2'
                      ) || CHR(  31) AS DOUBLE)
                      ELSE (
                        CAST("t28"."hi_57" - "t28"."lo_58" AS DOUBLE) / CAST(CAST(TRUNC(
                          (
                            CAST(TRUNC(
                              DATE_PART(EPOCH_MICROSECOND, CAST(CAST('1970-01-02' AS DATE) AS TIMESTAMPNTZ)) / 1000
                            ) AS BIGINT) - CAST(TRUNC(
                              DATE_PART(EPOCH_MICROSECOND, CAST(CAST('1970-01-01' AS DATE) AS TIMESTAMPNTZ)) / 1000
                            ) AS BIGINT)
                          ) / NULLIF(1000, 0)
                        ) AS BIGINT) AS DOUBLE)
                      )
                    END AS DOUBLE) / CAST("t28"."n_59" - 1 AS DOUBLE)
                  )
                END AS "g_56"
              FROM (
                SELECT
                  "t26"."__ts_line" AS "key",
                  "t26"."__ts_at" AS "date",
                  "t26"."__ts_base_0" AS "value",
                  MAX(
                    CAST(TRUNC(
                      (
                        CAST(TRUNC(DATE_PART(EPOCH_MICROSECOND, CAST("t26"."__ts_at" AS TIMESTAMPNTZ)) / 1000) AS BIGINT) - CAST(TRUNC(
                          DATE_PART(EPOCH_MICROSECOND, CAST(CAST('1970-01-01' AS DATE) AS TIMESTAMPNTZ)) / 1000
                        ) AS BIGINT)
                      ) / NULLIF(1000, 0)
                    ) AS BIGINT)
                  ) OVER (PARTITION BY "t26"."__ts_line") AS "hi_57",
                  MIN(
                    CAST(TRUNC(
                      (
                        CAST(TRUNC(DATE_PART(EPOCH_MICROSECOND, CAST("t26"."__ts_at" AS TIMESTAMPNTZ)) / 1000) AS BIGINT) - CAST(TRUNC(
                          DATE_PART(EPOCH_MICROSECOND, CAST(CAST('1970-01-01' AS DATE) AS TIMESTAMPNTZ)) / 1000
                        ) AS BIGINT)
                      ) / NULLIF(1000, 0)
                    ) AS BIGINT)
                  ) OVER (PARTITION BY "t26"."__ts_line") AS "lo_58",
                  COUNT(
                    CAST(TRUNC(
                      (
                        CAST(TRUNC(DATE_PART(EPOCH_MICROSECOND, CAST("t26"."__ts_at" AS TIMESTAMPNTZ)) / 1000) AS BIGINT) - CAST(TRUNC(
                          DATE_PART(EPOCH_MICROSECOND, CAST(CAST('1970-01-01' AS DATE) AS TIMESTAMPNTZ)) / 1000
                        ) AS BIGINT)
                      ) / NULLIF(1000, 0)
                    ) AS BIGINT)
                  ) OVER (PARTITION BY "t26"."__ts_line") AS "n_59"
                FROM "__let0" AS "t26"
              ) AS "t28"
            ) AS "t29"
          ) AS "t30"
        ) AS "t31"
        QUALIFY
          CASE
            WHEN CASE
              WHEN COUNT(*) OVER (PARTITION BY "t31"."key", "t31"."date") > 1
              THEN CAST(CHR(  31) || '2782:15' || CHR(  30) || (
                'a word that reads its line in order met a line with several rows on one date, which have no order: add BY or a subscript, or SAMPLE BY 1d with last(x) (D8)'
              ) || CHR(  31) AS BOOLEAN)
              ELSE TRUE
            END
            THEN ROW_NUMBER() OVER (PARTITION BY "t31"."key" ORDER BY "t31"."date") > 63
            ELSE FALSE
          END
      ) AS "t32"
    ) AS "t35"
      ON "t25"."date" = "t35"."yd_70"
    WHERE
      CASE
        WHEN NOT "t25"."mx_75" IS NULL
        AND NOT "t35"."my_76" IS NULL
        AND "t25"."mx_75" > 1
        AND "t35"."my_76" > 1
        THEN CAST(CHR(  31) || '2181:6' || CHR(  30) || (
          'two lines meet where both have several rows on one date, and no pairing of them is right: name each line\'s instrument (BY, or a subscript such as close[\'AAA\']), or add SAMPLE BY 1d and say how a date\'s rows are taken, such as last(close) (R6; the time model\'s D1)'
        ) || CHR(  31) AS BOOLEAN)
        ELSE TRUE
      END
      AND NOT "t35"."y" IS NULL
      AND NOT "t25"."x" IS NULL
      AND (
        "t35"."y" IS DISTINCT FROM 0
      )
  ) AS "t37"
) AS "t38"
WHERE
  CASE
    WHEN CASE
      WHEN FALSE
      THEN CAST(CHR(  31) || '2632:15' || CHR(  30) || (
        'a window\'s ramp, r, is a whole number from 0: gs-quant\'s Window(w, r) refuses a negative one (item 13)'
      ) || CHR(  31) AS BOOLEAN)
      ELSE TRUE
    END
    THEN "t38"."line_n_5" >= 63
    AND "t38"."line_at_6" > CASE WHEN "t38"."line_n_5" = 63 THEN 10 ELSE 11 END
    AND CASE
      WHEN "t38"."line_src_7" = 1
      THEN "t38"."line_at_6" <= 63
      ELSE "t38"."line_src_7" = 2 AND "t38"."line_at_6" > 63
    END
    ELSE FALSE
  END
  AND NOT "t38"."value" IS NULL
ORDER BY
  "t38"."date"
