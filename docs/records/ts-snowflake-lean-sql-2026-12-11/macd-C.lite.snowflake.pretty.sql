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
    AND "t0"."SYMBOL" = 'SPX'
    AND NOT "t0"."DATE" IS NULL
    AND NOT "t0"."CLOSE" IS NULL
)
SELECT
  "t38"."o_217" AS "date",
  CASE
    WHEN "t38"."__ts_macd_1" IS NULL OR "t38"."__ts_macd_2" IS NULL
    THEN NULL
    ELSE "t38"."__ts_macd_1" - "t38"."__ts_macd_2"
  END AS "ts_value"
FROM (
  SELECT
    "t16"."__ts_macd_1" AS "__ts_macd_1",
    "t37"."__ts_macd_2" AS "__ts_macd_2",
    CASE
      WHEN "t16"."__ts_at" >= "t37"."__ts_ja_5"
      THEN "t16"."__ts_at"
      ELSE "t37"."__ts_ja_5"
    END AS "o_217"
  FROM (
    SELECT
      "t8"."__ts_at" AS "__ts_at",
      CASE
        WHEN CASE
          WHEN "t8"."mx_218" > 1
          THEN CAST(CHR(  31) || '2782:15' || CHR(  30) || (
            'a word that reads its line in order met a line with several rows on one date, which have no order: add BY or a subscript, or SAMPLE BY 1d with last(x) (D8)'
          ) || CHR(  31) AS BOOLEAN)
          ELSE TRUE
        END
        THEN CASE
          WHEN "t8"."k_133" IS NULL
          THEN NULL
          WHEN "t8"."c_125" IS NULL
          THEN (
            CAST(1.0 AS DECIMAL(2, 1)) - (
              CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
            )
          ) * POWER((
            CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
          ), "t8"."pos_131") * "t8"."s_129"
          ELSE (
            CAST(1.0 AS DECIMAL(2, 1)) - (
              CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
            )
          ) * POWER((
            CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
          ), "t8"."pos_131") * "t8"."s_129" + POWER((
            CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
          ), "t8"."pos_131" + 1) * (
            (
              CAST(1.0 AS DECIMAL(2, 1)) - (
                CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
              )
            ) * POWER(
              (
                CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
              ),
              CAST(CEIL(
                (
                  CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                    CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                  )) AS DOUBLE)
                )
              ) AS BIGINT) - 1
            ) * "t8"."c_125"
          )
        END - CASE
          WHEN "t8"."k_133" IS NULL
          THEN NULL
          WHEN "t8"."c_141" IS NULL
          THEN (
            CAST(1.0 AS DECIMAL(2, 1)) - (
              CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
            )
          ) * POWER((
            CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
          ), "t8"."pos_147") * "t8"."s_145"
          ELSE (
            CAST(1.0 AS DECIMAL(2, 1)) - (
              CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
            )
          ) * POWER((
            CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
          ), "t8"."pos_147") * "t8"."s_145" + POWER((
            CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
          ), "t8"."pos_147" + 1) * (
            (
              CAST(1.0 AS DECIMAL(2, 1)) - (
                CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
              )
            ) * POWER(
              (
                CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
              ),
              CAST(CEIL(
                (
                  CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                    CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                  )) AS DOUBLE)
                )
              ) AS BIGINT) - 1
            ) * "t8"."c_141"
          )
        END
        ELSE NULL
      END AS "__ts_macd_1",
      "t8"."__ts_at" AS "__ts_p0",
      "t8"."mx_218" AS "mx_218"
    FROM (
      SELECT
        "t7"."__ts_at" AS "__ts_at",
        "t7"."k_133" AS "k_133",
        "t7"."pos_131" AS "pos_131",
        "t7"."pos_147" AS "pos_147",
        "t7"."s_129" AS "s_129",
        "t7"."s_145" AS "s_145",
        MAX(CASE WHEN "t7"."pos_131" = 0 THEN "t7"."bf_126" ELSE NULL END) OVER (
          PARTITION BY "t7"."__ts_line", "t7"."blk_132"
          ORDER BY "t7"."__ts_at"
          ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        ) AS "c_125",
        MAX(CASE WHEN "t7"."pos_147" = 0 THEN "t7"."bf_142" ELSE NULL END) OVER (
          PARTITION BY "t7"."__ts_line", "t7"."blk_148"
          ORDER BY "t7"."__ts_at"
          ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        ) AS "c_141",
        "t7"."mx_218" AS "mx_218"
      FROM (
        SELECT
          "t6"."__ts_line" AS "__ts_line",
          "t6"."__ts_at" AS "__ts_at",
          "t6"."k_133" AS "k_133",
          "t6"."blk_132" AS "blk_132",
          "t6"."pos_131" AS "pos_131",
          "t6"."blk_148" AS "blk_148",
          "t6"."pos_147" AS "pos_147",
          "t6"."s_129" AS "s_129",
          "t6"."s_145" AS "s_145",
          LAG("t6"."tot_128") OVER (PARTITION BY "t6"."__ts_line", "t6"."has_127" ORDER BY "t6"."__ts_at") AS "bf_126",
          LAG("t6"."tot_144") OVER (PARTITION BY "t6"."__ts_line", "t6"."has_127" ORDER BY "t6"."__ts_at") AS "bf_142",
          "t6"."mx_218" AS "mx_218"
        FROM (
          SELECT
            "t5"."__ts_line" AS "__ts_line",
            "t5"."__ts_at" AS "__ts_at",
            "t5"."k_133" AS "k_133",
            "t5"."blk_132" AS "blk_132",
            "t5"."pos_131" AS "pos_131",
            "t5"."blk_148" AS "blk_148",
            "t5"."pos_147" AS "pos_147",
            SUM("t5"."u_130") OVER (
              PARTITION BY "t5"."__ts_line", "t5"."blk_132"
              ORDER BY "t5"."__ts_at"
              ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS "s_129",
            SUM("t5"."u_130") OVER (
              PARTITION BY "t5"."__ts_line", "t5"."blk_132"
              ORDER BY "t5"."__ts_at"
              ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
            ) AS "tot_128",
            CASE WHEN "t5"."k_133" IS NULL THEN 0 ELSE 1 END AS "has_127",
            SUM("t5"."u_146") OVER (
              PARTITION BY "t5"."__ts_line", "t5"."blk_148"
              ORDER BY "t5"."__ts_at"
              ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS "s_145",
            SUM("t5"."u_146") OVER (
              PARTITION BY "t5"."__ts_line", "t5"."blk_148"
              ORDER BY "t5"."__ts_at"
              ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
            ) AS "tot_144",
            "t5"."mx_218" AS "mx_218"
          FROM (
            SELECT
              "t4"."__ts_line" AS "__ts_line",
              "t4"."__ts_at" AS "__ts_at",
              CASE
                WHEN "t4"."__ts_base_0" IS NULL OR "t4"."n_134" - 1 < 0
                THEN NULL
                ELSE "t4"."n_134" - 1
              END AS "k_133",
              CAST(FLOOR(
                CASE
                  WHEN CAST(CEIL(
                    (
                      CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                        CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                      )) AS DOUBLE)
                    )
                  ) AS BIGINT) = 0
                  THEN CAST(CHR(  31) || (
                    '\x1cLG#1'
                  ) || CHR(  31) AS DOUBLE)
                  ELSE (
                    CAST(CASE
                      WHEN "t4"."__ts_base_0" IS NULL OR "t4"."n_134" - 1 < 0
                      THEN NULL
                      ELSE "t4"."n_134" - 1
                    END AS DOUBLE) / CAST(CAST(CEIL(
                      (
                        CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                          CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                        )) AS DOUBLE)
                      )
                    ) AS BIGINT) AS DOUBLE)
                  )
                END
              ) AS BIGINT) AS "blk_132",
              CASE
                WHEN "t4"."__ts_base_0" IS NULL OR "t4"."n_134" - 1 < 0
                THEN NULL
                ELSE "t4"."n_134" - 1
              END - CAST(FLOOR(
                CASE
                  WHEN CAST(CEIL(
                    (
                      CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                        CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                      )) AS DOUBLE)
                    )
                  ) AS BIGINT) = 0
                  THEN CAST(CHR(  31) || (
                    '\x1cLG#1'
                  ) || CHR(  31) AS DOUBLE)
                  ELSE (
                    CAST(CASE
                      WHEN "t4"."__ts_base_0" IS NULL OR "t4"."n_134" - 1 < 0
                      THEN NULL
                      ELSE "t4"."n_134" - 1
                    END AS DOUBLE) / CAST(CAST(CEIL(
                      (
                        CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                          CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                        )) AS DOUBLE)
                      )
                    ) AS BIGINT) AS DOUBLE)
                  )
                END
              ) AS BIGINT) * CAST(CEIL(
                (
                  CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                    CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                  )) AS DOUBLE)
                )
              ) AS BIGINT) AS "pos_131",
              CASE
                WHEN CASE
                  WHEN "t4"."__ts_base_0" IS NULL OR "t4"."n_134" - 1 < 0
                  THEN NULL
                  ELSE "t4"."n_134" - 1
                END = 0
                THEN (
                  CAST("t4"."__ts_base_0" AS DOUBLE) / CAST(CAST(1.0 AS DECIMAL(2, 1)) - (
                    CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                  ) AS DOUBLE)
                )
                ELSE "t4"."__ts_base_0"
              END * POWER(
                (
                  CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                ),
                0 - (
                  CASE
                    WHEN "t4"."__ts_base_0" IS NULL OR "t4"."n_134" - 1 < 0
                    THEN NULL
                    ELSE "t4"."n_134" - 1
                  END - CAST(FLOOR(
                    CASE
                      WHEN CAST(CEIL(
                        (
                          CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                            CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                          )) AS DOUBLE)
                        )
                      ) AS BIGINT) = 0
                      THEN CAST(CHR(  31) || (
                        '\x1cLG#1'
                      ) || CHR(  31) AS DOUBLE)
                      ELSE (
                        CAST(CASE
                          WHEN "t4"."__ts_base_0" IS NULL OR "t4"."n_134" - 1 < 0
                          THEN NULL
                          ELSE "t4"."n_134" - 1
                        END AS DOUBLE) / CAST(CAST(CEIL(
                          (
                            CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                              CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                            )) AS DOUBLE)
                          )
                        ) AS BIGINT) AS DOUBLE)
                      )
                    END
                  ) AS BIGINT) * CAST(CEIL(
                    (
                      CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                        CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                      )) AS DOUBLE)
                    )
                  ) AS BIGINT)
                )
              ) AS "u_130",
              CAST(FLOOR(
                CASE
                  WHEN CAST(CEIL(
                    (
                      CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                        CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                      )) AS DOUBLE)
                    )
                  ) AS BIGINT) = 0
                  THEN CAST(CHR(  31) || (
                    '\x1cLG#1'
                  ) || CHR(  31) AS DOUBLE)
                  ELSE (
                    CAST(CASE
                      WHEN "t4"."__ts_base_0" IS NULL OR "t4"."n_134" - 1 < 0
                      THEN NULL
                      ELSE "t4"."n_134" - 1
                    END AS DOUBLE) / CAST(CAST(CEIL(
                      (
                        CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                          CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                        )) AS DOUBLE)
                      )
                    ) AS BIGINT) AS DOUBLE)
                  )
                END
              ) AS BIGINT) AS "blk_148",
              CASE
                WHEN "t4"."__ts_base_0" IS NULL OR "t4"."n_134" - 1 < 0
                THEN NULL
                ELSE "t4"."n_134" - 1
              END - CAST(FLOOR(
                CASE
                  WHEN CAST(CEIL(
                    (
                      CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                        CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                      )) AS DOUBLE)
                    )
                  ) AS BIGINT) = 0
                  THEN CAST(CHR(  31) || (
                    '\x1cLG#1'
                  ) || CHR(  31) AS DOUBLE)
                  ELSE (
                    CAST(CASE
                      WHEN "t4"."__ts_base_0" IS NULL OR "t4"."n_134" - 1 < 0
                      THEN NULL
                      ELSE "t4"."n_134" - 1
                    END AS DOUBLE) / CAST(CAST(CEIL(
                      (
                        CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                          CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                        )) AS DOUBLE)
                      )
                    ) AS BIGINT) AS DOUBLE)
                  )
                END
              ) AS BIGINT) * CAST(CEIL(
                (
                  CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                    CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                  )) AS DOUBLE)
                )
              ) AS BIGINT) AS "pos_147",
              CASE
                WHEN CASE
                  WHEN "t4"."__ts_base_0" IS NULL OR "t4"."n_134" - 1 < 0
                  THEN NULL
                  ELSE "t4"."n_134" - 1
                END = 0
                THEN (
                  CAST("t4"."__ts_base_0" AS DOUBLE) / CAST(CAST(1.0 AS DECIMAL(2, 1)) - (
                    CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                  ) AS DOUBLE)
                )
                ELSE "t4"."__ts_base_0"
              END * POWER(
                (
                  CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                ),
                0 - (
                  CASE
                    WHEN "t4"."__ts_base_0" IS NULL OR "t4"."n_134" - 1 < 0
                    THEN NULL
                    ELSE "t4"."n_134" - 1
                  END - CAST(FLOOR(
                    CASE
                      WHEN CAST(CEIL(
                        (
                          CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                            CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                          )) AS DOUBLE)
                        )
                      ) AS BIGINT) = 0
                      THEN CAST(CHR(  31) || (
                        '\x1cLG#1'
                      ) || CHR(  31) AS DOUBLE)
                      ELSE (
                        CAST(CASE
                          WHEN "t4"."__ts_base_0" IS NULL OR "t4"."n_134" - 1 < 0
                          THEN NULL
                          ELSE "t4"."n_134" - 1
                        END AS DOUBLE) / CAST(CAST(CEIL(
                          (
                            CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                              CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                            )) AS DOUBLE)
                          )
                        ) AS BIGINT) AS DOUBLE)
                      )
                    END
                  ) AS BIGINT) * CAST(CEIL(
                    (
                      CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                        CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                      )) AS DOUBLE)
                    )
                  ) AS BIGINT)
                )
              ) AS "u_146",
              "t4"."mx_218" AS "mx_218"
            FROM (
              SELECT
                "t2"."__ts_line" AS "__ts_line",
                "t2"."__ts_at" AS "__ts_at",
                "t2"."__ts_base_0" AS "__ts_base_0",
                COUNT("t2"."__ts_base_0") OVER (
                  PARTITION BY "t2"."__ts_line"
                  ORDER BY "t2"."__ts_at"
                  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                ) AS "n_134",
                COUNT(*) OVER (PARTITION BY "t2"."__ts_line", "t2"."__ts_at") AS "mx_218"
              FROM "__let0" AS "t2"
            ) AS "t4"
          ) AS "t5"
        ) AS "t6"
      ) AS "t7"
    ) AS "t8"
  ) AS "t16"
  JOIN (
    SELECT
      "t34"."date" AS "__ts_jp_4",
      "t34"."date" AS "__ts_ja_5",
      CASE
        WHEN CASE
          WHEN COUNT(*) OVER (PARTITION BY "t34"."key", "t34"."date") > 1
          THEN CAST(CHR(  31) || '2782:15' || CHR(  30) || (
            'a word that reads its line in order met a line with several rows on one date, which have no order: add BY or a subscript, or SAMPLE BY 1d with last(x) (D8)'
          ) || CHR(  31) AS BOOLEAN)
          ELSE TRUE
        END
        THEN CASE
          WHEN "t34"."k_207" IS NULL
          THEN NULL
          WHEN "t34"."c_199" IS NULL
          THEN (
            CAST(1.0 AS DECIMAL(2, 1)) - (
              CAST(8 AS DOUBLE) / CAST(10 AS DOUBLE)
            )
          ) * POWER((
            CAST(8 AS DOUBLE) / CAST(10 AS DOUBLE)
          ), "t34"."pos_205") * "t34"."s_203"
          ELSE (
            CAST(1.0 AS DECIMAL(2, 1)) - (
              CAST(8 AS DOUBLE) / CAST(10 AS DOUBLE)
            )
          ) * POWER((
            CAST(8 AS DOUBLE) / CAST(10 AS DOUBLE)
          ), "t34"."pos_205") * "t34"."s_203" + POWER((
            CAST(8 AS DOUBLE) / CAST(10 AS DOUBLE)
          ), "t34"."pos_205" + 1) * (
            (
              CAST(1.0 AS DECIMAL(2, 1)) - (
                CAST(8 AS DOUBLE) / CAST(10 AS DOUBLE)
              )
            ) * POWER(
              (
                CAST(8 AS DOUBLE) / CAST(10 AS DOUBLE)
              ),
              CAST(CEIL(
                (
                  CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                    CAST(8 AS DOUBLE) / CAST(10 AS DOUBLE)
                  )) AS DOUBLE)
                )
              ) AS BIGINT) - 1
            ) * "t34"."c_199"
          )
        END
        ELSE NULL
      END AS "__ts_macd_2",
      COUNT(*) OVER (PARTITION BY "t34"."key", "t34"."date") AS "my_219"
    FROM (
      SELECT
        "t33"."key" AS "key",
        "t33"."date" AS "date",
        "t33"."k_207" AS "k_207",
        "t33"."pos_205" AS "pos_205",
        "t33"."s_203" AS "s_203",
        MAX(CASE WHEN "t33"."pos_205" = 0 THEN "t33"."bf_200" ELSE NULL END) OVER (
          PARTITION BY "t33"."l_209", "t33"."blk_206"
          ORDER BY "t33"."d_210"
          ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        ) AS "c_199"
      FROM (
        SELECT
          "t32"."key" AS "key",
          "t32"."date" AS "date",
          "t32"."l_209" AS "l_209",
          "t32"."d_210" AS "d_210",
          "t32"."k_207" AS "k_207",
          "t32"."blk_206" AS "blk_206",
          "t32"."pos_205" AS "pos_205",
          "t32"."s_203" AS "s_203",
          LAG("t32"."tot_202") OVER (PARTITION BY "t32"."l_209", "t32"."has_201" ORDER BY "t32"."d_210") AS "bf_200"
        FROM (
          SELECT
            "t31"."key" AS "key",
            "t31"."date" AS "date",
            "t31"."l_209" AS "l_209",
            "t31"."d_210" AS "d_210",
            "t31"."k_207" AS "k_207",
            "t31"."blk_206" AS "blk_206",
            "t31"."pos_205" AS "pos_205",
            SUM("t31"."u_204") OVER (
              PARTITION BY "t31"."l_209", "t31"."blk_206"
              ORDER BY "t31"."d_210"
              ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS "s_203",
            SUM("t31"."u_204") OVER (
              PARTITION BY "t31"."l_209", "t31"."blk_206"
              ORDER BY "t31"."d_210"
              ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
            ) AS "tot_202",
            CASE WHEN "t31"."k_207" IS NULL THEN 0 ELSE 1 END AS "has_201"
          FROM (
            SELECT
              "t30"."key" AS "key",
              "t30"."date" AS "date",
              "t30"."l_209" AS "l_209",
              "t30"."d_210" AS "d_210",
              CASE
                WHEN "t30"."v_211" IS NULL OR "t30"."n_208" - 1 < 0
                THEN NULL
                ELSE "t30"."n_208" - 1
              END AS "k_207",
              CAST(FLOOR(
                CASE
                  WHEN CAST(CEIL(
                    (
                      CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                        CAST(8 AS DOUBLE) / CAST(10 AS DOUBLE)
                      )) AS DOUBLE)
                    )
                  ) AS BIGINT) = 0
                  THEN CAST(CHR(  31) || (
                    '\x1cLG#1'
                  ) || CHR(  31) AS DOUBLE)
                  ELSE (
                    CAST(CASE
                      WHEN "t30"."v_211" IS NULL OR "t30"."n_208" - 1 < 0
                      THEN NULL
                      ELSE "t30"."n_208" - 1
                    END AS DOUBLE) / CAST(CAST(CEIL(
                      (
                        CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                          CAST(8 AS DOUBLE) / CAST(10 AS DOUBLE)
                        )) AS DOUBLE)
                      )
                    ) AS BIGINT) AS DOUBLE)
                  )
                END
              ) AS BIGINT) AS "blk_206",
              CASE
                WHEN "t30"."v_211" IS NULL OR "t30"."n_208" - 1 < 0
                THEN NULL
                ELSE "t30"."n_208" - 1
              END - CAST(FLOOR(
                CASE
                  WHEN CAST(CEIL(
                    (
                      CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                        CAST(8 AS DOUBLE) / CAST(10 AS DOUBLE)
                      )) AS DOUBLE)
                    )
                  ) AS BIGINT) = 0
                  THEN CAST(CHR(  31) || (
                    '\x1cLG#1'
                  ) || CHR(  31) AS DOUBLE)
                  ELSE (
                    CAST(CASE
                      WHEN "t30"."v_211" IS NULL OR "t30"."n_208" - 1 < 0
                      THEN NULL
                      ELSE "t30"."n_208" - 1
                    END AS DOUBLE) / CAST(CAST(CEIL(
                      (
                        CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                          CAST(8 AS DOUBLE) / CAST(10 AS DOUBLE)
                        )) AS DOUBLE)
                      )
                    ) AS BIGINT) AS DOUBLE)
                  )
                END
              ) AS BIGINT) * CAST(CEIL(
                (
                  CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                    CAST(8 AS DOUBLE) / CAST(10 AS DOUBLE)
                  )) AS DOUBLE)
                )
              ) AS BIGINT) AS "pos_205",
              CASE
                WHEN CASE
                  WHEN "t30"."v_211" IS NULL OR "t30"."n_208" - 1 < 0
                  THEN NULL
                  ELSE "t30"."n_208" - 1
                END = 0
                THEN (
                  CAST("t30"."sv_212" AS DOUBLE) / CAST(CAST(1.0 AS DECIMAL(2, 1)) - (
                    CAST(8 AS DOUBLE) / CAST(10 AS DOUBLE)
                  ) AS DOUBLE)
                )
                ELSE "t30"."v_211"
              END * POWER(
                (
                  CAST(8 AS DOUBLE) / CAST(10 AS DOUBLE)
                ),
                0 - (
                  CASE
                    WHEN "t30"."v_211" IS NULL OR "t30"."n_208" - 1 < 0
                    THEN NULL
                    ELSE "t30"."n_208" - 1
                  END - CAST(FLOOR(
                    CASE
                      WHEN CAST(CEIL(
                        (
                          CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                            CAST(8 AS DOUBLE) / CAST(10 AS DOUBLE)
                          )) AS DOUBLE)
                        )
                      ) AS BIGINT) = 0
                      THEN CAST(CHR(  31) || (
                        '\x1cLG#1'
                      ) || CHR(  31) AS DOUBLE)
                      ELSE (
                        CAST(CASE
                          WHEN "t30"."v_211" IS NULL OR "t30"."n_208" - 1 < 0
                          THEN NULL
                          ELSE "t30"."n_208" - 1
                        END AS DOUBLE) / CAST(CAST(CEIL(
                          (
                            CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                              CAST(8 AS DOUBLE) / CAST(10 AS DOUBLE)
                            )) AS DOUBLE)
                          )
                        ) AS BIGINT) AS DOUBLE)
                      )
                    END
                  ) AS BIGINT) * CAST(CEIL(
                    (
                      CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                        CAST(8 AS DOUBLE) / CAST(10 AS DOUBLE)
                      )) AS DOUBLE)
                    )
                  ) AS BIGINT)
                )
              ) AS "u_204"
            FROM (
              SELECT
                "t29"."key" AS "key",
                "t29"."date" AS "date",
                "t29"."key" AS "l_209",
                "t29"."date" AS "d_210",
                "t29"."df_162" AS "v_211",
                "t29"."df_162" AS "sv_212",
                COUNT("t29"."df_162") OVER (
                  PARTITION BY "t29"."key"
                  ORDER BY "t29"."date"
                  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                ) AS "n_208"
              FROM (
                SELECT
                  "t23"."__ts_line" AS "key",
                  "t23"."__ts_at" AS "date",
                  CASE
                    WHEN "t23"."k_175" IS NULL
                    THEN NULL
                    WHEN "t23"."c_167" IS NULL
                    THEN (
                      CAST(1.0 AS DECIMAL(2, 1)) - (
                        CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                      )
                    ) * POWER((
                      CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                    ), "t23"."pos_173") * "t23"."s_171"
                    ELSE (
                      CAST(1.0 AS DECIMAL(2, 1)) - (
                        CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                      )
                    ) * POWER((
                      CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                    ), "t23"."pos_173") * "t23"."s_171" + POWER((
                      CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                    ), "t23"."pos_173" + 1) * (
                      (
                        CAST(1.0 AS DECIMAL(2, 1)) - (
                          CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                        )
                      ) * POWER(
                        (
                          CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                        ),
                        CAST(CEIL(
                          (
                            CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                              CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                            )) AS DOUBLE)
                          )
                        ) AS BIGINT) - 1
                      ) * "t23"."c_167"
                    )
                  END - CASE
                    WHEN "t23"."k_175" IS NULL
                    THEN NULL
                    WHEN "t23"."c_183" IS NULL
                    THEN (
                      CAST(1.0 AS DECIMAL(2, 1)) - (
                        CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                      )
                    ) * POWER((
                      CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                    ), "t23"."pos_189") * "t23"."s_187"
                    ELSE (
                      CAST(1.0 AS DECIMAL(2, 1)) - (
                        CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                      )
                    ) * POWER((
                      CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                    ), "t23"."pos_189") * "t23"."s_187" + POWER((
                      CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                    ), "t23"."pos_189" + 1) * (
                      (
                        CAST(1.0 AS DECIMAL(2, 1)) - (
                          CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                        )
                      ) * POWER(
                        (
                          CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                        ),
                        CAST(CEIL(
                          (
                            CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                              CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                            )) AS DOUBLE)
                          )
                        ) AS BIGINT) - 1
                      ) * "t23"."c_183"
                    )
                  END AS "df_162"
                FROM (
                  SELECT
                    "t22"."__ts_line" AS "__ts_line",
                    "t22"."__ts_at" AS "__ts_at",
                    "t22"."k_175" AS "k_175",
                    "t22"."pos_173" AS "pos_173",
                    "t22"."pos_189" AS "pos_189",
                    "t22"."s_171" AS "s_171",
                    "t22"."s_187" AS "s_187",
                    MAX(CASE WHEN "t22"."pos_173" = 0 THEN "t22"."bf_168" ELSE NULL END) OVER (
                      PARTITION BY "t22"."__ts_line", "t22"."blk_174"
                      ORDER BY "t22"."__ts_at"
                      ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
                    ) AS "c_167",
                    MAX(CASE WHEN "t22"."pos_189" = 0 THEN "t22"."bf_184" ELSE NULL END) OVER (
                      PARTITION BY "t22"."__ts_line", "t22"."blk_190"
                      ORDER BY "t22"."__ts_at"
                      ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
                    ) AS "c_183"
                  FROM (
                    SELECT
                      "t21"."__ts_line" AS "__ts_line",
                      "t21"."__ts_at" AS "__ts_at",
                      "t21"."k_175" AS "k_175",
                      "t21"."blk_174" AS "blk_174",
                      "t21"."pos_173" AS "pos_173",
                      "t21"."blk_190" AS "blk_190",
                      "t21"."pos_189" AS "pos_189",
                      "t21"."s_171" AS "s_171",
                      "t21"."s_187" AS "s_187",
                      LAG("t21"."tot_170") OVER (PARTITION BY "t21"."__ts_line", "t21"."has_169" ORDER BY "t21"."__ts_at") AS "bf_168",
                      LAG("t21"."tot_186") OVER (PARTITION BY "t21"."__ts_line", "t21"."has_169" ORDER BY "t21"."__ts_at") AS "bf_184"
                    FROM (
                      SELECT
                        "t20"."__ts_line" AS "__ts_line",
                        "t20"."__ts_at" AS "__ts_at",
                        "t20"."k_175" AS "k_175",
                        "t20"."blk_174" AS "blk_174",
                        "t20"."pos_173" AS "pos_173",
                        "t20"."blk_190" AS "blk_190",
                        "t20"."pos_189" AS "pos_189",
                        SUM("t20"."u_172") OVER (
                          PARTITION BY "t20"."__ts_line", "t20"."blk_174"
                          ORDER BY "t20"."__ts_at"
                          ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                        ) AS "s_171",
                        SUM("t20"."u_172") OVER (
                          PARTITION BY "t20"."__ts_line", "t20"."blk_174"
                          ORDER BY "t20"."__ts_at"
                          ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
                        ) AS "tot_170",
                        CASE WHEN "t20"."k_175" IS NULL THEN 0 ELSE 1 END AS "has_169",
                        SUM("t20"."u_188") OVER (
                          PARTITION BY "t20"."__ts_line", "t20"."blk_190"
                          ORDER BY "t20"."__ts_at"
                          ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                        ) AS "s_187",
                        SUM("t20"."u_188") OVER (
                          PARTITION BY "t20"."__ts_line", "t20"."blk_190"
                          ORDER BY "t20"."__ts_at"
                          ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
                        ) AS "tot_186"
                      FROM (
                        SELECT
                          "t19"."__ts_line" AS "__ts_line",
                          "t19"."__ts_at" AS "__ts_at",
                          CASE
                            WHEN "t19"."__ts_base_0" IS NULL OR "t19"."n_176" - 1 < 0
                            THEN NULL
                            ELSE "t19"."n_176" - 1
                          END AS "k_175",
                          CAST(FLOOR(
                            CASE
                              WHEN CAST(CEIL(
                                (
                                  CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                                    CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                                  )) AS DOUBLE)
                                )
                              ) AS BIGINT) = 0
                              THEN CAST(CHR(  31) || (
                                '\x1cLG#1'
                              ) || CHR(  31) AS DOUBLE)
                              ELSE (
                                CAST(CASE
                                  WHEN "t19"."__ts_base_0" IS NULL OR "t19"."n_176" - 1 < 0
                                  THEN NULL
                                  ELSE "t19"."n_176" - 1
                                END AS DOUBLE) / CAST(CAST(CEIL(
                                  (
                                    CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                                      CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                                    )) AS DOUBLE)
                                  )
                                ) AS BIGINT) AS DOUBLE)
                              )
                            END
                          ) AS BIGINT) AS "blk_174",
                          CASE
                            WHEN "t19"."__ts_base_0" IS NULL OR "t19"."n_176" - 1 < 0
                            THEN NULL
                            ELSE "t19"."n_176" - 1
                          END - CAST(FLOOR(
                            CASE
                              WHEN CAST(CEIL(
                                (
                                  CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                                    CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                                  )) AS DOUBLE)
                                )
                              ) AS BIGINT) = 0
                              THEN CAST(CHR(  31) || (
                                '\x1cLG#1'
                              ) || CHR(  31) AS DOUBLE)
                              ELSE (
                                CAST(CASE
                                  WHEN "t19"."__ts_base_0" IS NULL OR "t19"."n_176" - 1 < 0
                                  THEN NULL
                                  ELSE "t19"."n_176" - 1
                                END AS DOUBLE) / CAST(CAST(CEIL(
                                  (
                                    CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                                      CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                                    )) AS DOUBLE)
                                  )
                                ) AS BIGINT) AS DOUBLE)
                              )
                            END
                          ) AS BIGINT) * CAST(CEIL(
                            (
                              CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                                CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                              )) AS DOUBLE)
                            )
                          ) AS BIGINT) AS "pos_173",
                          CASE
                            WHEN CASE
                              WHEN "t19"."__ts_base_0" IS NULL OR "t19"."n_176" - 1 < 0
                              THEN NULL
                              ELSE "t19"."n_176" - 1
                            END = 0
                            THEN (
                              CAST("t19"."__ts_base_0" AS DOUBLE) / CAST(CAST(1.0 AS DECIMAL(2, 1)) - (
                                CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                              ) AS DOUBLE)
                            )
                            ELSE "t19"."__ts_base_0"
                          END * POWER(
                            (
                              CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                            ),
                            0 - (
                              CASE
                                WHEN "t19"."__ts_base_0" IS NULL OR "t19"."n_176" - 1 < 0
                                THEN NULL
                                ELSE "t19"."n_176" - 1
                              END - CAST(FLOOR(
                                CASE
                                  WHEN CAST(CEIL(
                                    (
                                      CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                                        CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                                      )) AS DOUBLE)
                                    )
                                  ) AS BIGINT) = 0
                                  THEN CAST(CHR(  31) || (
                                    '\x1cLG#1'
                                  ) || CHR(  31) AS DOUBLE)
                                  ELSE (
                                    CAST(CASE
                                      WHEN "t19"."__ts_base_0" IS NULL OR "t19"."n_176" - 1 < 0
                                      THEN NULL
                                      ELSE "t19"."n_176" - 1
                                    END AS DOUBLE) / CAST(CAST(CEIL(
                                      (
                                        CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                                          CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                                        )) AS DOUBLE)
                                      )
                                    ) AS BIGINT) AS DOUBLE)
                                  )
                                END
                              ) AS BIGINT) * CAST(CEIL(
                                (
                                  CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                                    CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)
                                  )) AS DOUBLE)
                                )
                              ) AS BIGINT)
                            )
                          ) AS "u_172",
                          CAST(FLOOR(
                            CASE
                              WHEN CAST(CEIL(
                                (
                                  CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                                    CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                                  )) AS DOUBLE)
                                )
                              ) AS BIGINT) = 0
                              THEN CAST(CHR(  31) || (
                                '\x1cLG#1'
                              ) || CHR(  31) AS DOUBLE)
                              ELSE (
                                CAST(CASE
                                  WHEN "t19"."__ts_base_0" IS NULL OR "t19"."n_176" - 1 < 0
                                  THEN NULL
                                  ELSE "t19"."n_176" - 1
                                END AS DOUBLE) / CAST(CAST(CEIL(
                                  (
                                    CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                                      CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                                    )) AS DOUBLE)
                                  )
                                ) AS BIGINT) AS DOUBLE)
                              )
                            END
                          ) AS BIGINT) AS "blk_190",
                          CASE
                            WHEN "t19"."__ts_base_0" IS NULL OR "t19"."n_176" - 1 < 0
                            THEN NULL
                            ELSE "t19"."n_176" - 1
                          END - CAST(FLOOR(
                            CASE
                              WHEN CAST(CEIL(
                                (
                                  CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                                    CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                                  )) AS DOUBLE)
                                )
                              ) AS BIGINT) = 0
                              THEN CAST(CHR(  31) || (
                                '\x1cLG#1'
                              ) || CHR(  31) AS DOUBLE)
                              ELSE (
                                CAST(CASE
                                  WHEN "t19"."__ts_base_0" IS NULL OR "t19"."n_176" - 1 < 0
                                  THEN NULL
                                  ELSE "t19"."n_176" - 1
                                END AS DOUBLE) / CAST(CAST(CEIL(
                                  (
                                    CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                                      CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                                    )) AS DOUBLE)
                                  )
                                ) AS BIGINT) AS DOUBLE)
                              )
                            END
                          ) AS BIGINT) * CAST(CEIL(
                            (
                              CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                                CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                              )) AS DOUBLE)
                            )
                          ) AS BIGINT) AS "pos_189",
                          CASE
                            WHEN CASE
                              WHEN "t19"."__ts_base_0" IS NULL OR "t19"."n_176" - 1 < 0
                              THEN NULL
                              ELSE "t19"."n_176" - 1
                            END = 0
                            THEN (
                              CAST("t19"."__ts_base_0" AS DOUBLE) / CAST(CAST(1.0 AS DECIMAL(2, 1)) - (
                                CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                              ) AS DOUBLE)
                            )
                            ELSE "t19"."__ts_base_0"
                          END * POWER(
                            (
                              CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                            ),
                            0 - (
                              CASE
                                WHEN "t19"."__ts_base_0" IS NULL OR "t19"."n_176" - 1 < 0
                                THEN NULL
                                ELSE "t19"."n_176" - 1
                              END - CAST(FLOOR(
                                CASE
                                  WHEN CAST(CEIL(
                                    (
                                      CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                                        CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                                      )) AS DOUBLE)
                                    )
                                  ) AS BIGINT) = 0
                                  THEN CAST(CHR(  31) || (
                                    '\x1cLG#1'
                                  ) || CHR(  31) AS DOUBLE)
                                  ELSE (
                                    CAST(CASE
                                      WHEN "t19"."__ts_base_0" IS NULL OR "t19"."n_176" - 1 < 0
                                      THEN NULL
                                      ELSE "t19"."n_176" - 1
                                    END AS DOUBLE) / CAST(CAST(CEIL(
                                      (
                                        CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                                          CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                                        )) AS DOUBLE)
                                      )
                                    ) AS BIGINT) AS DOUBLE)
                                  )
                                END
                              ) AS BIGINT) * CAST(CEIL(
                                (
                                  CAST(CAST(-60.0 AS DECIMAL(3, 1)) * LN(CAST(2.0 AS DECIMAL(2, 1))) AS DOUBLE) / CAST(LN((
                                    CAST(25 AS DOUBLE) / CAST(27 AS DOUBLE)
                                  )) AS DOUBLE)
                                )
                              ) AS BIGINT)
                            )
                          ) AS "u_188"
                        FROM (
                          SELECT
                            "t17"."__ts_line" AS "__ts_line",
                            "t17"."__ts_at" AS "__ts_at",
                            "t17"."__ts_base_0" AS "__ts_base_0",
                            COUNT("t17"."__ts_base_0") OVER (
                              PARTITION BY "t17"."__ts_line"
                              ORDER BY "t17"."__ts_at"
                              ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                            ) AS "n_176"
                          FROM "__let0" AS "t17"
                        ) AS "t19"
                      ) AS "t20"
                    ) AS "t21"
                  ) AS "t22"
                ) AS "t23"
              ) AS "t29"
            ) AS "t30"
          ) AS "t31"
        ) AS "t32"
      ) AS "t33"
    ) AS "t34"
  ) AS "t37"
    ON "t16"."__ts_p0" = "t37"."__ts_jp_4"
  WHERE
    CASE
      WHEN NOT "t16"."mx_218" IS NULL
      AND NOT "t37"."my_219" IS NULL
      AND "t16"."mx_218" > 1
      AND "t37"."my_219" > 1
      THEN CAST(CHR(  31) || '2181:6' || CHR(  30) || (
        'two lines meet where both have several rows on one date, and no pairing of them is right: name each line\'s instrument (BY, or a subscript such as close[\'AAA\']), or add SAMPLE BY 1d and say how a date\'s rows are taken, such as last(close) (R6; the time model\'s D1)'
      ) || CHR(  31) AS BOOLEAN)
      ELSE TRUE
    END
) AS "t38"
WHERE
  NOT CASE
    WHEN "t38"."__ts_macd_1" IS NULL OR "t38"."__ts_macd_2" IS NULL
    THEN NULL
    ELSE "t38"."__ts_macd_1" - "t38"."__ts_macd_2"
  END IS NULL
ORDER BY
  "t38"."o_217"
