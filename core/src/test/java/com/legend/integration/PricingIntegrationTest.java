// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.integration;

import com.legend.testbackend.TestBackend;
import com.legend.testing.Lean;
import com.legend.testing.Runfile;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end 3-lane execution test for {@code projects/pricing}:
 * <ul>
 *   <li>Reads {@code //projects:pricing_files} strictly from Bazel runfiles (zero home-dir fallback).</li>
 *   <li>Seeds all 5 tables through {@code testDataSetupCSV} ({@code Establish.DECLARED_SETUP}).</li>
 *   <li>Verifies exact knot DFs, off-knot closed-form interpolation across {@code LOG_LINEAR_DF},
 *       {@code LINEAR_ZERO}, and {@code LINEAR_DF}, after-last-knot extrapolation, and duplicate target
 *       deduplication (never returning {@code DF^2}).</li>
 *   <li>Verifies par swaps repriced to 0 through Pure, exact real-date dual-curve swap NPVs, past
 *       cashflow exclusion, and multi-model / multi-CSA evaluation over shared scenarios.</li>
 *   <li>Verifies every named {@code fail('CODE')} refusal after a positive baseline, plus measured
 *       SQL byte-size pins and FROM-clause scan ceilings per database (DuckDB, H2, SQLite).</li>
 * </ul>
 */
public class PricingIntegrationTest extends AbstractDatabaseTest {

    private static final LocalDate VAL_DATE = LocalDate.of(2026, 1, 2);
    private static final Map<String, String> TABLE_HEADERS = initHeaders();

    private static Map<String, String> initHeaders() {
        Map<String, String> m = new LinkedHashMap<>();
        m.put("PR_SCENARIO", "SCENARIO_ID,VALUATION_DATE,VALUATION_TS,MARKET_ID");
        m.put("PR_CURVE_KNOT", "MODEL_ID,MARKET_ID,CURVE_ID,KNOT_IDX,KNOT_DATE,ZERO_RATE,INTERP_METHOD");
        m.put("PR_DISCOUNT_BINDING", "MODEL_ID,CCY,CSA,DISCOUNT_CURVE_ID");
        m.put("PR_INDEX_BINDING", "MODEL_ID,RATE_INDEX,PROJ_CURVE_ID");
        m.put("PR_CASHFLOW",
                "TRADE_ID,LEG_ID,CF_IDX,CCY,CSA,COUPON_TYPE,RATE_INDEX,"
                        + "ACCRUAL_START_DATE,ACCRUAL_END_DATE,FIXING_DATE,OBS_START_DATE,OBS_END_DATE,PAY_DATE,"
                        + "DCF,OBS_DCF,NOTIONAL,FIXED_RATE,SPREAD,PAY_RECEIVE");
        return m;
    }

    private static String loadBasePure() throws Exception {
        StringBuilder sb = new StringBuilder();
        List<Path> files = Runfile.envList("PRICING_PROJECT_FILES").stream()
                .sorted(Comparator.comparing(p -> p.getFileName().toString()))
                .toList();
        if (files.isEmpty()) {
            throw new IllegalStateException("PRICING_PROJECT_FILES must be provided by Bazel runfiles");
        }
        for (Path p : files) {
            sb.append(Files.readString(p)).append('\n');
        }
        return sb.toString();
    }

    private static String loadProjectPure(TestBackend backend) throws Exception {
        return loadBasePure() + """
                ###Connection
                RelationalDatabaseConnection pricing::TestConn
                {
                   %s
                }
                ###Runtime
                Runtime pricing::TestRuntime
                {
                   mappings: [ pricing::Mapping ];
                   connections: [ pricing::Store: [ environment: pricing::TestConn ] ];
                }
                """.formatted(backend.connectionBody());
    }

    private static String csvBlocks(Map<String, String> tableRows) {
        List<String> blocks = new ArrayList<>();
        for (var entry : TABLE_HEADERS.entrySet()) {
            String rows = tableRows.getOrDefault(entry.getKey(), "").strip();
            String block = "default\n" + entry.getKey() + "\n" + entry.getValue()
                    + (rows.isEmpty() ? "\n" : "\n" + rows + "\n");
            blocks.add(block);
        }
        return String.join("-\n", blocks);
    }

    private static Lean.Result runSeeded(String basePure, TestBackend backend, Map<String, String> tableRows,
            String query) throws Exception {
        String escaped = csvBlocks(tableRows).replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n");
        String fullModel = basePure + """
                ###Connection
                RelationalDatabaseConnection pricing::TestConn
                {
                   store: pricing::Store;
                   type: %s;
                   specification: LocalH2
                   {
                      testDataSetupCSV: '%s';
                   };
                   auth: DefaultH2;
                }
                ###Runtime
                Runtime pricing::TestRuntime
                {
                   mappings: [ pricing::Mapping ];
                   connections: [ pricing::Store: [ environment: pricing::TestConn ] ];
                }
                """.formatted(backend.type(), escaped);
        try (Connection conn = backend.open()) {
            return Lean.run(fullModel, query, "pricing::TestRuntime", conn);
        }
    }

    @Test
    void testExactCurvesAntiDuplicationParSwapsMultiModelSharedScenariosAndCsa() throws Exception {
        TestBackend backend = backend();
        String basePure = loadBasePure();
        String fullModel = loadProjectPure(backend);

        assertTrue(com.legend.Compiler.compileErrors(fullModel).isEmpty(),
                () -> "projects/pricing must have zero compileErrors: " + com.legend.Compiler.compileErrors(fullModel));

        var ctx = com.legend.Compiler.compileModel(fullModel);
        String cfSql = com.legend.Compiler.query(ctx, "|pricing::cashflowPvs()")
                .executionPlan("pricing::TestRuntime").answerSql().statement();
        // Measured 2026-12-01 across the three database lanes (DuckDB / SQLite / H2): 24,202 B / 26,109 B / 29,845 B;
        // PR_CASHFLOW=4, PR_CURVE_KNOT=4, PR_SCENARIO=4. Down from 49,000 B and 4/7/7 on 2026-11-30 (a shrink): the
        // flows' discount factors are one set of lookup rows, each distinct date interpolated once.
        // 2026-12-04, one pin per database; it was 31,000 B for all three. DuckDB down to 26,000, SQLite
        // down to 28,500, H2 UP to 31,500: its statement measured 31,006 B on the H2 lane that day, six over, after the
        // discountFactorFacts change of 2026-12-03 (29,845 B before it): the lane was red and the pin had not been moved.
        // Each pin is its database's measured size (2026-12-04), rounded up.
        assertSizePin(cfSql, backend, Map.of("DuckDB", 26_000, "SQLite", 28_500, "H2", 31_500));
        // 2026-12-03, pricing::discountFactorFacts: how many times the statement reads each table, a ceiling per
        // database at the measured count. A scan is the table's name directly after FROM or JOIN: a refusal's text that
        // names the table, or a column qualified by it, is not one (the earlier pins counted the name anywhere). The
        // lookup reads curves by MARKET_ID, so the statement reads PR_SCENARIO once less (5 to 4).
        assertScanCeiling(cfSql, backend, "PR_CASHFLOW", Map.of("DuckDB", 3, "SQLite", 3, "H2", 3));
        assertScanCeiling(cfSql, backend, "PR_CURVE_KNOT", Map.of("DuckDB", 4, "SQLite", 4, "H2", 4));
        assertScanCeiling(cfSql, backend, "PR_SCENARIO", Map.of("DuckDB", 4, "SQLite", 4, "H2", 4));
        assertEquals(2, fromClauseScans("select a.PR_T from s.PR_T a join \"PR_T\" b on a.x = b.PR_T where 'PR_T' = PR_T.y", "PR_T"),
                "a scan is the name after FROM or JOIN, never a column, a literal or a qualifier");

        // Two shared scenarios: BASE and UP_10BP
        String scenCsv = """
                BASE,2026-01-02,2026-01-02 00:00:00,BASE
                UP_10BP,2026-01-02,2026-01-02 00:00:00,UP_10BP""";

        // Knot dates: 6M (2026-07-03, t=182/365), 1Y (2027-01-02, t=1.0), 2Y (2028-01-02, t=2.0)
        LocalDate[] knotDates = {
                LocalDate.of(2026, 7, 3),
                LocalDate.of(2027, 1, 2),
                LocalDate.of(2028, 1, 2)
        };
        double[] usdOisBase = {0.040, 0.045, 0.050};
        double[] usdOisUp = {0.041, 0.046, 0.051};
        double[] usdEurCsaBase = {0.036, 0.041, 0.046};
        double[] usdEurCsaUp = {0.037, 0.042, 0.047};
        double[] usd3mBase = {0.043, 0.048, 0.053};
        double[] usd3mUp = {0.044, 0.049, 0.054};

        StringBuilder knots = new StringBuilder();
        StringBuilder dBind = new StringBuilder();
        StringBuilder iBind = new StringBuilder();
        for (String[] m : new String[][]{
                {"M_LOGLIN", "LOG_LINEAR_DF"},
                {"M_LINZERO", "LINEAR_ZERO"},
                {"M_LINDF", "LINEAR_DF"}
        }) {
            String mid = m[0];
            String method = m[1];
            appendCurve(knots, mid, "BASE", "USD_OIS", method, knotDates, usdOisBase);
            appendCurve(knots, mid, "UP_10BP", "USD_OIS", method, knotDates, usdOisUp);
            appendCurve(knots, mid, "BASE", "USD_DISC_EUR", method, knotDates, usdEurCsaBase);
            appendCurve(knots, mid, "UP_10BP", "USD_DISC_EUR", method, knotDates, usdEurCsaUp);
            appendCurve(knots, mid, "BASE", "USD_3M", method, knotDates, usd3mBase);
            appendCurve(knots, mid, "UP_10BP", "USD_3M", method, knotDates, usd3mUp);
            dBind.append(mid).append(",USD,USD,USD_OIS\n");
            dBind.append(mid).append(",USD,EUR,USD_DISC_EUR\n");
            iBind.append(mid).append(",USD-TERM-3M,USD_3M\n");
        }

        // Exact 1Y annual swap (par rate computed analytically per model on BASE) + dual-curve real-date swap + past coupon
        // Swap T_REAL: 2026-01-02 -> 2027-01-04 (ACT/360 fixed + 3M-like term index with obs lag & 25bp spread) + past settled coupon on 2025-12-31
        LocalDate d0 = LocalDate.of(2026, 1, 2);
        LocalDate d1 = LocalDate.of(2026, 7, 3);
        LocalDate d2 = LocalDate.of(2027, 1, 2);
        double dcf1 = 182.0 / 360.0;
        double dcf2 = 183.0 / 360.0;
        double obsDcf1 = 182.0 / 360.0;
        double obsDcf2 = 183.0 / 360.0;

        // Par fixed rate for 1Y semi-annual swap under M_LOGLIN BASE (USD/USD discount, USD_3M projection, 0 spread)
        double pPay1 = refDf(VAL_DATE, knotDates, usdOisBase, "LOG_LINEAR_DF", d1);
        double pPay2 = refDf(VAL_DATE, knotDates, usdOisBase, "LOG_LINEAR_DF", d2);
        double pProj0 = 1.0;
        double pProj1 = refDf(VAL_DATE, knotDates, usd3mBase, "LOG_LINEAR_DF", d1);
        double pProj2 = refDf(VAL_DATE, knotDates, usd3mBase, "LOG_LINEAR_DF", d2);
        double floatLegLogLin = 1_000_000.0 * (((pProj0 / pProj1 - 1.0) / obsDcf1) * dcf1 * pPay1
                + ((pProj1 / pProj2 - 1.0) / obsDcf2) * dcf2 * pPay2);
        double annuityLogLin = 1_000_000.0 * (dcf1 * pPay1 + dcf2 * pPay2);
        double parRateLogLin = floatLegLogLin / annuityLogLin;

        String cfsCsv = String.format(Locale.ROOT, """
                SWAP_PAR_LOGLIN,FIXED,0,USD,USD,FIXED,,2026-01-02,2026-07-03,,,,2026-07-03,%.16f,,1000000.0,%.16f,0.0,-1.0
                SWAP_PAR_LOGLIN,FIXED,1,USD,USD,FIXED,,2026-07-03,2027-01-02,,,,2027-01-02,%.16f,,1000000.0,%.16f,0.0,-1.0
                SWAP_PAR_LOGLIN,FLOAT,0,USD,USD,TERM_INDEX,USD-TERM-3M,2026-01-02,2026-07-03,2026-01-05,2026-01-02,2026-07-03,2026-07-03,%.16f,%.16f,1000000.0,0.0,0.0,1.0
                SWAP_PAR_LOGLIN,FLOAT,1,USD,USD,TERM_INDEX,USD-TERM-3M,2026-07-03,2027-01-02,2026-07-01,2026-07-03,2027-01-02,2027-01-02,%.16f,%.16f,1000000.0,0.0,0.0,1.0
                SWAP_DUAL_USD,FIXED,0,USD,USD,FIXED,,2025-10-02,2025-12-31,,,,2025-12-31,0.25,,1000000.0,0.99,0.0,-1.0
                SWAP_DUAL_USD,FIXED,1,USD,USD,FIXED,,2026-01-02,2026-10-02,,,,2026-10-02,0.75,,1000000.0,0.042,0.0,-1.0
                SWAP_DUAL_USD,FLOAT,0,USD,USD,TERM_INDEX,USD-TERM-3M,2026-01-02,2026-10-02,2026-01-05,2026-01-02,2026-10-02,2026-10-02,0.75,0.75,1000000.0,0.0,0.0025,1.0
                SWAP_DUAL_EURCSA,FIXED,0,USD,EUR,FIXED,,2026-01-02,2026-10-02,,,,2026-10-02,0.75,,1000000.0,0.042,0.0,-1.0
                SWAP_DUAL_EURCSA,FLOAT,0,USD,EUR,TERM_INDEX,USD-TERM-3M,2026-01-02,2026-10-02,2026-01-05,2026-01-02,2026-10-02,2026-10-02,0.75,0.75,1000000.0,0.0,0.0025,1.0
                """, dcf1, parRateLogLin, dcf2, parRateLogLin, dcf1, obsDcf1, dcf2, obsDcf2);

        Map<String, String> seeded = Map.of(
                "PR_SCENARIO", scenCsv,
                "PR_CURVE_KNOT", knots.toString(),
                "PR_DISCOUNT_BINDING", dBind.toString(),
                "PR_INDEX_BINDING", iBind.toString(),
                "PR_CASHFLOW", cfsCsv);

        // 1) Exact knot DFs, off-knot interpolation (9M = 2026-10-02), and after-last-knot extrapolation (3Y = 2029-01-02)
        //    AND duplicate target deduplication check (passing 2026-10-02 twice must yield DF, NOT DF^2).
        String dfTargetsQuery = """
                |#TDS{modelId, scenarioId, curveId, dStr
                M_LOGLIN, BASE, USD_OIS, 2026-07-03
                M_LOGLIN, BASE, USD_OIS, 2026-10-02
                M_LOGLIN, BASE, USD_OIS, 2026-10-02
                M_LOGLIN, BASE, USD_OIS, 2029-01-02
                M_LINZERO, BASE, USD_OIS, 2026-10-02
                M_LINDF, BASE, USD_OIS, 2026-10-02
                }#
                  ->project(~[modelId: r | $r.modelId, scenarioId: r | $r.scenarioId, curveId: r | $r.curveId, d: r | $r.dStr->parseDate()->cast(@StrictDate)])
                  ->pricing::curveDiscountFactors()
                  ->sort([~modelId->ascending(), ~d->ascending()])
                """;
        var dfRows = runSeeded(basePure, backend, seeded, dfTargetsQuery).rows();
        assertEquals(6, dfRows.size());
        // M_LINDF 9M
        assertEquals(refDf(VAL_DATE, knotDates, usdOisBase, "LINEAR_DF", LocalDate.of(2026, 10, 2)),
                ((Number) dfRows.get(0).get(4)).doubleValue(), 1e-13, "LINEAR_DF 9M off-knot");
        // M_LINZERO 9M
        assertEquals(refDf(VAL_DATE, knotDates, usdOisBase, "LINEAR_ZERO", LocalDate.of(2026, 10, 2)),
                ((Number) dfRows.get(1).get(4)).doubleValue(), 1e-13, "LINEAR_ZERO 9M off-knot");
        // M_LOGLIN 6M exact knot
        assertEquals(Math.exp(-0.040 * (182.0 / 365.0)),
                ((Number) dfRows.get(2).get(4)).doubleValue(), 1e-14, "LOG_LINEAR_DF exact knot");
        // M_LOGLIN 9M duplicated twice -> both rows equal exact DF (not DF^2!)
        double expected9mLogLin = refDf(VAL_DATE, knotDates, usdOisBase, "LOG_LINEAR_DF", LocalDate.of(2026, 10, 2));
        assertEquals(expected9mLogLin, ((Number) dfRows.get(3).get(4)).doubleValue(), 1e-13, "Duplicate target row 1");
        assertEquals(expected9mLogLin, ((Number) dfRows.get(4).get(4)).doubleValue(), 1e-13, "Duplicate target row 2 (not DF^2)");
        // M_LOGLIN 3Y after-last-knot flat zero extrapolation (1096 / 365 days at r=0.050)
        assertEquals(refDf(VAL_DATE, knotDates, usdOisBase, "LOG_LINEAR_DF", LocalDate.of(2029, 1, 2)),
                ((Number) dfRows.get(5).get(4)).doubleValue(), 1e-13, "3Y after-last-knot extrapolation");

        // 2) Full portfolio cashflowPvs() across 3 models x 2 shared scenarios x 3 trades
        var pvRows = runSeeded(basePure, backend, seeded,
                "pricing::cashflowPvs()->sort([~modelId->ascending(), ~scenarioId->ascending(), ~tradeId->ascending()])")
                .rows();
        assertEquals(18, pvRows.size(), "3 models x 2 scenarios x 3 trades = 18 rows");

        Map<String, Double> pvMap = new LinkedHashMap<>();
        for (var r : pvRows) {
            String key = r.get(0) + "|" + r.get(1) + "|" + r.get(2) + "|" + r.get(3) + "|" + r.get(4);
            pvMap.put(key, ((Number) r.get(5)).doubleValue());
        }

        // Par swap reprices to 0 under M_LOGLIN BASE
        assertEquals(0.0, pvMap.get("M_LOGLIN|BASE|SWAP_PAR_LOGLIN|USD|USD"), 1e-9, "Par swap repriced to 0");

        // Exact closed-form check for SWAP_DUAL_USD (past 2025-12-31 coupon excluded!) and SWAP_DUAL_EURCSA across all 3 models & both scenarios
        LocalDate pay9m = LocalDate.of(2026, 10, 2);
        for (String[] m : new String[][]{
                {"M_LOGLIN", "LOG_LINEAR_DF"},
                {"M_LINZERO", "LINEAR_ZERO"},
                {"M_LINDF", "LINEAR_DF"}
        }) {
            String mid = m[0];
            String method = m[1];
            for (String scen : List.of("BASE", "UP_10BP")) {
                double[] ois = scen.equals("BASE") ? usdOisBase : usdOisUp;
                double[] eurCsa = scen.equals("BASE") ? usdEurCsaBase : usdEurCsaUp;
                double[] proj = scen.equals("BASE") ? usd3mBase : usd3mUp;

                double pDiscUsd = refDf(VAL_DATE, knotDates, ois, method, pay9m);
                double pDiscEur = refDf(VAL_DATE, knotDates, eurCsa, method, pay9m);
                double pProj9m = refDf(VAL_DATE, knotDates, proj, method, pay9m);
                double fwd9m = (1.0 / pProj9m - 1.0) / 0.75;
                double couponDiff = 1_000_000.0 * ((fwd9m + 0.0025) - 0.042) * 0.75;

                assertEquals(couponDiff * pDiscUsd,
                        pvMap.get(mid + "|" + scen + "|SWAP_DUAL_USD|USD|USD"), 1e-8,
                        mid + " " + scen + " USD/USD");
                assertEquals(couponDiff * pDiscEur,
                        pvMap.get(mid + "|" + scen + "|SWAP_DUAL_EURCSA|USD|EUR"), 1e-8,
                        mid + " " + scen + " USD/EUR CSA");
            }
        }

        // Verify different curve models on the SAME scenario produce distinct NPVs (M_LOGLIN != M_LINDF)
        assertTrue(Math.abs(pvMap.get("M_LOGLIN|BASE|SWAP_DUAL_USD|USD|USD")
                - pvMap.get("M_LINDF|BASE|SWAP_DUAL_USD|USD|USD")) > 1e-3,
                "Challenger models over shared scenario must yield distinct NPVs");
    }

    @Test
    void testNamedRefusalsWithPositiveBaselineAcrossAllLanes() throws Exception {
        TestBackend backend = backend();
        String basePure = loadBasePure();

        String okScen = "BASE,2026-01-02,2026-01-02 00:00:00,BASE\n";
        String okKnots = """
                M1,BASE,USD_OIS,0,2026-07-03,0.040,LOG_LINEAR_DF
                M1,BASE,USD_OIS,1,2027-01-02,0.045,LOG_LINEAR_DF""";
        String okDBind = "M1,USD,USD,USD_OIS\n";
        String okIBind = "M1,USD-TERM-3M,USD_OIS\n";
        String okCf = "T1,FIXED,0,USD,USD,FIXED,,2026-01-02,2027-01-02,,,,2027-01-02,1.0,,1000000.0,0.04,0.0,-1.0\n";

        Map<String, String> okSeed = Map.of(
                "PR_SCENARIO", okScen,
                "PR_CURVE_KNOT", okKnots,
                "PR_DISCOUNT_BINDING", okDBind,
                "PR_INDEX_BINDING", okIBind,
                "PR_CASHFLOW", okCf);

        // Positive baseline
        var okRows = runSeeded(basePure, backend, okSeed, "pricing::cashflowPvs()").rows();
        assertEquals(1, okRows.size());
        assertEquals(-1_000_000.0 * 0.04 * Math.exp(-0.045), ((Number) okRows.get(0).get(5)).doubleValue(), 1e-9);

        // 1) MISSING_SCENARIO (querying BASE via curveDiscountFactors when BASE is absent from PR_SCENARIO)
        Map<String, String> missingScen = new LinkedHashMap<>(okSeed);
        missingScen.put("PR_SCENARIO", "OTHER,2026-01-02,2026-01-02 00:00:00,OTHER\n");
        assertRefused(() -> runSeeded(basePure, backend, missingScen,
                "|#TDS{modelId, scenarioId, curveId, dStr\nM1, BASE, USD_OIS, 2027-01-02\n}#->project(~[modelId: r | $r.modelId, scenarioId: r | $r.scenarioId, curveId: r | $r.curveId, d: r | $r.dStr->parseDate()->cast(@StrictDate)])->pricing::curveDiscountFactors()"),
                "MISSING_SCENARIO");

        // 2) MISSING_CURVE_KNOTS (scenario exists in PR_SCENARIO, knots absent for UP_10BP)
        Map<String, String> missingKnots = new LinkedHashMap<>(okSeed);
        missingKnots.put("PR_SCENARIO", "BASE,2026-01-02,2026-01-02 00:00:00,BASE\nUP_10BP,2026-01-02,2026-01-02 00:00:00,UP_10BP\n");
        assertRefused(() -> runSeeded(basePure, backend, missingKnots, "pricing::cashflowPvs()"),
                "MISSING_CURVE_KNOTS: model M1, scenario UP_10BP, curve USD_OIS, for T1/FIXED/0");

        // 2b) the lookup itself never fails: asked a good key, an unknown scenario and an unknown curve in one call,
        // it answers all three, each with its discount factor or its named refusal as data
        var facts = runSeeded(basePure, backend, okSeed, """
                |#TDS{modelId, scenarioId, curveId, dStr
                M1, BASE, USD_OIS, 2027-01-02
                M1, NOWHERE, USD_OIS, 2027-01-02
                M1, BASE, NO_CURVE, 2027-01-02
                }#->project(~[modelId: r | $r.modelId, scenarioId: r | $r.scenarioId, curveId: r | $r.curveId, d: r | $r.dStr->parseDate()->cast(@StrictDate)])
                ->pricing::discountFactorFacts()""").rows();
        assertEquals(3, facts.size());
        Map<String, List<Object>> factsByKey = new LinkedHashMap<>();
        for (var row : facts) {
            factsByKey.put(row.get(1) + "/" + row.get(2), row);
        }
        assertEquals(Math.exp(-0.045), ((Number) factsByKey.get("BASE/USD_OIS").get(4)).doubleValue(), 1e-12);
        assertEquals(null, factsByKey.get("BASE/USD_OIS").get(5));
        assertEquals(null, factsByKey.get("NOWHERE/USD_OIS").get(4));
        assertEquals("MISSING_SCENARIO: scenario NOWHERE", factsByKey.get("NOWHERE/USD_OIS").get(5));
        assertEquals(null, factsByKey.get("BASE/NO_CURVE").get(4));
        assertEquals("MISSING_CURVE_KNOTS: model M1, scenario BASE, curve NO_CURVE", factsByKey.get("BASE/NO_CURVE").get(5));

        // 3) CURVE_KNOT_INVALID: knotDate <= valuationDate, duplicate knotDate, mixed interpMethod
        Map<String, String> pastKnot = new LinkedHashMap<>(okSeed);
        pastKnot.put("PR_CURVE_KNOT", "M1,BASE,USD_OIS,0,2026-01-02,0.040,LOG_LINEAR_DF\n");
        assertRefused(() -> runSeeded(basePure, backend, pastKnot, "pricing::cashflowPvs()"), "CURVE_KNOT_INVALID");

        Map<String, String> dupKnotDate = new LinkedHashMap<>(okSeed);
        dupKnotDate.put("PR_CURVE_KNOT", """
                M1,BASE,USD_OIS,0,2026-07-03,0.040,LOG_LINEAR_DF
                M1,BASE,USD_OIS,1,2026-07-03,0.045,LOG_LINEAR_DF""");
        assertRefused(() -> runSeeded(basePure, backend, dupKnotDate, "pricing::cashflowPvs()"), "CURVE_KNOT_INVALID");

        Map<String, String> mixedMethod = new LinkedHashMap<>(okSeed);
        mixedMethod.put("PR_CURVE_KNOT", """
                M1,BASE,USD_OIS,0,2026-07-03,0.040,LOG_LINEAR_DF
                M1,BASE,USD_OIS,1,2027-01-02,0.045,LINEAR_ZERO""");
        assertRefused(() -> runSeeded(basePure, backend, mixedMethod, "pricing::cashflowPvs()"), "CURVE_KNOT_INVALID");

        // 4) MISSING_DISCOUNT_BINDING (wrong currency binding, empty bindings with knots, empty bindings & knots, second model without binding)
        Map<String, String> missingDBind = new LinkedHashMap<>(okSeed);
        missingDBind.put("PR_DISCOUNT_BINDING", "M1,EUR,EUR,EUR_OIS\n");
        assertRefused(() -> runSeeded(basePure, backend, missingDBind, "pricing::cashflowPvs()"),
                "MISSING_DISCOUNT_BINDING");

        Map<String, String> emptyDBindWithKnots = new LinkedHashMap<>(okSeed);
        emptyDBindWithKnots.put("PR_DISCOUNT_BINDING", "");
        assertRefused(() -> runSeeded(basePure, backend, emptyDBindWithKnots, "pricing::cashflowPvs()"),
                "MISSING_DISCOUNT_BINDING");

        Map<String, String> emptyDBindNoKnots = new LinkedHashMap<>(okSeed);
        emptyDBindNoKnots.put("PR_DISCOUNT_BINDING", "");
        emptyDBindNoKnots.put("PR_CURVE_KNOT", "");
        emptyDBindNoKnots.put("PR_INDEX_BINDING", "");
        assertRefused(() -> runSeeded(basePure, backend, emptyDBindNoKnots, "pricing::cashflowPvs()"),
                "MISSING_DISCOUNT_BINDING");

        Map<String, String> secondModelNoDBind = new LinkedHashMap<>(okSeed);
        secondModelNoDBind.put("PR_CURVE_KNOT", okKnots + "\nM2,BASE,USD_OIS,0,2026-07-03,0.042,LOG_LINEAR_DF\n");
        assertRefused(() -> runSeeded(basePure, backend, secondModelNoDBind, "pricing::cashflowPvs()"),
                "MISSING_DISCOUNT_BINDING");

        // 5) MISSING_INDEX_BINDING
        Map<String, String> missingIBind = new LinkedHashMap<>(okSeed);
        missingIBind.put("PR_CASHFLOW",
                "T1,FLOAT,0,USD,USD,TERM_INDEX,USD-TERM-3M,2026-01-02,2027-01-02,2026-01-05,2026-01-02,2027-01-02,2027-01-02,1.0,1.0,1000000.0,0.0,0.0,1.0\n");
        missingIBind.put("PR_INDEX_BINDING", "");
        assertRefused(() -> runSeeded(basePure, backend, missingIBind, "pricing::cashflowPvs()"),
                "MISSING_INDEX_BINDING");

        // 6) MISSING_FIXING (seasoned TERM_INDEX with fixingDate <= valuationDate)
        Map<String, String> seasonedFloat = new LinkedHashMap<>(okSeed);
        seasonedFloat.put("PR_CASHFLOW",
                "T1,FLOAT,0,USD,USD,TERM_INDEX,USD-TERM-3M,2025-10-02,2026-04-02,2025-10-01,2025-10-02,2026-04-02,2026-04-02,0.5,0.5,1000000.0,0.0,0.0,1.0\n");
        assertRefused(() -> runSeeded(basePure, backend, seasonedFloat, "pricing::cashflowPvs()"), "MISSING_FIXING");

        // 6b) INVALID_CASHFLOW (unseasoned TERM_INDEX whose observation period started before valuationDate)
        Map<String, String> pastStartUnseasonedFloat = new LinkedHashMap<>(okSeed);
        pastStartUnseasonedFloat.put("PR_CASHFLOW",
                "T1,FLOAT,0,USD,USD,TERM_INDEX,USD-TERM-3M,2025-12-01,2026-03-01,2026-01-10,2025-12-01,2026-03-01,2026-03-01,0.25,0.25,1000000.0,0.0,0.0,1.0\n");
        assertRefused(() -> runSeeded(basePure, backend, pastStartUnseasonedFloat, "pricing::cashflowPvs()"),
                "INVALID_CASHFLOW");

        // 7) INVALID_CASHFLOW (non-positive dcf)
        Map<String, String> badCf = new LinkedHashMap<>(okSeed);
        badCf.put("PR_CASHFLOW", "T1,FIXED,0,USD,USD,FIXED,,2026-01-02,2027-01-02,,,,2027-01-02,0.0,,1000000.0,0.04,0.0,-1.0\n");
        assertRefused(() -> runSeeded(basePure, backend, badCf, "pricing::cashflowPvs()"), "INVALID_CASHFLOW");

        // 8) Unknown enum codes (INTERP_METHOD / COUPON_TYPE) refused by EnumerationMapping
        Map<String, String> badInterp = new LinkedHashMap<>(okSeed);
        badInterp.put("PR_CURVE_KNOT", "M1,BASE,USD_OIS,0,2026-07-03,0.040,LOGLINEAR\n");
        assertThrows(Exception.class, () -> runSeeded(basePure, backend, badInterp, "pricing::cashflowPvs()"),
                "Unknown INTERP_METHOD must fail");

        Map<String, String> badCoupon = new LinkedHashMap<>(okSeed);
        badCoupon.put("PR_CASHFLOW", "T1,FIXED,0,USD,USD,UNKNOWN_CPN,,2026-01-02,2027-01-02,,,,2027-01-02,1.0,,1000000.0,0.04,0.0,-1.0\n");
        assertThrows(Exception.class, () -> runSeeded(basePure, backend, badCoupon, "pricing::cashflowPvs()"),
                "Unknown COUPON_TYPE must fail");

        // 9) INVALID_CASHFLOW for payReceive != +/-1 (0.0 and 2.0)
        for (String badPayRec : List.of("0.0", "2.0")) {
            Map<String, String> badPr = new LinkedHashMap<>(okSeed);
            badPr.put("PR_CASHFLOW",
                    "T1,FIXED,0,USD,USD,FIXED,,2026-01-02,2027-01-02,,,,2027-01-02,1.0,,1000000.0,0.04,0.0," + badPayRec + "\n");
            assertRefused(() -> runSeeded(basePure, backend, badPr, "pricing::cashflowPvs()"), "INVALID_CASHFLOW");
        }

        // 10) Duplicate PK rows refused across all PR_* tables (DDL PK violation on SQL tables or DUPLICATE_KEY / CURVE_KNOT_INVALID in Pure)
        Map<String, String> dupCf = new LinkedHashMap<>(okSeed);
        dupCf.put("PR_CASHFLOW", okCf + okCf);
        assertDuplicatePkRefused(() -> runSeeded(basePure, backend, dupCf, "pricing::cashflowPvs()"));

        Map<String, String> dupDBind = new LinkedHashMap<>(okSeed);
        dupDBind.put("PR_DISCOUNT_BINDING", okDBind + "M1,USD,USD,USD_OTHER\n");
        assertDuplicatePkRefused(() -> runSeeded(basePure, backend, dupDBind, "pricing::cashflowPvs()"));

        Map<String, String> dupIBind = new LinkedHashMap<>(okSeed);
        dupIBind.put("PR_CASHFLOW",
                "T1,FLOAT,0,USD,USD,TERM_INDEX,USD-TERM-3M,2026-01-02,2027-01-02,2026-01-05,2026-01-02,2027-01-02,2027-01-02,1.0,1.0,1000000.0,0.0,0.0,1.0\n");
        dupIBind.put("PR_INDEX_BINDING", okIBind + "M1,USD-TERM-3M,USD_OIS\n");
        assertDuplicatePkRefused(() -> runSeeded(basePure, backend, dupIBind, "pricing::cashflowPvs()"));

        Map<String, String> dupScen = new LinkedHashMap<>(okSeed);
        dupScen.put("PR_SCENARIO", okScen + okScen);
        assertDuplicatePkRefused(() -> runSeeded(basePure, backend, dupScen, "pricing::cashflowPvs()"));

        Map<String, String> dupKnotIdx = new LinkedHashMap<>(okSeed);
        dupKnotIdx.put("PR_CURVE_KNOT", """
                M1,BASE,USD_OIS,0,2026-07-03,0.040,LOG_LINEAR_DF
                M1,BASE,USD_OIS,0,2027-01-02,0.045,LOG_LINEAR_DF""");
        assertDuplicatePkRefused(() -> runSeeded(basePure, backend, dupKnotIdx, "pricing::cashflowPvs()"));

        // 11) Hand-computed fixed + floating swap on a flat 5% continuous zero curve (exact exp(-0.05 * days/365))
        Map<String, String> handSeed = new LinkedHashMap<>();
        handSeed.put("PR_SCENARIO", "BASE,2026-01-02,2026-01-02 00:00:00,BASE\n");
        handSeed.put("PR_CURVE_KNOT", """
                M1,BASE,USD_OIS,0,2026-07-03,0.05,LOG_LINEAR_DF
                M1,BASE,USD_OIS,1,2027-01-02,0.05,LOG_LINEAR_DF""");
        handSeed.put("PR_DISCOUNT_BINDING", okDBind);
        handSeed.put("PR_INDEX_BINDING", okIBind);
        handSeed.put("PR_CASHFLOW", """
                HAND_SWAP,FIXED,0,USD,USD,FIXED,,2026-01-02,2027-01-02,,,,2027-01-02,1.0,,1000000.0,0.045,0.0,-1.0
                HAND_SWAP,FLOAT,0,USD,USD,TERM_INDEX,USD-TERM-3M,2026-01-02,2027-01-02,2026-01-05,2026-01-02,2027-01-02,2027-01-02,1.0,1.0,1000000.0,0.0,0.002,1.0
                """);
        var handRows = runSeeded(basePure, backend, handSeed, "pricing::cashflowPvs()").rows();
        assertEquals(1, handRows.size());
        double p1y = Math.exp(-0.05 * 365.0 / 365.0);
        double floatRate = (1.0 / p1y - 1.0) + 0.002;
        double expectedHandNpv = 1_000_000.0 * (floatRate - 0.045) * 1.0 * p1y;
        assertEquals(expectedHandNpv, ((Number) handRows.get(0).get(5)).doubleValue(), 1e-8);
    }

    private static void appendCurve(StringBuilder sb, String modelId, String scenId, String curveId,
            String method, LocalDate[] dates, double[] rates) {
        for (int i = 0; i < dates.length; i++) {
            sb.append(String.format(Locale.ROOT, "%s,%s,%s,%d,%s,%.16f,%s\n",
                    modelId, scenId, curveId, i, dates[i], rates[i], method));
        }
    }

    private static double refDf(LocalDate valDate, LocalDate[] dates, double[] rates, String method, LocalDate d) {
        double t = ChronoUnit.DAYS.between(valDate, d) / 365.0;
        if (t <= 0.0) {
            return 1.0;
        }
        double[] ts = new double[dates.length];
        for (int i = 0; i < dates.length; i++) {
            ts[i] = ChronoUnit.DAYS.between(valDate, dates[i]) / 365.0;
        }
        if (t <= ts[0]) {
            return Math.exp(-rates[0] * t);
        }
        if (t >= ts[ts.length - 1]) {
            return Math.exp(-rates[ts.length - 1] * t);
        }
        for (int i = 0; i < ts.length - 1; i++) {
            if (t >= ts[i] && t <= ts[i + 1]) {
                double w = (t - ts[i]) / (ts[i + 1] - ts[i]);
                return switch (method) {
                    case "LOG_LINEAR_DF" -> Math.exp(-(rates[i] * ts[i] + w * (rates[i + 1] * ts[i + 1] - rates[i] * ts[i])));
                    case "LINEAR_DF" -> (1.0 - w) * Math.exp(-rates[i] * ts[i]) + w * Math.exp(-rates[i + 1] * ts[i + 1]);
                    case "LINEAR_ZERO" -> Math.exp(-((1.0 - w) * rates[i] + w * rates[i + 1]) * t);
                    default -> throw new IllegalArgumentException("Unknown method: " + method);
                };
            }
        }
        throw new IllegalStateException();
    }

    private static void assertRefused(org.junit.jupiter.api.function.Executable action, String expectedCode) {
        Exception ex = assertThrows(Exception.class, action);
        String msg = String.valueOf(ex.getMessage());
        assertTrue(msg.contains(expectedCode),
                () -> "Expected refusal containing '" + expectedCode + "', got: " + msg);
    }

    private static void assertDuplicatePkRefused(org.junit.jupiter.api.function.Executable action) {
        Exception ex = assertThrows(Exception.class, action);
        String upper = String.valueOf(ex.getMessage()).toUpperCase(Locale.ROOT);
        assertTrue(upper.contains("PRIMARY KEY") || upper.contains("UNIQUE")
                        || upper.contains("DUPLICATE_KEY") || upper.contains("CURVE_KNOT_INVALID"),
                () -> "Expected duplicate PK refusal, got: " + ex.getMessage());
    }

    /** How many times a statement reads a table: its name directly after FROM or JOIN, schema-qualified or quoted. */
    private static int fromClauseScans(String sql, String table) {
        var m = java.util.regex.Pattern
                .compile("\\b(?:FROM|JOIN)\\s+(?:[\\w\"`]+\\.)*[\"`]?" + java.util.regex.Pattern.quote(table) + "[\"`]?(?![\\w\"`])",
                        java.util.regex.Pattern.CASE_INSENSITIVE)
                .matcher(sql);
        int count = 0;
        while (m.find()) {
            count++;
        }
        return count;
    }

    /** The statement is shorter than this database's pin; a database with no pin is refused. */
    private static void assertSizePin(String sql, TestBackend backend, Map<String, Integer> pins) {
        Integer pin = pins.get(backend.type().name());
        assertTrue(pin != null, () -> "No cashflowPvs SQL size pin for " + backend.type());
        assertTrue(sql.length() < pin,
                () -> "Expected compact cashflowPvs SQL (< " + pin + " B) on " + backend.type() + ", got " + sql.length());
    }

    /** The table is read, and within this database's ceiling (a count of none means the count stopped matching); a database with no ceiling is refused. */
    private static void assertScanCeiling(String sql, TestBackend backend, String table, Map<String, Integer> ceilings) {
        Integer ceiling = ceilings.get(backend.type().name());
        assertTrue(ceiling != null, () -> "No " + table + " scan ceiling for " + backend.type());
        int scans = fromClauseScans(sql, table);
        assertTrue(scans >= 1 && scans <= ceiling,
                () -> "Expected 1 to " + ceiling + " " + table + " scans on " + backend.type() + ", got " + scans);
    }
}
