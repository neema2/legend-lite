// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package org.finos.legend.lite.pct;

import junit.framework.Test;
import org.eclipse.collections.api.factory.Lists;
import org.eclipse.collections.api.list.MutableList;
import org.finos.legend.pure.code.core.CoreStandardFunctionsCodeRepositoryProvider;
import org.finos.legend.pure.m3.pct.reports.config.PCTReportConfiguration;
import org.finos.legend.pure.m3.pct.reports.config.exclusion.ExclusionSpecification;
import org.finos.legend.pure.m3.pct.reports.model.Adapter;
import org.finos.legend.pure.m3.pct.shared.model.ReportScope;
import static org.finos.legend.engine.test.shared.framework.PureTestHelperFramework.wrapSuite;

/**
 * The standard PCT suite on Postgres 16 (leg P2, docs/POSTGRES_DIALECT_HOMEWORK_2026_10_01.md Q5): the
 * SAME tests as {@link Test_LegendLite_StandardFunctions_PCT}, through the same adapter, on this JVM's
 * embedded Postgres ({@code LEGENDLITE_PCT_BACKEND=postgres}, pct/BUILD.bazel), with Postgres's OWN
 * expected failures -- legend-engine's shape, as {@link Test_LegendLite_H2_RelationFunctions_PCT}: every
 * expected failure named and pinned by the text it fails with, and a pinned test that starts passing fails
 * the run, so a fix is recorded by deleting its row.
 *
 * <p>First measured 2026-10-02 on Postgres 16.15 (76 rows): the rows are grouped by why -- wrong answers
 * (dialect defects, fixed first), Postgres's own errors, the collections and Variant of leg P4, and
 * constructs the dialect refuses by name.
 */
public class Test_LegendLite_Postgres_StandardFunctions_PCT extends PCTReportConfiguration {

    private static final ReportScope reportScope = CoreStandardFunctionsCodeRepositoryProvider.standardFunctions;
    private static final Adapter adapter = LegendLitePCTReportProvider.LegendLiteAdapter;
    private static final String platform = "interpreted";

    /** Whether the embedded Postgres is built for arm64 (it is the machine's own build): one row below is the
     *  x86-64 build's alone. */
    private static final boolean POSTGRES_ON_ARM64 = "aarch64".equals(System.getProperty("os.arch"));

    // Pinned by a STABLE part of the message (the runner matches by containment): no per-run id.
    private static final MutableList<ExclusionSpecification> expectedFailures = Lists.mutable.with(
            // 2026-11-11, the user's ruling on round 34 ("I guess refuse for now and put this on feature list for after
            // total separation complete"): refused, never cut (S181): Postgres keeps 6; pending the nanosecond type (design
            // §9). The test's date-time literal has 7 to 9 digits of a second
            one("meta::pure::functions::date::tests::timeBucket::dateTime::testTimeBucketSeconds_Function_1__Boolean_1_", "fraction digits; Postgres keeps 6: refused, never cut (S181)"),
            one("meta::pure::functions::date::tests::timeBucket::dateTime::testTimeBucketMinutes_Function_1__Boolean_1_", "fraction digits; Postgres keeps 6: refused, never cut (S181)"),
            one("meta::pure::functions::date::tests::timeBucket::dateTime::testTimeBucketHours_Function_1__Boolean_1_", "fraction digits; Postgres keeps 6: refused, never cut (S181)"),
            one("meta::pure::functions::date::tests::timeBucket::dateTime::testTimeBucketDays_Function_1__Boolean_1_", "fraction digits; Postgres keeps 6: refused, never cut (S181)"),
            one("meta::pure::functions::date::tests::timeBucket::dateTime::testTimeBucketWeeks_Function_1__Boolean_1_", "fraction digits; Postgres keeps 6: refused, never cut (S181)"),
            one("meta::pure::functions::date::tests::timeBucket::dateTime::testTimeBucketMonths_Function_1__Boolean_1_", "fraction digits; Postgres keeps 6: refused, never cut (S181)"),
            one("meta::pure::functions::date::tests::timeBucket::dateTime::testTimeBucketYears_Function_1__Boolean_1_", "fraction digits; Postgres keeps 6: refused, never cut (S181)")
            // 2026-11-26, the user's ruling ("Postgres record it"; register S421): Postgres's own stddev_samp over
            // doubles answers one unit in the last place below the double Pure expects (3.1399999999999997 for 3.14;
            // measured in psql on PostgreSQL 16.15, outside the driver and Java:
            // docs/records/edition-homework/lanes/round1-postgres-trino.md). The list is sent as doubles since the
            // edition program's step 1 (the edge's DECIMAL Float literal deleted, register S20); until then Postgres
            // computed it in NUMERIC. Recorded as the database's native answer, never rewritten as a formula
            // (the message in this channel's own spelling, a newline between the two values, since the same day: the
            // Postgres lane's round 3 found the first spelling was channel B's)
            // 2026-11-26, later the same day (the pull request's macOS lane, gates run 45739076472): the answer is the
            // arithmetic of the processor Postgres is built for. Built for arm64 (the macOS lane) its stddev_samp
            // answers 3.14, Pure's own; built for x86-64 (the Linux and Windows lanes, the lane sessions) it answers
            // 3.1399999999999997. So the row is this list's on x86-64 alone. Arm64 Linux measured (heavy failures C1,
            // #186; first on night 48151257590, 2026-12-08): this list's own lane (//pct:pct_postgres_standard,
            // legend-pure's door) and channel B's postgres-lite (lite's door) both pass testFloatStdDev there (night
            // 48448374297, job 148818034556; gate.yml run 48501172778, job 148995722199). Channel B's postgres lane
            // (legend-pure's door; heavy, x86-64 only) is inferred from them, not measured on arm64
            ).withAll(POSTGRES_ON_ARM64 ? Lists.mutable.<ExclusionSpecification>empty() : Lists.mutable.with(
            one("meta::pure::functions::math::tests::stdDev::testFloatStdDev_Function_1__Boolean_1_", "\"\nexpected: 3.14\nactual:   3.1399999999999997\""))
    );

    public static Test suite() {
        return PctCensusGate.wrap("Standard", wrapSuite(
                () -> true,
                () -> WholeFailures.buildPCTTestSuite(reportScope, expectedFailures, adapter),
                () -> false,
                Lists.mutable.empty()));
    }

    @Override
    public MutableList<ExclusionSpecification> expectedFailures() {
        return expectedFailures;
    }

    @Override
    public ReportScope getReportScope() {
        return reportScope;
    }

    @Override
    public Adapter getAdapter() {
        return adapter;
    }

    @Override
    public String getPlatform() {
        return platform;
    }
}
