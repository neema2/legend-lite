// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package org.finos.legend.lite.pct;

import junit.framework.Test;
import org.eclipse.collections.api.factory.Lists;
import org.eclipse.collections.api.list.MutableList;
import org.finos.legend.pure.m3.PlatformCodeRepositoryProvider;
import org.finos.legend.pure.m3.pct.reports.config.PCTReportConfiguration;
import org.finos.legend.pure.m3.pct.reports.config.exclusion.ExclusionSpecification;
import org.finos.legend.pure.m3.pct.reports.model.Adapter;
import org.finos.legend.pure.m3.pct.shared.model.ReportScope;
import org.finos.legend.pure.runtime.java.interpreted.testHelper.PureTestBuilderInterpreted;
import static org.finos.legend.engine.test.shared.framework.PureTestHelperFramework.wrapSuite;

/**
 * The grammar PCT suite on SQLite (docs/CLOUD_BACKENDS_PCT_2026_10_11.md §12): the SAME tests as
 * {@link Test_LegendLite_GrammarFunctions_PCT}, through the same adapter, on an in-memory SQLite
 * ({@code LEGENDLITE_PCT_BACKEND=sqlite}, pct/BUILD.bazel), with SQLite's OWN expected failures -- legend-engine's
 * shape, as {@link Test_LegendLite_Postgres_GrammarFunctions_PCT}: every expected failure named and pinned by the text
 * it fails with, and a pinned test that starts passing fails the run, so a fix is recorded by deleting its row.
 */
public class Test_LegendLite_SQLite_GrammarFunctions_PCT extends PCTReportConfiguration {

    private static final ReportScope reportScope = PlatformCodeRepositoryProvider.grammarFunctions;
    private static final Adapter adapter = LegendLitePCTReportProvider.LegendLiteAdapter;
    private static final String platform = "interpreted";

    // Pinned by a STABLE part of the message (the runner matches by containment): no per-run id.
    // First measured 2026-10-11 (SQLite 3.47.1, the driver's own build; 137 tests); burned down the same day: every
    // row is the platform's own (pinned on the DuckDB lane too), or a measured limit of SQLite.
    private static final MutableList<ExclusionSpecification> expectedFailures = Lists.mutable.with(
            // INSTANCE IDENTITY (as on DuckDB): the asserts want the interpreter's ORIGINAL instances back, or eq/==
            // by reference; the harness inlines captured instances BY VALUE, so identity is erased before the wire
            one("meta::pure::functions::collection::tests::filter::testFilterInstance_Function_1__Boolean_1_", "instanceOf meta::pure::functions::collection::tests::model::CO_Person"),
            one("meta::pure::functions::collection::tests::first::testFirstComplex_Function_1__Boolean_1_", "instanceOf meta::pure::functions::collection::tests::model::CO_Person"),
            one("meta::pure::functions::collection::tests::map::testMapRelationshipFromManyToMany_Function_1__Boolean_1_", "instanceOf meta::pure::functions::collection::tests::map::model::M_Location"),
            one("meta::pure::functions::collection::tests::map::testMapRelationshipFromManyToOne_Function_1__Boolean_1_", "instanceOf meta::pure::functions::collection::tests::map::model::M_Address"),
            // THE PLATFORM'S OWN (each pinned on the DuckDB lane too, by the same cause): name resolution, lowering
            // and harness limits, the 0-based indexOf, error positions and messages
            // 2026-10-20, object identity (docs/OBJECT_IDENTITY_2026_10_20.md, b0d5e435, measured by the step-9 lane
            // session): eq is identity and equal a keyed class's keys, and the adapter binds each captured object once
            // by a let -- testEqNonPrimitive, testEqualNonPrimitive and the two primitive-extension tests pass
            // OneToOne: the captured $address reaches the text since 2026-10-20 (the adapter binds captured objects by
            // lets, object identity); its assertIs then needs the interpreter's own object back (the ids it prints vary
            // per run, so the pin is the class), as on the DuckDB lane
            one("meta::pure::functions::collection::tests::map::testMapRelationshipFromOneToOne_Function_1__Boolean_1_", "instanceOf meta::pure::functions::collection::tests::map::model::M_Address"),
            // NOTE 2026-10-20 (the parity phase): testDateCompare unpinned -- two dates without a time compare on their
            // day numbers, year*10000 + month*100 + day, in any year (MixedEncoding.dayNumberOrNull)
            // SQLITE HOLDS NO EXACT DECIMAL (2026-12-03, the one-edition program's L4, census C02 and defect F05; the
            // user's ruling of 2026-12-02, item 2 of the plan of record: "for sqlite try to be consistent with other
            // dbs" -- an exact decimal where SQLite can compute one, a refusal by name where it cannot, never the REAL
            // approximation the compatibility doors gave until then): a Decimal's arithmetic is refused, as on lite's door
            one("meta::pure::functions::math::tests::divide::testDecimalDivide_Function_1__Boolean_1_", "\"a Decimal's arithmetic (DIVIDE) reached SQLite, which holds no exact decimal (a decimal is a REAL there): refused, never approximated\""),
            one("meta::pure::functions::math::tests::minus::testDecimalMinus_Function_1__Boolean_1_", "\"a Decimal's arithmetic (MINUS) reached SQLite, which holds no exact decimal (a decimal is a REAL there): refused, never approximated\""),
            one("meta::pure::functions::math::tests::plus::testDecimalPlus_Function_1__Boolean_1_", "\"a Decimal's arithmetic (PLUS) reached SQLite, which holds no exact decimal (a decimal is a REAL there): refused, never approximated\""),
            one("meta::pure::functions::math::tests::times::testDecimalTimes_Function_1__Boolean_1_", "\"a Decimal's arithmetic (TIMES) reached SQLite, which holds no exact decimal (a decimal is a REAL there): refused, never approximated\""),
            // SQLITE'S OWN LIMIT: an integer past 64 bits has no value (its arithmetic overflows to a REAL silently;
            // raised here)
            one("meta::pure::functions::math::tests::minus::testLargeMinus_Function_1__Boolean_1_", "\"an integer past 64 bits has no SQLite value\""),
            one("meta::pure::functions::math::tests::plus::testLargePlus_Function_1__Boolean_1_", "\"an integer past 64 bits has no SQLite value\""),
            one("meta::pure::functions::math::tests::times::testLargeTimes_Function_1__Boolean_1_", "\"an integer past 64 bits has no SQLite value\"")
            // NOTE 2026-10-20 (plan-route parity, a type value as its path): testLetChainedWithAnotherFunction passes again: a type
            // value carries its path (PlatformTypes.typeValuePath), so the text carrier's reader resolves TestClass
            // whatever its namesakes; a printer takes the name.
    );

    public static Test suite() {
        return PctCensusGate.wrap("Grammar", wrapSuite(
                () -> true,
                // the DuckDB lane's identity pins, by value: SQLite fails the same eight tests on identity alone (the audit's 1g, 2026-12-05)
                () -> IdentityPins.byValue(PureTestBuilderInterpreted.buildPCTTestSuite(reportScope, expectedFailures,
                        adapter), Test_LegendLite_GrammarFunctions_PCT.BY_VALUE),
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
