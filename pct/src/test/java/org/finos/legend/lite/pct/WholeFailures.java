// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package org.finos.legend.lite.pct;

import junit.framework.TestSuite;
import org.eclipse.collections.api.factory.Lists;
import org.eclipse.collections.api.list.MutableList;
import org.eclipse.collections.api.map.MutableMap;
import org.finos.legend.pure.m3.exception.PureAssertFailException;
import org.finos.legend.pure.m3.execution.test.PureTestBuilder;
import org.finos.legend.pure.m3.execution.test.TestCollection;
import org.finos.legend.pure.m3.navigation.PackageableElement.PackageableElement;
import org.finos.legend.pure.m3.navigation.ProcessorSupport;
import org.finos.legend.pure.m3.navigation.ValueSpecificationBootstrap;
import org.finos.legend.pure.m3.navigation._package._Package;
import org.finos.legend.pure.m3.pct.reports.config.PCTReportConfiguration;
import org.finos.legend.pure.m3.pct.reports.config.exclusion.ExclusionSpecification;
import org.finos.legend.pure.m3.pct.reports.model.Adapter;
import org.finos.legend.pure.m3.pct.shared.PCTTools;
import org.finos.legend.pure.m3.pct.shared.model.ReportScope;
import org.finos.legend.pure.m4.coreinstance.CoreInstance;
import org.finos.legend.pure.runtime.java.interpreted.ExecutionSupport;
import org.finos.legend.pure.runtime.java.interpreted.FunctionExecutionInterpreted;
import org.finos.legend.pure.runtime.java.interpreted.testHelper.PureTestBuilderInterpreted;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * CHANNEL A'S EXPECTED FAILURES, HELD TO THEIR WHOLE MESSAGE (the honest-verdicts build's audit, 1g, 2026-12-05; the
 * orchestrator's ruling: "whole normalized message equality after upstream's contains accepts, no fallback"). A suite
 * is built as legend-pure's {@code PureTestBuilderInterpreted.buildPCTTestSuite} builds it -- the same test collection,
 * the same exclusions' validation, the same executor, whose expected failure is a message that CONTAINS its pinned text
 * -- and then, on a lane pinned whole, the failure's whole message, normalized ({@link #pinned}), must equal the lane's
 * pin in {@code whole-failures.tsv} (beside this class). legend-pure's executor swallows an accepted failure, so its
 * message is read here, where it is accepted. A lane not pinned whole yet ({@link NotPinnedYet}) is built by
 * legend-pure's builder itself, and says so.
 */
public final class WholeFailures {

    private WholeFailures() {
    }

    /** A failure's message as a whole pin holds it: an interpreter's per-run object ids ({@code @_0030heh}) and an
     *  execution's id normalized, H2's quotation of the statement it refused ({@code ; SQL statement: ... [90022-252]})
     *  written {@code <lite's SQL>} beside H2's own error code, so no pin holds lite's SQL text (the confirming audit's
     *  S1, 2026-12-05: SQL text staying the same is no promise), its line breaks (with the indentation around them) and
     *  tabs written {@code <NL>} and {@code <TAB>} so the pin is one line; white space inside a line kept. */
    public static String pinned(String message) {
        return message.strip().replaceAll("(?s); SQL statement:.*?\\[(\\d+-\\d+)]", "; SQL statement: <lite's SQL> [$1]")
                .replaceAll("@_[0-9a-z]+", "@_")
                .replaceAll("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", "<id>")
                .replaceAll("[ \\t]*(\\r\\n|\\r|\\n)[ \\t]*", "<NL>")
                .replace("\t", "<TAB>");
    }

    /** The lane this run is: the database's name and channel A's harness door's suffix ({@code Harness.PCT_CASES}, the
     *  harness of a PCT case; legend-engine's lane is {@code -engine}, lite's rules {@code -lite}). */
    static String lane() {
        return org.finos.legend.lite.pct.extension.PctBackend.name()
                + com.legend.compat.HarnessDoor.current(com.legend.compat.Harness.PCT_CASES)
                        .laneSuffix(com.legend.compat.Harness.PCT_CASES);
    }

    /** The suite of {@code reportScope}, each expected failure held to its whole message on a pinned lane. */
    public static TestSuite buildPCTTestSuite(ReportScope reportScope, MutableList<ExclusionSpecification> expectedFailures,
            Adapter adapter) {
        String lane = lane();
        if (NotPinnedYet.has(lane)) {
            return PureTestBuilderInterpreted.buildPCTTestSuite(reportScope, expectedFailures, adapter);
        }
        FunctionExecutionInterpreted execution = PureTestBuilderInterpreted.getFunctionExecutionInterpreted();
        ProcessorSupport ps = execution.getProcessorSupport();
        MutableMap<String, String> expected = PCTReportConfiguration.explodeExpectedFailures(expectedFailures, ps);
        TestCollection collection = TestCollection.buildPCTTestCollection(reportScope._package, reportScope.filePath, ps);
        TestCollection.validateExclusions(collection, expected);
        Map<String, String> pins = pins(lane);
        // every pin of this suite's tests names a test that is still an expected failure (the confirming audit's S6: a
        // pin whose failure left the list is refused by name, as channel B refuses a ledgered test that passes)
        java.util.List<String> stale = new java.util.ArrayList<>();
        collection.forEachTestFunction(f -> {
            String path = PackageableElement.getUserPathForPackageableElement(f);
            if (pins.containsKey(path) && !expected.containsKey(path)) {
                stale.add(path);
            }
        });
        if (!stale.isEmpty()) {
            throw new IllegalStateException(lane + ": whole pins name tests that are no expected failure (remove them"
                    + " from whole-failures.tsv): " + stale);
        }
        String adapterPath = adapter.function;
        PureTestBuilder.F2<CoreInstance, MutableList<Object>, Object> executor = (test, args) -> {
            // legend-pure's executor (PureTestBuilderInterpreted.getTestExecutor, 5.99.0), and the whole pin
            MutableList<CoreInstance> params = Lists.mutable.empty();
            if (PCTTools.isPCTTest(test, ps)) {
                CoreInstance adapterFunction = _Package.getByUserPath(adapterPath, ps);
                if (adapterFunction == null) {
                    throw new RuntimeException("The adapter " + adapterPath + " can't be found in the graph");
                }
                params.add(ValueSpecificationBootstrap.wrapValueSpecification(adapterFunction, true, ps));
            }
            String path = PackageableElement.getUserPathForPackageableElement(test, "::");
            String message = expected.get(path);
            try {
                Object ret = execution.start(test, params);
                if (message != null) {
                    PCTTools.displayExpectedErrorFailMessage(message, test, adapterPath);
                    org.junit.Assert.fail("Test was expected to fail with \"" + message + "\" but now passes");
                }
                return ret;
            } catch (Exception e) {
                if (message != null && PCTTools.getMessageFromError(e).contains(message)) {
                    String whole = pinned(PCTTools.getMessageFromError(e));
                    String pin = pins.get(path);
                    if (pin == null) {
                        throw new AssertionError(lane + ": no whole pin for " + path + " -- its whole message,"
                                + " pinned, is: " + whole);
                    }
                    if (!pin.equals(whole)) {
                        throw new AssertionError(lane + ": " + path + " fails differently -- the pin is: " + pin
                                + " -- its whole message, pinned, is: " + whole);
                    }
                    return null;
                }
                PCTTools.displayErrorMessage(message, test, adapterPath, ps, e);
                if (e.getCause() instanceof PureAssertFailException) {
                    org.junit.Assert.fail(e.getCause().getMessage());
                }
                if (e.getCause() != null) {
                    throw e.getCause();
                }
                throw e;
            }
        };
        TestSuite suite = new TestSuite();
        suite.addTest(PureTestBuilder.buildSuite(collection, executor, new ExecutionSupport()));
        return suite;
    }

    /** {@code lane}'s whole pins: each expected failure's test path to its whole message, pinned. A row that is not three
     *  tab-separated fields is refused by name. */
    static Map<String, String> pins(String lane) {
        String text;
        try (java.io.InputStream in = WholeFailures.class.getResourceAsStream("whole-failures.tsv")) {
            if (in == null) {
                throw new IllegalStateException("channel A's whole pins (whole-failures.tsv) are not on the classpath");
            }
            text = new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
        Map<String, String> out = new LinkedHashMap<>();
        for (String line : text.split("\n", -1)) {
            if (line.isBlank() || line.startsWith("#")) {
                continue;
            }
            String[] f = line.split("\t", -1);
            if (f.length != 3 || f[2].isEmpty()) {
                throw new IllegalStateException("whole-failures.tsv: a row is a lane, a test's path and its whole"
                        + " message, pinned: " + line);
            }
            if (f[0].equals(lane) && out.put(f[1], f[2]) != null) {
                throw new IllegalStateException("whole-failures.tsv names " + f[1] + " twice on " + lane);
            }
        }
        return out;
    }
}
