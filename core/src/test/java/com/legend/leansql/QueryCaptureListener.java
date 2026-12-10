// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.leansql;

import com.legend.planner.PlanningObserver;
import org.junit.platform.launcher.TestExecutionListener;
import org.junit.platform.launcher.TestPlan;

import java.nio.file.Path;

/**
 * THE LEAN-SQL SETS' CAPTURE, a TEST HARNESS's (E-1 of the total-wall program, the user's ruling of 2026-11-12: the
 * capture OUT of the product; it replaced the planner's {@code capture-queries} switch). Loaded by the JUnit launcher
 * on every test JVM whose classpath holds {@code //core:query_capture} (core's suites, the corpus's, PCT's), it does
 * nothing unless the run names a file, {@code -Dlegend.capture.queries=FILE}: then it installs a
 * {@link PlanningObserver} for the run, and every product query planned from a model's TEXT and a query's TEXT is
 * appended to FILE as one JSON line, {@code {"model", "query", "runtime"}} -- the runtime its NAME, the model the text
 * the caller gave, which names a connection's credential and never holds one. The planner reads nothing back.
 */
public final class QueryCaptureListener implements TestExecutionListener {

    /** The property naming the file; unset, the listener installs nothing. */
    public static final String PROPERTY = "legend.capture.queries";

    @Override
    public void testPlanExecutionStarted(TestPlan plan) {
        String file = System.getProperty(PROPERTY);
        if (file == null) {
            return;
        }
        if (file.strip().isEmpty()) {
            throw new IllegalArgumentException("-D" + PROPERTY + "=FILE names the file it writes to, never a default");
        }
        PlanningObserver.install(new com.legend.server.QueryLog(Path.of(file)));
    }

    @Override
    public void testPlanExecutionFinished(TestPlan plan) {
        if (PlanningObserver.installed() instanceof com.legend.server.QueryLog log) {
            PlanningObserver.install(null);
            log.close();   // its writer is a thread of its own: every line out before the run ends
        }
    }

    // (Capture, the capturing observer -- each model's and query's source text, weak and by identity, and a line per
    // plan: the server's QueryLog since step 9's S11, 2026-11-30, the product's own writer of the same line, which the
    // server's --query-log installs; the capture installs it here)

}
