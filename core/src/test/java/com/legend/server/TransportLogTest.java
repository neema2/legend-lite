// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * WHERE THE TRANSPORT'S LINES GO (the serving path's step 2, 2026-12-12; the plan's D5, the user: "For logs your
 * pick"): Jetty logs through slf4j, slf4j finds the transport module's provider by the module's service file, and the
 * provider hands every line to the JDK's logger of the same name. So a handler of {@code java.util.logging}'s, which
 * is how whoever runs the server chooses levels and destinations, sees Jetty's own lines and one line a request. With
 * no provider found slf4j logs nothing, and the first half of this test fails.
 */
final class TransportLogTest {

    @Test
    @DisplayName("Jetty's own lines and a request's one line (method, path, status, bytes in and out, milliseconds)"
            + " arrive at the JDK's loggers of their names")
    void theTransportsLinesArriveAtTheJdksLoggers() throws Exception {
        List<LogRecord> seen = new CopyOnWriteArrayList<>();
        Handler handler = new Handler() {
            @Override
            public void publish(LogRecord line) {
                seen.add(line);
            }

            @Override
            public void flush() {
                // nothing is held back
            }

            @Override
            public void close() {
                // nothing to close
            }
        };
        // held here: java.util.logging keeps a logger only while someone does
        Logger jetty = Logger.getLogger("org.eclipse.jetty");
        Logger requests = Logger.getLogger("com.legend.server.request");
        jetty.addHandler(handler);
        requests.addHandler(handler);
        try {
            LegendHttpServer server = Served.on(0, InetAddress.getLoopbackAddress(), LegendHttpServer.Origins.LOOPBACK,
                    null, LegendHttpServer.NO_SOURCES);
            server.start();
            try {
                Http.Response health = Http.post(server.getPort(), "/health?secret=in-a-query", "", null);
                assertEquals(200, health.status(), health.text());
                // a request's line is written once its answer has gone
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (seen.stream().noneMatch(l -> "com.legend.server.request".equals(l.getLoggerName()))
                        && System.nanoTime() < until) {
                    Thread.sleep(10);
                }
            } finally {
                server.stop();
            }
        } finally {
            jetty.removeHandler(handler);
            requests.removeHandler(handler);
        }
        List<String> jettys = seen.stream().filter(l -> l.getLoggerName().startsWith("org.eclipse.jetty."))
                .map(LogRecord::getMessage).toList();
        assertTrue(jettys.stream().anyMatch(m -> m.startsWith("Started ")), "Jetty's own lines: " + jettys);
        List<String> lines = seen.stream().filter(l -> "com.legend.server.request".equals(l.getLoggerName()))
                .map(LogRecord::getMessage).toList();
        assertEquals(1, lines.size(), "one line a request: " + lines);
        // the path with no query: a query string can carry data
        assertTrue(lines.get(0).matches("POST /health 200 \\d+ \\d+ \\d+"), lines.get(0));
    }
}
