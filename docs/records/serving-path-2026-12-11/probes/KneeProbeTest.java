// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

// RECORD (2026-12-12): THE KNEE (HOMEWORK.md, section 15; its runs in knee/runs.txt). How many queries at once the
//   server is worth admitting (the serving path's step 2, D4; the user, 2026-12-12, of the limits' numbers: "what is
//   the expert way to do this"). The expert's way is a measurement: raise the number of queries inside at once until
//   what the server finishes a second stops rising, and set the limit there. Two workloads on one DuckDB file of 10M
//   rows, each through query/run on Jetty over a socket:
//     aggregate  a group-by over every row, 100 groups back, as JSON: the database is the work
//     export     every row, five columns, sorted, as Arrow (the scorecard's request, 553 MB): the answer is the work
//   With the transport's own limit out of the way (64 at once): the group-by at 1, 2, 4, 8 and 16 clients and the
//   export at 1, 2, 4 and 8 (16 exports at once got the process killed for memory on a 4-core, 15 GB machine: the
//   first run), each client sending its request again as soon as it is answered, for a fixed time. Then 16 clients of
//   each with the limit at the machine's processors. A level prints the requests finished a second, a request's mean
//   time as its client saw it, the bytes answered a second, and the process's resident memory with its peak in that
//   level; a request that is refused is counted, and the first refusal printed.
//   It prints, and asserts nothing. Scratch, not built by Bazel: to run it, copy it to
//   core/src/test/java/com/legend/server/ and add to core/BUILD.bazel, uncommitted:
//     junit_test(name = "knee_probe_test", memory_mb = 2048, size = "large",
//         select = ["--select-class=com.legend.server.KneeProbeTest"], tags = ["manual", "exclusive"],
//         runtime_deps = [":core_tests_lib", ":drivers"])
//   then `bazel test //core:knee_probe_test --test_output=streamed --cache_test_results=no` (with
//   `--test_env=KNEE_LIMITED_ONLY=1` for the levels with the limit alone, or `--test_env=KNEE_HELD_ONLY=1` for
//   section 15 (c)'s check: the group-by at 4 at once, three levels, then three more with one connection to the file
//   held open in the process).

package com.legend.server;

import com.legend.json.Json;
import com.legend.server.jetty.JettyTransport;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

final class KneeProbeTest {

    private static final long ROWS = 10_000_000;
    private static final long SECONDS = 20;

    @Test
    void theKnee() throws Exception {
        Path dir = Files.createTempDirectory("knee");
        Path database = dir.resolve("bench.duckdb");
        ArrowScorecardTest.generate(database, ROWS);
        String model = ArrowScorecardTest.Bench.model(database);
        String export = ArrowScorecardTest.Bench.request(model);
        String aggregate = aggregate(model);
        System.out.println("KNEE processors " + Runtime.getRuntime().availableProcessors() + ", rows " + ROWS
                + ", " + SECONDS + " s a level");
        // the transport's own limit set out of the way (64 at once): the sweep is what limits
        LegendHttpServer open = served(dir, 64);
        try {
            if (System.getenv("KNEE_LIMITED_ONLY") != null) {
                throw new java.util.concurrent.CancellationException("the limited levels alone");
            }
            if (System.getenv("KNEE_HELD_ONLY") != null) {
                // (c): the refusals at 4 at once, three levels as the server opens the file (once a request), then
                // three with one connection to the file held open in this process beside the requests
                URI held = URI.create("http://localhost:" + open.getPort() + "/api/lite/v1/query/run");
                sweep(held, "aggregate", aggregate, 1, 5);
                for (int i = 0; i < 3; i++) {
                    sweep(held, "aggregate, the file opened a request", aggregate, 4, SECONDS);
                }
                try (java.sql.Connection kept = java.sql.DriverManager.getConnection("jdbc:duckdb:" + database)) {
                    for (int i = 0; i < 3; i++) {
                        sweep(held, "aggregate, one connection held beside", aggregate, 4, SECONDS);
                    }
                }
                return;
            }
            URI run = URI.create("http://localhost:" + open.getPort() + "/api/lite/v1/query/run");
            sweep(run, "aggregate", aggregate, 1, 5);   // warm, not printed as a level
            for (int clients : new int[] {1, 2, 4, 8, 16}) {
                sweep(run, "aggregate", aggregate, clients, SECONDS);
            }
            sweep(run, "export", export, 1, 5);
            // 16 exports at once is not run here: on a 4-core, 15 GB machine the process was killed for memory
            // (12.7 GB resident, the first run of this probe)
            for (int clients : new int[] {1, 2, 4, 8}) {
                sweep(run, "export", export, clients, SECONDS);
            }
        } catch (java.util.concurrent.CancellationException limitedOnly) {
            System.out.println("KNEE " + limitedOnly.getMessage());
        } finally {
            open.stop();
        }
        // the same 16 clients with the transport's limit at the processors: the rest wait outside the database
        int limit = Runtime.getRuntime().availableProcessors();
        LegendHttpServer limited = served(dir, limit);
        try {
            URI run = URI.create("http://localhost:" + limited.getPort() + "/api/lite/v1/query/run");
            sweep(run, "export, at most " + limit + " inside", export, 16, SECONDS);
            sweep(run, "aggregate, at most " + limit + " inside", aggregate, 16, SECONDS);
        } finally {
            limited.stop();
        }
    }

    private static LegendHttpServer served(Path dir, int runs) throws Exception {
        LegendHttpServer server = new LegendHttpServer(LegendHttpServer.Origins.LOOPBACK, null, dir.toString(),
                LegendHttpServer.LITE, JettyTransport.maker(new JettyTransport.Limits(runs, 4, 64L << 20,
                        Duration.ofSeconds(10))).at(new Transport.Listen(InetAddress.getLoopbackAddress(), 0,
                                Transport.Listen.DEFAULT_STALL)));
        server.start();
        return server;
    }

    /** {@code clients} at once, each sending {@code body} again as soon as it is answered, for {@code seconds}. */
    private static void sweep(URI run, String name, String body, int clients, long seconds) throws Exception {
        AtomicLong done = new AtomicLong();
        AtomicLong bytes = new AtomicLong();
        AtomicLong failed = new AtomicLong();
        java.util.concurrent.atomic.AtomicReference<String> refusal = new java.util.concurrent.atomic.AtomicReference<>();
        // the peak resident memory read from here on is this level's own (Linux: 5 resets the high-water mark)
        try {
            Files.writeString(Path.of("/proc/self/clear_refs"), "5");
        } catch (Exception notLinux) {
            // the peak then reads the process's, over every level so far
        }
        long start = System.nanoTime();
        long end = start + seconds * 1_000_000_000L;
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < clients; i++) {
            Thread t = new Thread(() -> {
                try (HttpClient client = HttpClient.newHttpClient()) {
                    while (System.nanoTime() < end) {
                        HttpResponse<java.io.InputStream> answer = client.send(HttpRequest.newBuilder(run)
                                .header("Content-Type", "application/json")
                                .POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                                HttpResponse.BodyHandlers.ofInputStream());
                        long n = 0;
                        String said = "";
                        try (java.io.InputStream in = answer.body()) {
                            byte[] buffer = new byte[1 << 16];
                            for (int r; (r = in.read(buffer)) >= 0; ) {
                                if (n == 0 && answer.statusCode() != 200) {
                                    said = new String(buffer, 0, Math.min(r, 600), java.nio.charset.StandardCharsets.UTF_8);
                                }
                                n += r;
                            }
                        }
                        if (answer.statusCode() != 200 && failed.incrementAndGet() == 1) {
                            refusal.compareAndSet(null, "status " + answer.statusCode() + ": " + said);
                        }
                        bytes.addAndGet(n);
                        done.incrementAndGet();
                    }
                } catch (Exception e) {
                    failed.incrementAndGet();
                    refusal.compareAndSet(null, e.toString());
                }
            });
            t.start();
            threads.add(t);
        }
        for (Thread t : threads) {
            t.join();
        }
        double took = (System.nanoTime() - start) / 1e9;
        if (seconds < SECONDS) {
            // the warm-up: a workload that cannot be answered at all stops the probe
            if (done.get() == failed.get()) {
                throw new IllegalStateException("KNEE " + name + " refused: " + refusal.get());
            }
            return;
        }
        if (refusal.get() != null) {
            String said = refusal.get();
            System.out.println("KNEE " + name + " clients " + clients + ", the first refusal: "
                    + said.substring(0, Math.min(said.length(), 160)));
        }
        System.out.printf("KNEE %-9s clients %2d: %6.2f requests/s, %7.0f ms a request, %5d MB answered/s,"
                + " resident %5d MB (peak %5d MB), failed %d%n", name, clients, done.get() / took,
                done.get() == 0 ? 0 : clients * took * 1000 / done.get(), (long) (bytes.get() / took / 1e6),
                status("VmRSS"), status("VmHWM"), failed.get());
    }

    private static String aggregate(String model) {
        Map<String, Object> request = new LinkedHashMap<>();
        request.put("model", model);
        request.put("query", Json.parse(com.legend.door.Parse.lambdaJson("|bench::Row.all()->project(~[id: r|$r.id,"
                + " amount: r|$r.amount, bucket: r|$r.bucket])->groupBy(~[bucket], ~[n: x | $x.id : y | $y->count(),"
                + " total: x | $x.amount : y | $y->plus()])->from(bench::M, bench::RT)", false)));
        request.put("runtime", "bench::RT");
        request.put("format", "json");
        return Json.toCompact(request);
    }

    /** A line of /proc/self/status in MB (Linux), or -1. */
    private static long status(String key) {
        try {
            for (String line : Files.readAllLines(Path.of("/proc/self/status"))) {
                if (line.startsWith(key + ":")) {
                    return Long.parseLong(line.replaceAll("[^0-9]", "")) / 1024;
                }
            }
        } catch (Exception unreadable) {
            return -1;
        }
        return -1;
    }
}
