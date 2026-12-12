// RECORD (2026-12-11): PR #165's review probe, real sockets against a real LegendHttpServer over a kept in-memory
//   DuckDB: s0 a baseline, s1 a slow reader, s2 a stalled reader, each printing a timeline. It asserts nothing about
//   timing, so it runs on any commit. Scratch, not built by Bazel: to run it, copy it to
//   core/src/test/java/com/legend/server/ and add to core/BUILD.bazel, uncommitted:
//     junit_test(name = "review_probe_test", memory_mb = 2048, size = "large",
//         select = ["--select-class=com.legend.server.ReviewProbeTest"], tags = ["manual", "exclusive"],
//         runtime_deps = [":core_tests_lib", ":drivers"])
//   then `bazel test //core:review_probe_test --test_output=streamed`. Its results on main before and after PR #165:
//   PLAN.md, section 6.
// A review probe (not part of the pull request): real sockets against a real LegendHttpServer over a kept
// (in-memory) DuckDB. It prints a timeline; it asserts nothing about timing, so it runs on main and on the PR alike.

package com.legend.server;

import com.legend.json.Json;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

final class ReviewProbeTest {

    private static final int SEED = 1500;
    private static final String RUNTIME = "probe::RT";
    private static final String BIG = "|probe::Party.all()->project(~[id: p|$p.id, name: p|$p.name])"
            + "->join(probe::Party.all()->project(~[id2: p|$p.id, name2: p|$p.name]),"
            + " meta::pure::functions::relation::JoinKind.INNER, {a, b | $a.id != $b.id2})"
            + "->from(probe::M, probe::RT)";
    private static final String SMALL = "|probe::Party.all()->filter(p|$p.id <= 2)->project(~[id: p|$p.id])"
            + "->from(probe::M, probe::RT)";

    private static String model() {
        StringBuilder csv = new StringBuilder("ID,NAME\\n");
        for (int i = 1; i <= SEED; i++) {
            csv.append(i).append(",party number ").append(i).append(" of the probe\\n");
        }
        return """
                Class probe::Party { id: Integer[1]; name: String[1]; }
                ###Relational
                Database probe::DB ( Schema PARTY ( Table PARTY (ID BIGINT PRIMARY KEY, NAME VARCHAR(200)) ) )
                ###Mapping
                Mapping probe::M
                (
                  *probe::Party: Relational
                  {
                    ~primaryKey ([probe::DB] PARTY.PARTY.ID)
                    ~mainTable [probe::DB] PARTY.PARTY
                    id: [probe::DB] PARTY.PARTY.ID,
                    name: [probe::DB] PARTY.PARTY.NAME
                  }
                )
                ###Connection
                RelationalDatabaseConnection probe::Conn { store: probe::DB; type: DuckDB; specification: DuckDB { }; auth: Test; }
                ###Runtime
                Runtime probe::RT { mappings: [ probe::M ]; connections: [ probe::DB: [ db: probe::Conn ] ]; }
                ###Data
                Data probe::PartyData
                {
                  Relational
                  #{
                    PARTY.PARTY:
                      '%s';
                  }#
                }
                """.formatted(csv);
    }

    private static String request(String model, String query, String format) {
        Map<String, Object> request = new LinkedHashMap<>();
        request.put("model", model);
        request.put("query", Json.parse(com.legend.door.Parse.lambdaJson(query, false)));
        request.put("runtime", RUNTIME);
        request.put("format", format);
        return Json.toCompact(request);
    }

    /** One call's record, times in ms since the scenario began. */
    private static final class Call {
        final String name;
        volatile long started = -1;
        volatile long firstByte = -1;
        volatile long done = -1;
        volatile int status = -1;
        volatile long bodyBytes;
        volatile boolean whole;
        volatile String note = "";
        volatile String head = "";

        Call(String name) {
            this.name = name;
        }

        @Override
        public String toString() {
            return String.format(java.util.Locale.ROOT, "%-4s status=%d started=%6d firstByte=%6d done=%6d took=%6d bodyBytes=%d whole=%s %s",
                    name, status, started, firstByte, done, done < 0 ? -1 : done - started, bodyBytes, whole, note);
        }
    }

    /** How a client reads its answer's body. */
    private interface Pace {
        /** Called after each read with the body bytes so far; returns false to stop reading and close. */
        boolean after(long bodyBytes, long nowMs) throws InterruptedException;
    }

    private static final Pace FAST = (n, now) -> true;

    private long t0;

    private long now() {
        return (System.nanoTime() - t0) / 1_000_000;
    }

    private Thread call(int port, String method, String path, String body, Call c, Pace pace, int soTimeoutMs,
            long atMs) {
        return Thread.ofPlatform().start(() -> {
            try {
                long wait = atMs - now();
                if (wait > 0) {
                    Thread.sleep(wait);
                }
                c.started = now();
                try (Socket socket = new Socket()) {
                    socket.setReceiveBufferSize(64 * 1024);
                    socket.setSoTimeout(soTimeoutMs);
                    socket.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), port), 5000);
                    byte[] payload = body.getBytes(StandardCharsets.UTF_8);
                    OutputStream out = socket.getOutputStream();
                    out.write((method + " " + path + " HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\n"
                            + "Content-Length: " + payload.length + "\r\nConnection: close\r\n\r\n")
                            .getBytes(StandardCharsets.US_ASCII));
                    out.write(payload);
                    out.flush();
                    InputStream in = socket.getInputStream();
                    // the status line and headers, byte by byte to the blank line
                    StringBuilder headers = new StringBuilder();
                    int b;
                    while ((b = in.read()) != -1) {
                        if (c.firstByte < 0) {
                            c.firstByte = now();
                        }
                        headers.append((char) b);
                        if (headers.length() >= 4 && headers.substring(headers.length() - 4).equals("\r\n\r\n")) {
                            break;
                        }
                    }
                    String h = headers.toString();
                    c.status = h.isEmpty() ? -1 : Integer.parseInt(h.split(" ")[1]);
                    boolean chunked = h.toLowerCase(java.util.Locale.ROOT).contains("transfer-encoding: chunked");
                    long length = -1;
                    for (String line : h.split("\r\n")) {
                        if (line.toLowerCase(java.util.Locale.ROOT).startsWith("content-length:")) {
                            length = Long.parseLong(line.substring(15).trim());
                        }
                    }
                    byte[] buffer = new byte[64 * 1024];
                    byte[] tail = new byte[5];
                    long total = 0;
                    StringBuilder head = new StringBuilder();
                    boolean stopped = false;
                    while (true) {
                        int r = in.read(buffer);
                        if (r < 0) {
                            break;
                        }
                        if (head.length() < 300) {
                            head.append(new String(buffer, 0, Math.min(r, 300 - head.length()),
                                    StandardCharsets.ISO_8859_1));
                        }
                        for (int i = 0; i < r; i++) {
                            System.arraycopy(tail, 1, tail, 0, 4);
                            tail[4] = buffer[i];
                        }
                        total += r;
                        c.bodyBytes = total;
                        if (!pace.after(total, now())) {
                            stopped = true;
                            break;
                        }
                    }
                    c.head = head.toString();
                    c.whole = !stopped && (chunked ? new String(tail, StandardCharsets.US_ASCII).equals("0\r\n\r\n")
                            : length >= 0 ? total == length : true);
                    c.note = (chunked ? "chunked" : length >= 0 ? "content-length=" + length : "to-close")
                            + (stopped ? " (client closed early)" : "");
                }
            } catch (Exception e) {
                c.note = c.note + " EXCEPTION " + e;
            } finally {
                c.done = now();
            }
        });
    }

    private static LegendHttpServer server(Path dir) throws Exception {
        // (the server made through the transport's module since the serving path's step 2, 2026-12-12: the tests'
        // helper server/Served; before it, new LegendHttpServer(0, ...) on the JDK's server)
        LegendHttpServer server = Served.on(0, InetAddress.getLoopbackAddress(),
                LegendHttpServer.Origins.LOOPBACK, null, dir.toString());
        server.start();
        return server;
    }

    private void print(String scenario, List<Call> calls) {
        System.out.println("[probe] ===== " + scenario + " (cpus=" + Runtime.getRuntime().availableProcessors() + ")");
        for (Call c : calls) {
            System.out.println("[probe] " + c);
            if (c.status != 200 && !c.head.isEmpty()) {
                System.out.println("[probe]      body: " + c.head.replace("\n", " "));
            }
        }
    }

    /** Scenario 0: nothing slow. The big answer read at full speed, then the small one and /health. */
    @Test
    void s0_baseline() throws Exception {
        Path dir = Files.createTempDirectory("review-probe");
        LegendHttpServer server = server(dir);
        try {
            String model = model();
            t0 = System.nanoTime();
            List<Call> calls = new ArrayList<>();
            Call a = new Call("A");
            calls.add(a);
            call(server.getPort(), "POST", "/api/lite/v1/query/run", request(model, BIG, "arrow"), a, FAST, 120_000, 0)
                    .join();
            Call b = new Call("B");
            calls.add(b);
            call(server.getPort(), "POST", "/api/lite/v1/query/run", request(model, SMALL, "json"), b, FAST, 120_000, 0)
                    .join();
            Call h = new Call("H");
            calls.add(h);
            call(server.getPort(), "GET", "/health", "", h, FAST, 120_000, 0).join();
            print("scenario 0: baseline, nothing slow", calls);
            System.out.println("[probe]      B body: " + b.head.replace("\n", " "));
        } finally {
            server.stop();
        }
    }

    /**
     * Scenario 1: a slow but steady reader on the kept database. A reads 1 MiB fast, then 64 KiB every 250 ms, and
     * abandons at 30 s. B (2 s) is a small query on the same database. H1 (3 s) is /health. C1..C8 (4 s) are eight
     * more small queries on the same database. H2 (6 s) is /health again.
     */
    @Test
    void s1_slowReader() throws Exception {
        Path dir = Files.createTempDirectory("review-probe");
        LegendHttpServer server = server(dir);
        try {
            String model = model();
            int port = server.getPort();
            // seed the kept database first, so the scenario times no first-use seeding
            Call seed = new Call("seed");
            t0 = System.nanoTime();
            call(port, "POST", "/api/lite/v1/query/run", request(model, SMALL, "json"), seed, FAST, 120_000, 0).join();
            t0 = System.nanoTime();
            List<Call> calls = new ArrayList<>();
            List<Thread> threads = new ArrayList<>();
            Call a = new Call("A");
            calls.add(a);
            threads.add(call(port, "POST", "/api/lite/v1/query/run", request(model, BIG, "arrow"), a, (n, now) -> {
                if (now >= 30_000) {
                    return false;
                }
                if (n > (1 << 20)) {
                    Thread.sleep(250);
                }
                return true;
            }, 120_000, 0));
            String small = request(model, SMALL, "json");
            Call b = new Call("B");
            calls.add(b);
            threads.add(call(port, "POST", "/api/lite/v1/query/run", small, b, FAST, 120_000, 2000));
            Call h1 = new Call("H1");
            calls.add(h1);
            threads.add(call(port, "GET", "/health", "", h1, FAST, 120_000, 3000));
            for (int i = 1; i <= 8; i++) {
                Call c = new Call("C" + i);
                calls.add(c);
                threads.add(call(port, "POST", "/api/lite/v1/query/run", small, c, FAST, 120_000, 4000));
            }
            Call h2 = new Call("H2");
            calls.add(h2);
            threads.add(call(port, "GET", "/health", "", h2, FAST, 120_000, 6000));
            for (Thread t : threads) {
                t.join(150_000);
            }
            print("scenario 1: a slow steady reader (A) on the kept database, abandoning at 30 s", calls);
        } finally {
            server.stop();
        }
    }

    /**
     * Scenario 2: a reader that stops. A reads 1 MiB, then reads nothing until 45 s, then reads what is left. B (2 s)
     * is a small query on the same database. H (3 s) is /health.
     */
    @Test
    void s2_stalledReader() throws Exception {
        Path dir = Files.createTempDirectory("review-probe");
        LegendHttpServer server = server(dir);
        try {
            String model = model();
            int port = server.getPort();
            Call seed = new Call("seed");
            t0 = System.nanoTime();
            call(port, "POST", "/api/lite/v1/query/run", request(model, SMALL, "json"), seed, FAST, 120_000, 0).join();
            t0 = System.nanoTime();
            List<Call> calls = new ArrayList<>();
            List<Thread> threads = new ArrayList<>();
            Call a = new Call("A");
            calls.add(a);
            boolean[] stalled = {false};
            long[] stalledAt = {-1};
            threads.add(call(port, "POST", "/api/lite/v1/query/run", request(model, BIG, "arrow"), a, (n, now) -> {
                if (!stalled[0] && n > (1 << 20)) {
                    stalled[0] = true;
                    stalledAt[0] = now;
                    Thread.sleep(Math.max(0, 45_000 - now));
                }
                return true;
            }, 120_000, 0));
            String small = request(model, SMALL, "json");
            Call b = new Call("B");
            calls.add(b);
            threads.add(call(port, "POST", "/api/lite/v1/query/run", small, b, FAST, 120_000, 2000));
            Call h = new Call("H");
            calls.add(h);
            threads.add(call(port, "GET", "/health", "", h, FAST, 120_000, 3000));
            for (Thread t : threads) {
                t.join(150_000);
            }
            print("scenario 2: a reader (A) that stops reading at " + stalledAt[0] + " ms until 45 s", calls);
        } finally {
            server.stop();
        }
    }
}
