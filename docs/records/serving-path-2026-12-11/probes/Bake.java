// RECORD (2026-12-12): THE SERVER CHOICE REVALIDATED (the user: "Can we revalidate our server choice? Should we compare
// some of most minimal but battle tested product java servers?"). One program, the same routes and the same client
// against each server, each started with its own built-in settings for the limits the serving path needs: a stalled
// reader cut, a computing request not cut, a limit on the data routes with /health still answering, a request's body
// bounded, a graceful stop, a client that left noticed, and a large download's speed. Scratch, not built by Bazel:
//   javac -cp "<server's jars>/*" -d out Bake.java <Server>Sut.java
//   java  -cp "<server's jars>/*:out" Bake <jetty|tomcat|undertow|helidon> <check> [threads] [data routes at once]
// HOMEWORK.md, section 14, has the runs.
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.lang.management.ManagementFactory;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class Bake {

    /** The limits, each a setting of the server under test. */
    public record Settings(int threads, int dataLimit, int idleMs, long maxBody, int stopMs) {
    }

    /** One request and its answer, as the routes see it: what step 0's contract is, in small. */
    public interface Ex {
        String method();

        String path();

        String query();

        InputStream body() throws IOException;

        /** The answer begun: {@code length} stated, or -1 for a body of no known length. */
        OutputStream begin(int status, long length) throws IOException;

        /** {@code then} is run if the server learns that the client left; false if this server cannot tell. */
        boolean onGone(Runnable then);
    }

    public interface App {
        void handle(Ex ex) throws Exception;
    }

    public interface Sut {
        int start(Settings settings, App app) throws Exception;

        void stop() throws Exception;
    }

    // ---- the routes, the same for every server ----------------------------------------------------------------------

    static final AtomicInteger INSIDE = new AtomicInteger();
    static volatile CountDownLatch release = new CountDownLatch(1);
    static final List<String> NOTES = java.util.Collections.synchronizedList(new ArrayList<>());
    static final AtomicLong GONE_AT = new AtomicLong(-1);

    static final App APP = ex -> {
        long t0 = System.nanoTime();
        String path = ex.path();
        long n = number(ex.query());
        switch (path) {
            case "/health" -> answer(ex, 200, "ok");
            case "/echo" -> {
                long read = 0;
                byte[] buf = new byte[65536];
                try (InputStream in = ex.body()) {
                    for (int k; (k = in.read(buf)) >= 0; ) {
                        read += k;
                    }
                }
                answer(ex, 200, "read " + read);
            }
            case "/data/big" -> {
                byte[] chunk = new byte[65536];
                long sent = 0;
                try (OutputStream out = ex.begin(200, -1)) {
                    while (sent < n) {
                        int k = (int) Math.min(chunk.length, n - sent);
                        out.write(chunk, 0, k);
                        sent += k;
                    }
                } catch (IOException | RuntimeException cut) {
                    NOTES.add("the route's write failed at " + ms(t0) + " ms after " + sent + " bytes: "
                            + cut.getClass().getSimpleName() + (cut.getMessage() == null ? "" : ": " + cut.getMessage()));
                    throw cut;
                }
            }
            case "/data/slow" -> {
                Thread.sleep(n);
                answer(ex, 200, "done");
            }
            case "/data/gap" -> {
                try (OutputStream out = ex.begin(200, -1)) {
                    out.write("batch one;".getBytes(StandardCharsets.UTF_8));
                    out.flush();
                    Thread.sleep(n);
                    out.write("batch two".getBytes(StandardCharsets.UTF_8));
                }
            }
            case "/data/hold" -> {
                INSIDE.incrementAndGet();
                try {
                    release.await(60, TimeUnit.SECONDS);
                } finally {
                    INSIDE.decrementAndGet();
                }
                answer(ex, 200, "held");
            }
            case "/data/native" -> {
                // a database call as DuckDB's driver makes it: the thread is inside native code and cannot be parked
                try {
                    int unslept = (int) Native.SLEEP.invokeExact((int) (n / 1000));
                } catch (Throwable t) {
                    throw new IllegalStateException(t);
                }
                answer(ex, 200, "native done");
            }
            case "/data/gone" -> {
                boolean can = ex.onGone(() -> GONE_AT.compareAndSet(-1, ms(t0)));
                if (!can) {
                    NOTES.add("this server gives the route no way to learn that its client left");
                }
                Thread.sleep(n);
                NOTES.add("the route ended at " + ms(t0) + " ms; told its client left at "
                        + (GONE_AT.get() < 0 ? "never" : GONE_AT.get() + " ms"));
                answer(ex, 200, "done");
            }
            default -> answer(ex, 404, "no such route");
        }
    };

    /** libc's sleep(seconds), called through the JDK's foreign-function interface. */
    static final class Native {
        static final MethodHandle SLEEP = Linker.nativeLinker().downcallHandle(
                Linker.nativeLinker().defaultLookup().find("sleep").orElseThrow(),
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.JAVA_INT));
    }

    static void answer(Ex ex, int status, String text) throws IOException {
        byte[] b = text.getBytes(StandardCharsets.UTF_8);
        try (OutputStream out = ex.begin(status, b.length)) {
            out.write(b);
        }
    }

    static long number(String query) {
        if (query == null) {
            return 0;
        }
        int eq = query.indexOf('=');
        return Long.parseLong(eq < 0 ? query : query.substring(eq + 1));
    }

    static long ms(long t0) {
        return (System.nanoTime() - t0) / 1_000_000;
    }

    // ---- the client: a raw socket -------------------------------------------------------------------------------------

    record Got(int status, long bytes, boolean whole, long firstByteMs, long totalMs, String text, String failed) {
        @Override
        public String toString() {
            return failed != null ? "FAILED at " + totalMs + " ms: " + failed + (status > 0 ? " (status " + status
                    + ", " + bytes + " bytes)" : "")
                    : status + ", " + bytes + " bytes, " + (whole ? "whole" : "CUT SHORT") + ", first byte " + firstByteMs
                            + " ms, done " + totalMs + " ms" + (text.isEmpty() ? "" : " [" + text + "]");
        }
    }

    static Got request(int port, String head, byte[] body, int timeoutMs) {
        long t0 = System.nanoTime();
        int status = -1;
        long bytes = 0;
        long first = -1;
        ByteArrayOutputStream text = new ByteArrayOutputStream();
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress("127.0.0.1", port), 5000);
            s.setSoTimeout(timeoutMs);
            OutputStream out = s.getOutputStream();
            out.write(head.getBytes(StandardCharsets.ISO_8859_1));
            if (body != null) {
                try {
                    out.write(body);
                } catch (IOException refusedEarly) {
                    // a server that refuses a body may close before it has all come: read what it answered
                }
            }
            out.flush();
            InputStream in = s.getInputStream();
            StringBuilder headers = new StringBuilder();
            int state = 0;
            while (state < 4) {
                int c = in.read();
                if (c < 0) {
                    return new Got(status, 0, false, first, ms(t0), "", "the connection closed before an answer's headers"
                            + " ended (" + headers.length() + " bytes of them)");
                }
                if (first < 0) {
                    first = ms(t0);
                }
                headers.append((char) c);
                state = (c == '\r' && (state == 0 || state == 2)) || (c == '\n' && (state == 1 || state == 3))
                        ? state + 1 : (c == '\r' ? 1 : 0);
            }
            String h = headers.toString();
            status = Integer.parseInt(h.substring(9, 12));
            String lower = h.toLowerCase(java.util.Locale.ROOT);
            boolean whole;
            byte[] buf = new byte[65536];
            if (lower.contains("transfer-encoding: chunked")) {
                whole = false;
                while (true) {
                    String size = line(in);
                    if (size == null) {
                        break;
                    }
                    int k = Integer.parseInt(size.strip().split(";")[0], 16);
                    if (k == 0) {
                        whole = true;
                        break;
                    }
                    int left = k;
                    while (left > 0) {
                        int r = in.read(buf, 0, Math.min(buf.length, left));
                        if (r < 0) {
                            return new Got(status, bytes, false, first, ms(t0), text.toString(), null);
                        }
                        if (text.size() < 200) {
                            text.write(buf, 0, Math.min(r, 200 - text.size()));
                        }
                        bytes += r;
                        left -= r;
                    }
                    line(in);
                }
            } else {
                int at = lower.indexOf("content-length:");
                long length = at < 0 ? -1 : Long.parseLong(lower.substring(at + 15, lower.indexOf('\r', at)).strip());
                for (int r; (length < 0 || bytes < length) && (r = in.read(buf)) >= 0; ) {
                    if (text.size() < 200) {
                        text.write(buf, 0, Math.min(r, 200 - text.size()));
                    }
                    bytes += r;
                }
                whole = length < 0 || bytes == length;
            }
            return new Got(status, bytes, whole, first, ms(t0), bytes > 200 ? "" : text.toString(), null);
        } catch (IOException | RuntimeException e) {
            return new Got(status, bytes, false, first, ms(t0), "", e.getClass().getSimpleName() + ": " + e.getMessage());
        }
    }

    static String line(InputStream in) throws IOException {
        StringBuilder b = new StringBuilder();
        for (int c; (c = in.read()) >= 0; ) {
            if (c == '\n') {
                return b.toString();
            }
            b.append((char) c);
        }
        return b.length() == 0 ? null : b.toString();
    }

    static Got get(int port, String target, int timeoutMs) {
        return request(port, "GET " + target + " HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n", null,
                timeoutMs);
    }

    /** The worst of /health asked every 100 ms for {@code forMs}: each on a new connection, 3 s to answer. */
    static String health(int port, long forMs) throws InterruptedException {
        long worst = 0;
        int asked = 0;
        int failed = 0;
        long end = System.nanoTime() + forMs * 1_000_000;
        while (System.nanoTime() < end) {
            Got g = get(port, "/health", 3000);
            asked++;
            if (g.failed() != null || g.status() != 200) {
                failed++;
            }
            worst = Math.max(worst, g.totalMs());
            Thread.sleep(100);
        }
        return asked + " asked, " + failed + " failed, worst " + worst + " ms";
    }

    // ---- the checks -------------------------------------------------------------------------------------------------------

    static Sut sut(String name) throws Exception {
        String cls = switch (name) {
            case "jetty" -> "JettySut";
            case "tomcat" -> "TomcatSut";
            case "undertow" -> "UndertowSut";
            case "helidon" -> "HelidonSut";
            default -> throw new IllegalArgumentException(name);
        };
        return (Sut) Class.forName(cls).getDeclaredConstructor().newInstance();
    }

    public static void main(String[] a) throws Exception {
        String name = a[0];
        String check = a.length > 1 ? a[1] : "all";
        int threads = a.length > 2 ? Integer.parseInt(a[2]) : 8;
        int atOnce = a.length > 3 ? Integer.parseInt(a[3]) : 2;
        Settings s = new Settings(threads, atOnce, 3000, 1 << 20, 10_000);
        ExecutorService clients = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r);
            t.setDaemon(true);
            return t;
        });
        System.out.println("== " + name + ", " + check + " (threads " + threads + ", data routes at once " + s.dataLimit()
                + ", idle/stall " + s.idleMs() + " ms, body " + s.maxBody() + " bytes, stop " + s.stopMs() + " ms)");
        Sut server = sut(name);
        long t0 = System.nanoTime();
        int port = server.start(s, APP);
        Got firstHealth = get(port, "/health", 5000);
        System.out.println("start: " + ms(t0) + " ms to the first /health (" + firstHealth.status() + ")");
        try {
            switch (check) {
                case "download" -> {
                    for (int i = 0; i < 3; i++) {
                        Got g = get(port, "/data/big?n=524288000", 120_000);
                        System.out.println("download " + (i + 1) + ": " + g + " = "
                                + (g.totalMs() == 0 ? "?" : 524288000L / 1048576 * 1000 / g.totalMs()) + " MiB/s");
                    }
                }
                case "stalled" -> {
                    // a reader that takes 1 KiB and then nothing, its connection left open
                    Socket stalled = new Socket("127.0.0.1", port);
                    stalled.setReceiveBufferSize(4096);
                    stalled.getOutputStream().write(("GET /data/big?n=4294967296 HTTP/1.1\r\nHost: localhost\r\n"
                            + "Connection: close\r\n\r\n").getBytes(StandardCharsets.ISO_8859_1));
                    stalled.getInputStream().readNBytes(1024);
                    System.out.println("stalled reader: /health meanwhile, " + health(port, 8000));
                    System.out.println("stalled reader: " + (NOTES.isEmpty() ? "THE ROUTE'S WRITE HAD NOT FAILED AFTER 8 s"
                            : String.join("; ", NOTES)));
                    stalled.close();
                }
                case "slow" -> System.out.println("computing 8 s before the first byte: " + get(port, "/data/slow?ms=8000",
                        30_000));
                case "gap" -> System.out.println("computing 8 s between two writes: " + get(port, "/data/gap?ms=8000",
                        30_000));
                case "limit" -> {
                    List<Future<Got>> held = new ArrayList<>();
                    for (int i = 0; i < 20; i++) {
                        held.add(clients.submit(() -> get(port, "/data/hold", 60_000)));
                    }
                    Thread.sleep(1500);
                    System.out.println("limit: 20 asked of a data route, inside their route at once: " + INSIDE.get()
                            + "; threads alive in the JVM: " + Thread.activeCount());
                    System.out.println("limit: /health meanwhile, " + health(port, 3000));
                    release.countDown();
                    int ok = 0;
                    for (Future<Got> f : held) {
                        Got g = f.get(60, TimeUnit.SECONDS);
                        if (g.failed() == null && g.status() == 200) {
                            ok++;
                        }
                    }
                    System.out.println("limit: after the release, " + ok + " of 20 answered 200");
                }
                case "body" -> {
                    byte[] small = new byte[512 * 1024];
                    byte[] big = new byte[2 << 20];
                    System.out.println("body, 512 KiB with its length: " + request(port, "POST /echo HTTP/1.1\r\nHost: l\r\n"
                            + "Connection: close\r\nContent-Length: " + small.length + "\r\n\r\n", small, 10_000));
                    System.out.println("body, 2 MiB with its length:   " + request(port, "POST /echo HTTP/1.1\r\nHost: l\r\n"
                            + "Connection: close\r\nContent-Length: " + big.length + "\r\n\r\n", big, 10_000));
                    ByteArrayOutputStream chunked = new ByteArrayOutputStream();
                    byte[] piece = new byte[65536];
                    for (int i = 0; i < 32; i++) {
                        chunked.write("10000\r\n".getBytes(StandardCharsets.ISO_8859_1));
                        chunked.write(piece);
                        chunked.write("\r\n".getBytes(StandardCharsets.ISO_8859_1));
                    }
                    chunked.write("0\r\n\r\n".getBytes(StandardCharsets.ISO_8859_1));
                    System.out.println("body, 2 MiB in chunks:         " + request(port, "POST /echo HTTP/1.1\r\nHost: l\r\n"
                            + "Connection: close\r\nTransfer-Encoding: chunked\r\n\r\n", chunked.toByteArray(), 10_000));
                    StringBuilder headers = new StringBuilder("GET /health HTTP/1.1\r\nHost: l\r\nConnection: close\r\n");
                    headers.append("X-Big: ").append("x".repeat(64 * 1024)).append("\r\n\r\n");
                    System.out.println("headers, 64 KiB in one:        " + request(port, headers.toString(), null, 10_000));
                }
                case "stop" -> {
                    Future<Got> inFlight = clients.submit(() -> get(port, "/data/slow?ms=2000", 30_000));
                    Thread.sleep(300);
                    long ts = System.nanoTime();
                    server.stop();
                    long stopped = ms(ts);
                    System.out.println("stop: took " + stopped + " ms; the request in flight: " + inFlight.get(30,
                            TimeUnit.SECONDS));
                    System.out.println("stop: a request after it: " + get(port, "/health", 2000));
                    server = null;
                }
                case "native" -> {
                    // as many requests inside native code as the data routes admit, then /health
                    List<Future<Got>> running = new ArrayList<>();
                    for (int i = 0; i < s.dataLimit(); i++) {
                        running.add(clients.submit(() -> get(port, "/data/native?ms=5000", 60_000)));
                    }
                    Thread.sleep(500);
                    System.out.println("native: " + s.dataLimit() + " requests inside native code for 5 s on "
                            + Runtime.getRuntime().availableProcessors() + " processors; /health meanwhile, "
                            + health(port, 3000));
                    int ok = 0;
                    long slowest = 0;
                    for (Future<Got> f : running) {
                        Got g = f.get(60, TimeUnit.SECONDS);
                        if (g.failed() == null && g.status() == 200) {
                            ok++;
                        }
                        slowest = Math.max(slowest, g.totalMs());
                    }
                    System.out.println("native: " + ok + " of " + s.dataLimit() + " answered 200, the slowest at "
                            + slowest + " ms");
                }
                case "gone" -> {
                    Socket leaving = new Socket("127.0.0.1", port);
                    leaving.getOutputStream().write(("GET /data/gone?ms=5000 HTTP/1.1\r\nHost: localhost\r\n\r\n")
                            .getBytes(StandardCharsets.ISO_8859_1));
                    Thread.sleep(500);
                    leaving.close();
                    Thread.sleep(5500);
                    System.out.println("client gone at 500 ms: " + String.join("; ", NOTES));
                }
                default -> throw new IllegalArgumentException(check);
            }
        } finally {
            System.out.println("classes loaded: " + ManagementFactory.getClassLoadingMXBean().getLoadedClassCount()
                    + "; heap used " + (Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory()) / 1048576
                    + " MiB");
            if (server != null) {
                release.countDown();
                server.stop();
            }
        }
        System.exit(0);
    }
}
