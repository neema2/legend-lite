// RECORD (2026-12-12): step 2's four spikes, on Jetty 12's four core jars and slf4j-api alone (HOMEWORK.md,
// section 11).
//   qos     a limit on the data paths alone (QoSHandler, no bound on the wait): does a waiting request hold a thread,
//           and does /health answer with every data slot taken?
//   budget  the threads Jetty takes for itself at this JVM's core count (-XX:ActiveProcessorCount=N), and the
//           smallest pool it starts with
//   rate    a minimum response data rate, by HttpConfiguration.setMinResponseDataRate (deprecated for removal in
//           12.1) and by its replacement, MinimumDataRateHandler: a reader at a trickle, a reader at a steady modest
//           pace, and a fast reader of a handler that itself produces slowly (a query computing between batches)
//   slf4j   a provider of our own named by the system property slf4j.provider: no META-INF/services file
// Scratch, not built by Bazel:
//   java -cp <jetty-server, jetty-http, jetty-io, jetty-util, slf4j-api + this> LimitsSpike qos|budget|rate|slf4j ...
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.eclipse.jetty.io.Content;
import org.eclipse.jetty.server.Handler;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.HttpConnectionFactory;
import org.eclipse.jetty.server.Request;
import org.eclipse.jetty.server.Response;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.handler.QoSHandler;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.util.thread.QueuedThreadPool;
import org.slf4j.ILoggerFactory;
import org.slf4j.IMarkerFactory;
import org.slf4j.Marker;
import org.slf4j.event.Level;
import org.slf4j.helpers.BasicMarkerFactory;
import org.slf4j.helpers.LegacyAbstractLogger;
import org.slf4j.helpers.MessageFormatter;
import org.slf4j.helpers.NOPMDCAdapter;
import org.slf4j.spi.MDCAdapter;
import org.slf4j.spi.SLF4JServiceProvider;

public class LimitsSpike {
    public static void main(String[] a) throws Exception {
        switch (a[0]) {
            case "qos" -> qos();
            case "budget" -> budget();
            case "rate" -> rate(a[1], a[2], Integer.parseInt(a[3]), Integer.parseInt(a[4]), Integer.parseInt(a[5]));
            case "slf4j" -> slf4j(a.length > 1 && a[1].equals("ours"));
            default -> throw new IllegalArgumentException(a[0]);
        }
        System.exit(0);
    }

    // ---- qos: 20 data requests of 1 s each against a limit of 2, in a pool of 8 threads (1 acceptor, 1 selector)
    static void qos() throws Exception {
        QueuedThreadPool pool = new QueuedThreadPool(8, 8);
        Server server = new Server(pool);
        ServerConnector connector = new ServerConnector(server, 1, 1, new HttpConnectionFactory());
        connector.setPort(0);
        server.addConnector(connector);
        AtomicInteger running = new AtomicInteger();
        AtomicInteger mostRunning = new AtomicInteger();
        QoSHandler limit = new QoSHandler(new Handler.Abstract() {
            @Override
            public boolean handle(Request request, Response response, Callback callback) throws Exception {
                if (request.getHttpURI().getPath().startsWith("/data/")) {
                    mostRunning.accumulateAndGet(running.incrementAndGet(), Math::max);
                    Thread.sleep(1_000);                  // the query
                    running.decrementAndGet();
                }
                try (OutputStream out = Content.Sink.asOutputStream(response)) {
                    out.write("ok".getBytes(StandardCharsets.UTF_8));
                }
                callback.succeeded();
                return true;
            }
        });
        limit.includePath("/data/*");                     // the limit is the data routes' alone
        limit.setMaxRequestCount(2);                      // no setMaxSuspend, no setMaxSuspendedRequestCount
        server.setHandler(limit);
        server.start();
        int port = connector.getLocalPort();
        long t0 = System.nanoTime();
        List<Thread> clients = new ArrayList<>();
        ConcurrentHashMap<Integer, Long> done = new ConcurrentHashMap<>();
        for (int i = 0; i < 20; i++) {
            int n = i;
            Thread t = new Thread(() -> {
                String status = get(port, "/data/" + n);
                done.put(n, ms(t0));
                if (!status.contains("200")) {
                    System.out.println("  data request " + n + ": " + status);
                }
            });
            t.start();
            clients.add(t);
        }
        long worstHealth = 0;
        int mostSuspended = 0, mostBusy = 0, mostThreads = 0;
        while (done.size() < 20) {
            long h0 = System.nanoTime();
            String status = get(port, "/health");
            worstHealth = Math.max(worstHealth, (System.nanoTime() - h0) / 1_000_000);
            if (!status.contains("200")) {
                System.out.println("  /health: " + status);
            }
            mostSuspended = Math.max(mostSuspended, limit.getSuspendedRequestCount());
            mostBusy = Math.max(mostBusy, pool.getBusyThreads());
            mostThreads = Math.max(mostThreads, pool.getThreads());
            Thread.sleep(100);
        }
        for (Thread t : clients) {
            t.join();
        }
        System.out.printf("qos: 20 data requests of 1 s, limit 2, pool of 8: all answered by %d ms (first %d ms);"
                        + " most running at once %d; most waiting %d; the pool's busy threads at most %d of %d;"
                        + " /health %d ms at worst; refused %d, expired %d%n",
                done.values().stream().mapToLong(Long::longValue).max().orElse(-1),
                done.values().stream().mapToLong(Long::longValue).min().orElse(-1), mostRunning.get(), mostSuspended,
                mostBusy, mostThreads, worstHealth, limit.getTotalExceededRequestCount(),
                limit.getTotalExpiredRequestCount());
        server.stop();
    }

    // ---- budget: what Jetty's connector takes from a pool of P0's handler count, and the smallest pool that starts
    static void budget() throws Exception {
        int cores = Runtime.getRuntime().availableProcessors();
        int handlers = Math.max(8, 2 * cores);            // P0's fixed pool
        int[] at = start(handlers);
        int smallest = -1;
        String refusal = null;
        for (int max = 1; max <= 64 && smallest < 0; max++) {
            try {
                start(max);
                smallest = max;
            } catch (IllegalStateException e) {
                refusal = e.getMessage().replaceAll(" for .*", "");
            }
        }
        System.out.printf("budget: %d cores, a pool of %d (P0's handler count): acceptors %d, selectors %d, leased"
                + " from the pool %d, reserved threads at most %d; the smallest pool that starts: %d (one smaller:"
                + " %s)%n", cores, handlers, at[0], at[1], at[2], at[3], smallest, refusal);
    }

    /** Starts and stops a server on a pool of {@code max}: its acceptors, selectors, leased and reserved threads. */
    static int[] start(int max) throws Exception {
        QueuedThreadPool pool = new QueuedThreadPool(max, 1);
        Server server = new Server(pool);
        ServerConnector connector = new ServerConnector(server, new HttpConnectionFactory());
        connector.setPort(0);
        server.addConnector(connector);
        try {
            server.start();
            return new int[] {connector.getAcceptors(), connector.getSelectorManager().getSelectorCount(),
                    pool.getLeasedThreads(), pool.getMaxReservedThreads()};
        } finally {
            try {
                server.stop();
            } catch (Exception ignored) {
                // a server that did not start
            }
        }
    }

    // ---- rate: a body of `mib` MiB, the handler pausing `pause` ms after each 64 KiB, against a reader taking
    //      `chunk` bytes every 100 ms (0: as fast as it can); the minimum 256 KiB/s, by the setting or the handler
    static void rate(String name, String by, int mib, int chunk, int pause) throws Exception {
        Server server = new Server(new QueuedThreadPool(16));
        HttpConfiguration config = new HttpConfiguration();
        if (by.equals("setting")) {
            config.setMinResponseDataRate(256 * 1024);
        }
        ServerConnector connector = new ServerConnector(server, new HttpConnectionFactory(config));
        connector.setPort(0);
        connector.setIdleTimeout(60_000);                 // far away: the rate alone is under test
        server.addConnector(connector);
        long[] t0 = {0};
        AtomicLong written = new AtomicLong();
        Handler body = new Handler.Abstract() {
            @Override
            public boolean handle(Request request, Response response, Callback callback) throws Exception {
                byte[] block = new byte[64 * 1024];
                try (OutputStream out = Content.Sink.asOutputStream(response)) {
                    for (int i = 0; i < mib * 16; i++) {
                        out.write(block);
                        out.flush();
                        written.addAndGet(block.length);
                        if (pause > 0) {
                            Thread.sleep(pause);          // the query computes its next batch
                        }
                    }
                    out.close();
                    callback.succeeded();
                    System.out.printf("  server wrote all %d MiB by %d ms%n", mib, ms(t0[0]));
                } catch (Throwable t) {
                    System.out.printf("  server's write failed at %d ms after %d KiB: %s%n", ms(t0[0]),
                            written.get() / 1024, t);
                    callback.failed(t);
                }
                return true;
            }
        };
        server.setHandler(by.equals("handler")
                ? new org.eclipse.jetty.server.handler.MinimumDataRateHandler(body, 0, 256 * 1024) : body);
        server.start();
        t0[0] = System.nanoTime();
        long got = 0;
        String end = "the body's end";
        try (Socket client = new Socket()) {
            client.setReceiveBufferSize(64 * 1024);
            client.connect(new java.net.InetSocketAddress("127.0.0.1", connector.getLocalPort()));
            client.getOutputStream().write("GET /data HTTP/1.1\r\nHost: x\r\n\r\n".getBytes(StandardCharsets.UTF_8));
            client.getOutputStream().flush();
            InputStream in = client.getInputStream();
            byte[] buf = new byte[chunk > 0 ? chunk : 64 * 1024];
            byte[] tail = new byte[5];
            int n;
            try {
                while ((n = in.read(buf)) > 0) {
                    got += n;
                    if (n >= 5) {
                        System.arraycopy(buf, n - 5, tail, 0, 5);
                    }
                    if (new String(tail, StandardCharsets.ISO_8859_1).equals("0\r\n\r\n")) {
                        break;                            // the chunked body's terminal chunk
                    }
                    if (chunk > 0) {
                        Thread.sleep(100);
                    }
                }
                if (n <= 0) {
                    end = "the connection closed with no terminal chunk";
                }
            } catch (Exception e) {
                end = "the read failed: " + e;
            }
        }
        System.out.printf("rate %s (by the %s): reader at %s, handler pausing %d ms a 64 KiB, minimum 256 KiB/s,"
                + " %d MiB: the client got %d KiB by %d ms; %s%n", name, by,
                chunk > 0 ? chunk * 10 / 1024 + " KiB/s" : "full speed", pause, mib, got / 1024, ms(t0[0]), end);
        server.stop();
    }

    // ---- slf4j: Jetty's own start-up lines through a provider named by a system property
    static void slf4j(boolean ours) throws Exception {
        if (ours) {
            System.setProperty("slf4j.provider", Ours.class.getName());   // before Jetty's first class loads
        }
        Server server = new Server(new QueuedThreadPool(8));
        ServerConnector connector = new ServerConnector(server, new HttpConnectionFactory());
        connector.setPort(0);
        server.addConnector(connector);
        server.start();
        server.stop();
        System.out.printf("slf4j %s: lines our provider received: %d%n", ours ? "ours" : "none", Ours.LINES.get());
    }

    /** The provider: every logger writes one line to stdout through {@code System.Logger}'s place, here a print. */
    public static final class Ours implements SLF4JServiceProvider {
        static final AtomicInteger LINES = new AtomicInteger();
        private final IMarkerFactory markers = new BasicMarkerFactory();
        private final MDCAdapter mdc = new NOPMDCAdapter();

        @Override
        public ILoggerFactory getLoggerFactory() {
            return OurLogger::new;
        }

        @Override
        public IMarkerFactory getMarkerFactory() {
            return markers;
        }

        @Override
        public MDCAdapter getMDCAdapter() {
            return mdc;
        }

        @Override
        public String getRequestedApiVersion() {
            return "2.0.99";
        }

        @Override
        public void initialize() {
        }
    }

    static final class OurLogger extends LegacyAbstractLogger {
        OurLogger(String name) {
            this.name = name;
        }

        @Override
        protected String getFullyQualifiedCallerName() {
            return null;
        }

        @Override
        protected void handleNormalizedLoggingCall(Level level, Marker marker, String format, Object[] arguments,
                Throwable throwable) {
            Ours.LINES.incrementAndGet();
            System.out.println("  [ours] " + level + " " + name + ": "
                    + MessageFormatter.basicArrayFormat(format, arguments));
        }

        @Override
        public boolean isTraceEnabled() {
            return false;
        }

        @Override
        public boolean isDebugEnabled() {
            return false;
        }

        @Override
        public boolean isInfoEnabled() {
            return true;
        }

        @Override
        public boolean isWarnEnabled() {
            return true;
        }

        @Override
        public boolean isErrorEnabled() {
            return true;
        }
    }

    static String get(int port, String path) {
        try (Socket client = new Socket("127.0.0.1", port)) {
            client.getOutputStream().write(("GET " + path + " HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
                    .getBytes(StandardCharsets.UTF_8));
            client.getOutputStream().flush();
            String all = new String(client.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            return all.lines().findFirst().orElse("<nothing>");
        } catch (Exception e) {
            return "<failed: " + e + ">";
        }
    }

    static long ms(long t0) {
        return (System.nanoTime() - t0) / 1_000_000;
    }
}
