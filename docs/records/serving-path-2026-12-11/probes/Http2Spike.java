// SPIKE (2026-12-12; HOMEWORK.md, section 12): does HTTP/2 change what Jetty 12's core tells a handler about its
// client? Two questions, each against the same handler on HTTP/1.1 and on cleartext HTTP/2 (h2c), one port:
//   cancel   a client that gives up while its query still computes (8 s), before any byte of the answer:
//            HTTP/1.1 closes its connection; HTTP/2 resets its stream (the JDK's client) or closes too (a raw socket)
//   stall    a client that stops taking the answer (HTTP/2: reads the connection, never opens its window)
// Jetty's four core jars, slf4j-api and three HTTP/2 jars (jetty-http2-server, -common, -hpack):
//   java -cp <those + this> Http2Spike
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.eclipse.jetty.http2.server.HTTP2CServerConnectionFactory;
import org.eclipse.jetty.io.Content;
import org.eclipse.jetty.server.Handler;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.HttpConnectionFactory;
import org.eclipse.jetty.server.Request;
import org.eclipse.jetty.server.Response;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.util.thread.QueuedThreadPool;

public class Http2Spike {
    static final int COMPUTE_MS = 8_000;
    static volatile long t0;
    static volatile long listenerAtMs;
    static volatile String listenerWith;
    static volatile long handlerEndedAtMs;
    static volatile String handlerEnd;
    static volatile String protocol;
    static volatile long written;
    static volatile CountDownLatch done;

    static long ms() {
        return (System.nanoTime() - t0) / 1_000_000;
    }

    static void reset() {
        listenerAtMs = handlerEndedAtMs = -1;
        listenerWith = handlerEnd = protocol = "";
        written = 0;
        done = new CountDownLatch(1);
        t0 = System.nanoTime();
    }

    static Server start(long idleMs) throws Exception {
        Server server = new Server(new QueuedThreadPool(16));
        HttpConfiguration config = new HttpConfiguration();
        ServerConnector connector = new ServerConnector(server, new HttpConnectionFactory(config),
                new HTTP2CServerConnectionFactory(config));
        connector.setIdleTimeout(idleMs);
        connector.setPort(0);
        server.addConnector(connector);
        server.setHandler(new Handler.Abstract() {
            @Override
            public boolean handle(Request request, Response response, Callback callback) throws Exception {
                String path = request.getHttpURI().getPath();
                if (path.equals("/health")) {
                    response.write(true, ByteBuffer.wrap("ok".getBytes(StandardCharsets.UTF_8)), callback);
                    return true;
                }
                protocol = request.getConnectionMetaData().getProtocol();
                boolean[] gone = {false};
                request.addFailureListener(failure -> {
                    listenerAtMs = ms();
                    listenerWith = failure.getClass().getSimpleName() + ": " + failure.getMessage();
                    gone[0] = true;
                });
                try (OutputStream out = Content.Sink.asOutputStream(response)) {
                    if (path.equals("/slow")) {
                        // the query computes: nothing is written, and the handler's thread is the query's
                        long end = System.nanoTime() + COMPUTE_MS * 1_000_000L;
                        while (System.nanoTime() < end && !gone[0]) {
                            Thread.sleep(10);
                        }
                        if (gone[0]) {
                            handlerEnd = "stopped by the listener";
                        } else {
                            out.write("done".getBytes(StandardCharsets.UTF_8));
                            out.flush();
                            handlerEnd = "computed all " + COMPUTE_MS + " ms and wrote its answer";
                        }
                    } else {
                        byte[] chunk = new byte[64 * 1024];
                        for (int i = 0; i < 64; i++) {       // 4 MiB
                            out.write(chunk);
                            out.flush();
                            written += chunk.length;
                        }
                        handlerEnd = "wrote all";
                    }
                    callback.succeeded();
                } catch (Throwable t) {
                    handlerEnd = "write failed: " + t.getClass().getSimpleName() + ": " + t.getMessage();
                    callback.failed(t);
                } finally {
                    handlerEndedAtMs = ms();
                    done.countDown();
                }
                return true;
            }
        });
        server.start();
        return server;
    }

    static int port(Server s) {
        return ((ServerConnector) s.getConnectors()[0]).getLocalPort();
    }

    // --- a raw HTTP/2 client, prior knowledge: enough frames for one GET
    static void frame(OutputStream o, int type, int flags, int stream, byte[] payload) throws Exception {
        o.write(new byte[] {(byte) (payload.length >> 16), (byte) (payload.length >> 8), (byte) payload.length,
                (byte) type, (byte) flags, (byte) (stream >> 24), (byte) (stream >> 16), (byte) (stream >> 8),
                (byte) stream});
        o.write(payload);
        o.flush();
    }

    static byte[] get(String path) {
        byte[] p = path.getBytes(StandardCharsets.US_ASCII);
        byte[] host = "localhost".getBytes(StandardCharsets.US_ASCII);
        ByteBuffer b = ByteBuffer.allocate(64 + p.length);
        b.put((byte) 0x82).put((byte) 0x86);                       // :method GET, :scheme http (static table)
        b.put((byte) 0x04).put((byte) p.length).put(p);            // :path, a literal
        b.put((byte) 0x01).put((byte) host.length).put(host);      // :authority, a literal
        return java.util.Arrays.copyOf(b.array(), b.position());
    }

    /** Opens a raw HTTP/2 connection and sends one GET; a daemon reads every frame and counts DATA bytes. */
    static Socket rawH2(int port, String path, long[] dataBytes, String[] lastFrame) throws Exception {
        Socket s = new Socket();
        s.connect(new InetSocketAddress("127.0.0.1", port));
        OutputStream o = s.getOutputStream();
        o.write("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
        frame(o, 4, 0, 0, new byte[0]);                           // SETTINGS, all defaults: a 65,535 byte window
        frame(o, 1, 0x5, 1, get(path));                           // HEADERS, END_HEADERS | END_STREAM, stream 1
        Thread.ofPlatform().daemon(true).start(() -> {
            try {
                InputStream in = s.getInputStream();
                byte[] head = new byte[9];
                while (in.readNBytes(head, 0, 9) == 9) {
                    int len = ((head[0] & 0xff) << 16) | ((head[1] & 0xff) << 8) | (head[2] & 0xff);
                    int type = head[3];
                    byte[] payload = in.readNBytes(len);
                    if (type == 0) {
                        dataBytes[0] += len;
                    } else if (type == 4 && (head[4] & 1) == 0) {
                        synchronized (o) {
                            frame(o, 4, 1, 0, new byte[0]);       // SETTINGS acknowledged
                        }
                    } else if (type == 3) {
                        lastFrame[0] = "RST_STREAM code " + ByteBuffer.wrap(payload).getInt() + " at " + ms() + " ms";
                    } else if (type == 7) {
                        lastFrame[0] = "GOAWAY code " + ByteBuffer.wrap(payload, 4, 4).getInt() + " at " + ms() + " ms";
                    }
                }
            } catch (Exception e) {
                // the socket closed
            }
        });
        return s;
    }

    static void report(String what) throws Exception {
        boolean ended = done.await(COMPUTE_MS + 12_000, TimeUnit.MILLISECONDS);
        System.out.printf("%-34s [%s] Jetty's failure listener %s; the handler %s%n", what, protocol,
                listenerAtMs < 0 ? "never called" : "called at " + listenerAtMs + " ms (" + listenerWith + ")",
                ended ? "ended at " + handlerEndedAtMs + " ms (" + handlerEnd + ")" : "had not ended");
    }

    public static void main(String[] a) throws Exception {
        // ---- cancel: the client gives up 2 s into an 8 s computation; the idle timeout is far away
        Server server = start(120_000);
        int port = port(server);

        reset();
        try (Socket c = new Socket("127.0.0.1", port)) {
            c.getOutputStream().write("GET /slow HTTP/1.1\r\nHost: x\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
            c.getOutputStream().flush();
            Thread.sleep(2000);
        }
        report("HTTP/1.1, the client closes at 2 s");

        reset();
        long[] bytes = {0};
        String[] last = {""};
        try (Socket c = rawH2(port, "/slow", bytes, last)) {
            Thread.sleep(2000);
        }
        report("HTTP/2, the client closes at 2 s");

        reset();
        try (Socket c = rawH2(port, "/slow", bytes, last)) {
            Thread.sleep(2000);
            synchronized (c.getOutputStream()) {
                frame(c.getOutputStream(), 3, 0, 1, new byte[] {0, 0, 0, 8});   // RST_STREAM, CANCEL
            }
            report("HTTP/2, a raw RST_STREAM at 2 s");
        }

        HttpClient jdk = HttpClient.newBuilder().version(HttpClient.Version.HTTP_2).build();
        HttpResponse<String> warm = jdk.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/health"))
                .build(), HttpResponse.BodyHandlers.ofString());
        HttpResponse<String> warm2 = jdk.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/health"))
                .build(), HttpResponse.BodyHandlers.ofString());
        System.out.println("the JDK's client, cleartext: first request " + warm.version() + ", second "
                + warm2.version());
        reset();
        CompletableFuture<HttpResponse<String>> f = jdk.sendAsync(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/slow")).build(),
                HttpResponse.BodyHandlers.ofString());
        Thread.sleep(2000);
        f.cancel(true);
        report("HTTP/2, the JDK's client cancels at 2 s");
        // the connection lives on: another request on it is answered
        long h0 = System.nanoTime();
        HttpResponse<String> after = jdk.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/health"))
                .build(), HttpResponse.BodyHandlers.ofString());
        System.out.println("  the same client afterwards: /health " + after.statusCode() + " on " + after.version()
                + " in " + (System.nanoTime() - h0) / 1_000_000 + " ms");
        server.stop();

        // ---- stall: 4 MiB to a client that stops taking it; idle timeout 3 s
        server = start(3_000);
        port = port(server);

        reset();
        try (Socket c = new Socket()) {
            c.setReceiveBufferSize(8 * 1024);
            c.connect(new InetSocketAddress("127.0.0.1", port));
            c.getOutputStream().write("GET /big HTTP/1.1\r\nHost: x\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
            c.getOutputStream().flush();
            report("HTTP/1.1, the client reads nothing");
            System.out.println("  the handler had written " + written / 1024 + " KiB");
        }

        reset();
        bytes[0] = 0;
        last[0] = "";
        try (Socket c = rawH2(port, "/big", bytes, last)) {
            report("HTTP/2, the window never opens");
            Thread.sleep(300);
            System.out.println("  the handler had written " + written / 1024 + " KiB; the client had read "
                    + bytes[0] + " bytes of DATA; the server's last word: " + (last[0].isEmpty() ? "none" : last[0]));
        }
        server.stop();
        System.exit(0);
    }
}
