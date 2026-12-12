// RECORD (2026-12-12): a client that goes away while its query is still running inside the database, before any byte
//   of the answer. Does Jetty 12's core tell the handler, and does a cancel reach DuckDB? (HOMEWORK.md, section 8.)
//   Jetty's four core jars, slf4j-api and DuckDB's JDBC driver alone. Scratch, not built by Bazel; one JVM a mode
//   (a mode whose query is not cancelled leaves it running):
//   java --enable-native-access=ALL-UNNAMED -cp <jetty-server, jetty-http, jetty-io, jetty-util, slf4j-api,
//        duckdb_jdbc + this> CancelSpike listener|watch|none
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.eclipse.jetty.io.EndPoint;
import org.eclipse.jetty.io.SocketChannelEndPoint;
import org.eclipse.jetty.server.Handler;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.HttpConnectionFactory;
import org.eclipse.jetty.server.Request;
import org.eclipse.jetty.server.Response;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.util.thread.QueuedThreadPool;

public class CancelSpike {
    /** A query DuckDB works on for a long time before its one row. */
    static final String SLOW = "SELECT sum(hash(i) % 7) FROM range(400000000000) t(i)";

    static volatile long listenerAtMs = -1;
    static volatile long watchAtMs = -1;
    static volatile long queryEndedAtMs = -1;
    static volatile String queryEnd = "";
    static volatile String mode = "";
    static volatile CountDownLatch done = new CountDownLatch(1);
    static volatile long t0;

    static long ms() {
        return (System.nanoTime() - t0) / 1_000_000;
    }

    public static void main(String[] a) throws Exception {
        QueuedThreadPool pool = new QueuedThreadPool(16);
        Server server = new Server(pool);
        HttpConfiguration config = new HttpConfiguration();
        config.setIdleTimeout(600_000);
        ServerConnector connector = new ServerConnector(server, new HttpConnectionFactory(config));
        connector.setPort(0);
        server.addConnector(connector);
        Selector watch = Selector.open();
        server.setHandler(new Handler.Abstract() {
            @Override
            public boolean handle(Request request, Response response, Callback callback) throws Exception {
                if (request.getHttpURI().getPath().equals("/health")) {
                    response.write(true, ByteBuffer.wrap("ok".getBytes(StandardCharsets.UTF_8)), callback);
                    return true;
                }
                try (Connection c = DriverManager.getConnection("jdbc:duckdb:"); Statement s = c.createStatement()) {
                    // (1) Jetty's own listener for a failed request
                    request.addFailureListener(failure -> {
                        listenerAtMs = ms();
                        if (mode.equals("listener")) {
                            cancel(s);
                        }
                    });
                    // (2) our own watch of the connection's channel: readable while the answer is owed means the
                    // client closed (or pipelined, which no client of ours does)
                    SelectionKey key = null;
                    Thread watcher = null;
                    if (mode.equals("watch")) {
                        EndPoint ep = request.getConnectionMetaData().getConnection().getEndPoint();
                        SocketChannel ch = (SocketChannel) ((SocketChannelEndPoint) ep).getChannel();
                        SelectionKey k = ch.register(watch, SelectionKey.OP_READ);
                        key = k;
                        watcher = Thread.ofPlatform().daemon(true).start(() -> {
                            try {
                                while (k.isValid()) {
                                    if (watch.select(100) > 0 && k.isValid() && k.isReadable()) {
                                        watchAtMs = ms();
                                        cancel(s);
                                        return;
                                    }
                                    watch.selectedKeys().clear();
                                }
                            } catch (Exception e) {
                                // the key was cancelled: the handler ended
                            }
                        });
                    }
                    try (ResultSet r = s.executeQuery(SLOW)) {
                        r.next();
                        queryEnd = "finished: " + r.getObject(1);
                    } catch (Exception e) {
                        queryEnd = "failed: " + e.getClass().getSimpleName() + ": "
                                + String.valueOf(e.getMessage()).lines().findFirst().orElse("");
                    } finally {
                        queryEndedAtMs = ms();
                        if (key != null) {
                            key.cancel();
                            watch.selectNow();
                        }
                    }
                    try (OutputStream out = org.eclipse.jetty.io.Content.Sink.asOutputStream(response)) {
                        out.write(queryEnd.getBytes(StandardCharsets.UTF_8));
                        callback.succeeded();
                    } catch (Throwable t) {
                        callback.failed(t);
                    }
                } finally {
                    done.countDown();
                }
                return true;
            }
        });
        server.start();
        int port = connector.getLocalPort();

        for (String m : a.length > 0 ? a : new String[] {"listener", "watch", "none"}) {
            mode = m;
            listenerAtMs = watchAtMs = queryEndedAtMs = -1;
            queryEnd = "";
            done = new CountDownLatch(1);
            t0 = System.nanoTime();
            long closedAt;
            try (Socket client = new Socket()) {
                client.connect(new InetSocketAddress("127.0.0.1", port));
                byte[] body = "{}".getBytes(StandardCharsets.UTF_8);
                client.getOutputStream().write(("POST /slow HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n"
                        + "Content-Length: " + body.length + "\r\n\r\n{}").getBytes(StandardCharsets.UTF_8));
                client.getOutputStream().flush();
                Thread.sleep(2000);          // the query is running; nothing has been answered
                closedAt = ms();
            }                                 // the client closes its connection
            // "none" would run for minutes: give each mode 20 s, then stop the query from here to move on
            boolean ended = done.await(20, TimeUnit.SECONDS);
            long health = -1;
            if (!ended) {
                long h0 = System.nanoTime();
                try (Socket h = new Socket("127.0.0.1", port)) {
                    h.getOutputStream().write("GET /health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
                            .getBytes(StandardCharsets.UTF_8));
                    h.getInputStream().readAllBytes();
                }
                health = (System.nanoTime() - h0) / 1_000_000;
            }
            System.out.printf("mode=%-8s client closed at %d ms; Jetty's failure listener %s; the channel's watch %s;"
                    + " the query %s%s%n", m, closedAt,
                    listenerAtMs < 0 ? "never fired (20 s)" : "fired at " + listenerAtMs + " ms",
                    m.equals("watch") ? (watchAtMs < 0 ? "never fired" : "fired at " + watchAtMs + " ms") : "not set",
                    ended ? "ended at " + queryEndedAtMs + " ms (" + queryEnd + ")"
                          : "was still running 20 s after the client left",
                    health < 0 ? "" : "; /health meanwhile " + health + " ms");
            if (!ended) {
                break;   // the query of this mode is still running in this JVM: the later modes run in a JVM of their own
            }
        }
        System.exit(0);
    }

    static void cancel(Statement s) {
        try {
            s.cancel();
        } catch (Exception e) {
            System.out.println("cancel failed: " + e);
        }
    }
}
