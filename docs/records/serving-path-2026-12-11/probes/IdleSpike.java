// RECORD (2026-12-12): does Jetty 12's idle timeout cut a request whose handler is still computing (no byte read or
// written), as it cuts a reader that stopped reading? Idle timeout 3 s; the handler works 8 s, then answers.
// With "gap" the handler writes and flushes a first batch, computes 8 s, then writes the rest: a quiet period
// between two writes. Mode "strict" is the mistake to avoid: an idle listener that answers "not idle" only before
// the first write. Jetty's four core jars and slf4j-api alone (HOMEWORK.md, section 9). Scratch, not built by Bazel:
//   java -cp <jetty-server, jetty-http, jetty-io, jetty-util, slf4j-api + this> IdleSpike <mode> [gap]
//   mode: plain | listener | bare | strict
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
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

public class IdleSpike {
    public static void main(String[] a) throws Exception {
        boolean listener = a.length > 0 && a[0].equals("listener");
        boolean bare = a.length > 0 && a[0].equals("bare");   // no listener of either kind
        boolean strict = a.length > 0 && a[0].equals("strict");   // "not idle" before the first write alone
        boolean gap = a.length > 1 && a[1].equals("gap");     // a first batch, 8 s of computing, the rest
        boolean[] wrote = {false};
        Server server = new Server(new QueuedThreadPool(16));
        HttpConfiguration config = new HttpConfiguration();
        ServerConnector connector = new ServerConnector(server, new HttpConnectionFactory(config));
        connector.setPort(0);
        connector.setIdleTimeout(3_000);
        server.addConnector(connector);
        long[] t0 = {0};
        server.setHandler(new Handler.Abstract() {
            @Override
            public boolean handle(Request request, Response response, Callback callback) throws Exception {
                if (listener || strict) {
                    // false: this idle period is not a failure; ask again after the next one
                    request.addIdleTimeoutListener(timeout -> {
                        boolean failure = strict && wrote[0];
                        System.out.printf("  idle listener called at %d ms, answers %b%n", ms(t0[0]), failure);
                        return failure;
                    });
                }
                if (!bare) {
                    request.addFailureListener(failure -> System.out.printf("  failure listener at %d ms: %s%n",
                            ms(t0[0]), failure));
                }
                OutputStream first = null;
                if (gap) {
                    first = Content.Sink.asOutputStream(response);
                    first.write("batch one;".getBytes(StandardCharsets.UTF_8));
                    first.flush();
                    wrote[0] = true;
                    System.out.printf("  handler wrote and flushed its first batch at %d ms%n", ms(t0[0]));
                }
                Thread.sleep(8_000);                      // the query computes; nothing is read or written
                try (OutputStream out = first != null ? first : Content.Sink.asOutputStream(response)) {
                    out.write("the answer".getBytes(StandardCharsets.UTF_8));
                    out.close();
                    callback.succeeded();
                    System.out.printf("  handler wrote its answer at %d ms%n", ms(t0[0]));
                } catch (Throwable t) {
                    System.out.printf("  handler's write failed at %d ms: %s%n", ms(t0[0]), t);
                    callback.failed(t);
                }
                return true;
            }
        });
        server.start();
        t0[0] = System.nanoTime();
        try (Socket client = new Socket("127.0.0.1", connector.getLocalPort())) {
            client.getOutputStream().write("POST /q HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\n\r\n{}"
                    .getBytes(StandardCharsets.UTF_8));
            client.getOutputStream().flush();
            InputStream in = client.getInputStream();
            byte[] buf = new byte[4096];
            StringBuilder got = new StringBuilder();
            int n;
            long first = -1;
            try {
                while ((n = in.read(buf)) > 0) {
                    if (first < 0) {
                        first = ms(t0[0]);
                    }
                    got.append(new String(buf, 0, n, StandardCharsets.UTF_8));
                    if (got.toString().endsWith("0\r\n\r\n")) {
                        break;   // the chunked body's terminal chunk
                    }
                }
            } catch (Exception e) {
                got.append("<read failed: ").append(e).append('>');
            }
            String status = got.toString().lines().findFirst().orElse("<nothing: the connection closed>");
            System.out.printf("mode=%s%s: client's first byte at %d ms, done at %d ms: %s; body has the answer: %b%n",
                    a.length > 0 ? a[0] : "plain", gap ? " gap" : "", first, ms(t0[0]), status,
                    got.toString().contains("the answer") && (!gap || got.toString().contains("batch one;")));
        }
        server.stop();
        System.exit(0);
    }

    static long ms(long t0) {
        return (System.nanoTime() - t0) / 1_000_000;
    }
}
