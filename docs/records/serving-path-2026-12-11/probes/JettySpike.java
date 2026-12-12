// RECORD (2026-12-11): a streamed answer, a reader that stops reading, and /health meanwhile, on Jetty 12's four core
//   jars and slf4j-api alone (HOMEWORK.md, section 4). Scratch, not built by Bazel:
//   java -cp <jetty-server, jetty-http, jetty-io, jetty-util, slf4j-api + this> JettySpike
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.ByteBuffer;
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
import org.eclipse.jetty.util.thread.VirtualThreadPool;

public class JettySpike {
    static volatile long writeFailedAfterMs = -1;
    static volatile String writeFailure = "";

    public static void main(String[] a) throws Exception {
        Server server = new Server(new VirtualThreadPool());
        HttpConfiguration config = new HttpConfiguration();
        config.setIdleTimeout(5000);
        ServerConnector connector = new ServerConnector(server, new HttpConnectionFactory(config));
        connector.setPort(0);
        server.addConnector(connector);
        server.setHandler(new Handler.Abstract() {
            @Override
            public boolean handle(Request request, Response response, Callback callback) {
                if (request.getHttpURI().getPath().equals("/health")) {
                    response.write(true, ByteBuffer.wrap("ok".getBytes(StandardCharsets.UTF_8)), callback);
                    return true;
                }
                long t0 = System.nanoTime();
                try (OutputStream out = Content.Sink.asOutputStream(response)) {
                    byte[] chunk = new byte[1 << 16];
                    for (int i = 0; i < 8000; i++) {
                        out.write(chunk);
                    }
                    callback.succeeded();
                } catch (Throwable t) {
                    writeFailedAfterMs = (System.nanoTime() - t0) / 1_000_000;
                    Throwable root = t;
                    while (root.getCause() != null) {
                        root = root.getCause();
                    }
                    writeFailure = t.getClass().getSimpleName() + " <- " + root.getClass().getSimpleName() + ": " + root.getMessage();
                    callback.failed(t);
                }
                return true;
            }
        });
        server.start();
        int port = connector.getLocalPort();

        // 1. a whole download: time to the first byte, the whole 524 MB, and the transfer coding
        long t0 = System.nanoTime();
        try (Socket s = new Socket("127.0.0.1", port)) {
            s.getOutputStream().write("GET /big HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
            InputStream in = s.getInputStream();
            byte[] buf = new byte[1 << 16];
            int n = in.read(buf);
            long first = (System.nanoTime() - t0) / 1_000_000;
            String head = new String(buf, 0, Math.min(n, 200), StandardCharsets.ISO_8859_1);
            long total = n;
            while ((n = in.read(buf)) > 0) {
                total += n;
            }
            System.out.println("whole download: first byte " + first + " ms, " + total + " bytes in "
                    + (System.nanoTime() - t0) / 1_000_000 + " ms; chunked="
                    + head.toLowerCase().contains("transfer-encoding: chunked"));
        }

        // 2. a reader that reads 1 KiB and then stops; /health on other connections meanwhile
        try (Socket stalled = new Socket("127.0.0.1", port)) {
            stalled.getOutputStream().write("GET /big HTTP/1.1\r\nHost: x\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
            stalled.getInputStream().read(new byte[1024]);
            long worst = 0;
            for (int i = 0; i < 20 && writeFailedAfterMs < 0; i++) {
                long h0 = System.nanoTime();
                try (Socket h = new Socket("127.0.0.1", port)) {
                    h.getOutputStream().write("GET /health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                    h.getInputStream().readAllBytes();
                }
                worst = Math.max(worst, (System.nanoTime() - h0) / 1_000_000);
                Thread.sleep(500);
            }
            System.out.println("stalled reader: the server's write failed after " + writeFailedAfterMs + " ms (" + writeFailure
                    + "); worst /health meanwhile " + worst + " ms");
        }
        server.stop();
    }
}
