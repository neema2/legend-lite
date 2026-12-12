// Undertow 2.4.4's core (undertow-core and the ten jars it needs: XNIO's two, jboss-logging, jboss-threads,
// wildfly-common, wildfly-client-config, smallrye-common's four) under Bake.java's checks: every limit a setting of a
// class Undertow ships.
import io.undertow.Undertow;
import io.undertow.UndertowOptions;
import io.undertow.server.HttpHandler;
import io.undertow.server.HttpServerExchange;
import io.undertow.server.handlers.BlockingHandler;
import io.undertow.server.handlers.GracefulShutdownHandler;
import io.undertow.server.handlers.PathHandler;
import io.undertow.server.handlers.RequestLimit;
import io.undertow.server.handlers.RequestLimitingHandler;
import io.undertow.util.Headers;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import org.xnio.Options;

public final class UndertowSut implements Bake.Sut {
    private Undertow server;
    private GracefulShutdownHandler graceful;
    private int stopMs;

    @Override
    public int start(Bake.Settings s, Bake.App app) throws Exception {
        stopMs = s.stopMs();
        HttpHandler routes = exchange -> app.handle(new Ex(exchange));
        PathHandler paths = new PathHandler(new BlockingHandler(routes));
        // over the limit a request waits in the limit's queue, on no worker thread
        paths.addPrefixPath("/data", new RequestLimitingHandler(new RequestLimit(s.dataLimit(), 10_000),
                new BlockingHandler(routes)));
        graceful = new GracefulShutdownHandler(paths);
        Undertow.Builder builder = Undertow.builder()
                .addHttpListener(0, "127.0.0.1")
                .setIoThreads(1)
                .setWorkerThreads(s.threads())
                .setServerOption(UndertowOptions.MAX_ENTITY_SIZE, s.maxBody())
                .setHandler(graceful);
        String stall = System.getProperty("undertow.stall", "write");
        if (stall.contains("idle")) {
            builder.setServerOption(UndertowOptions.IDLE_TIMEOUT, s.idleMs());
        }
        if (stall.contains("write")) {
            builder.setSocketOption(Options.WRITE_TIMEOUT, s.idleMs());
        }
        server = builder.build();
        server.start();
        return ((InetSocketAddress) server.getListenerInfo().get(0).getAddress()).getPort();
    }

    @Override
    public void stop() throws Exception {
        graceful.shutdown();
        graceful.awaitShutdown(stopMs);
        server.stop();
    }

    private record Ex(HttpServerExchange exchange) implements Bake.Ex {
        @Override
        public String method() {
            return exchange.getRequestMethod().toString();
        }

        @Override
        public String path() {
            return exchange.getRequestPath();
        }

        @Override
        public String query() {
            return exchange.getQueryString().isEmpty() ? null : exchange.getQueryString();
        }

        @Override
        public InputStream body() {
            return exchange.getInputStream();
        }

        @Override
        public OutputStream begin(int status, long length) {
            exchange.setStatusCode(status);
            if (length >= 0) {
                exchange.getResponseHeaders().put(Headers.CONTENT_LENGTH, length);
            }
            return exchange.getOutputStream();
        }

        @Override
        public boolean onGone(Runnable then) {
            exchange.getConnection().addCloseListener(connection -> then.run());
            return true;
        }
    }
}
