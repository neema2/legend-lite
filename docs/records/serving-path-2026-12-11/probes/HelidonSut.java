// Helidon SE 4.5.7's WebServer (helidon-webserver and the 33 jars it needs) under Bake.java's checks: every limit a
// setting of a class Helidon ships, where it ships one. Each request runs on a virtual thread: Helidon 4 offers no other.
import io.helidon.common.concurrency.limits.FixedLimit;
import io.helidon.http.HeaderNames;
import io.helidon.http.Status;
import io.helidon.webserver.WebServer;
import io.helidon.webserver.http.ServerRequest;
import io.helidon.webserver.http.ServerResponse;
import java.io.InputStream;
import java.io.OutputStream;
import java.time.Duration;

public final class HelidonSut implements Bake.Sut {
    private WebServer server;

    @Override
    public int start(Bake.Settings s, Bake.App app) {
        // Helidon's own limit is a whole listener's (concurrencyLimit); held here around the data routes alone: over
        // it a request waits on its virtual thread
        FixedLimit limit = FixedLimit.builder().permits(s.dataLimit()).queueLength(10_000)
                .queueTimeout(Duration.ofSeconds(60)).fair(true).build();
        server = WebServer.builder()
                .host("127.0.0.1")
                .port(0)
                .maxPayloadSize(s.maxBody())
                .shutdownGracePeriod(Duration.ofMillis(s.stopMs()))
                .connectionOptions(o -> o.readTimeout(Duration.ofMillis(s.idleMs())))   // a socket's one timeout
                .routing(r -> r
                        .any("/data/*", (request, response) -> limit.invoke(() -> {
                            app.handle(new Ex(request, response));
                            return null;
                        }))
                        .any((request, response) -> app.handle(new Ex(request, response))))
                .build()
                .start();
        return server.port();
    }

    @Override
    public void stop() {
        server.stop();
    }

    private record Ex(ServerRequest request, ServerResponse response) implements Bake.Ex {
        @Override
        public String method() {
            return request.prologue().method().text();
        }

        @Override
        public String path() {
            return request.path().path();
        }

        @Override
        public String query() {
            String raw = request.query().rawValue();
            return raw.isEmpty() ? null : raw;
        }

        @Override
        public InputStream body() {
            return request.content().inputStream();
        }

        @Override
        public OutputStream begin(int status, long length) {
            response.status(Status.create(status));
            if (length >= 0) {
                response.header(HeaderNames.CONTENT_LENGTH, String.valueOf(length));
            }
            return response.outputStream();
        }

        @Override
        public boolean onGone(Runnable then) {
            return false;   // no listener for a connection that closed while a handler computes
        }
    }
}
