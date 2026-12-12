// Jetty 12.1.16's core (jetty-server, jetty-http, jetty-io, jetty-util, slf4j-api) under Bake.java's checks: every limit
// a setting of a class Jetty ships.
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.concurrent.TimeoutException;
import org.eclipse.jetty.http.HttpHeader;
import org.eclipse.jetty.io.Content;
import org.eclipse.jetty.server.Handler;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.HttpConnectionFactory;
import org.eclipse.jetty.server.Request;
import org.eclipse.jetty.server.Response;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.handler.GracefulHandler;
import org.eclipse.jetty.server.handler.QoSHandler;
import org.eclipse.jetty.server.handler.SizeLimitHandler;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.util.thread.QueuedThreadPool;

public final class JettySut implements Bake.Sut {
    private Server server;

    @Override
    public int start(Bake.Settings s, Bake.App app) throws Exception {
        server = new Server(new QueuedThreadPool(s.threads(), s.threads()));
        ServerConnector connector = new ServerConnector(server, 1, 1, new HttpConnectionFactory(new HttpConfiguration()));
        connector.setHost("127.0.0.1");
        connector.setPort(0);
        connector.setIdleTimeout(s.idleMs());                       // a write that makes no progress this long fails
        server.addConnector(connector);
        Handler routes = new Handler.Abstract() {
            @Override
            public boolean handle(Request request, Response response, Callback callback) {
                request.addIdleTimeoutListener(quiet -> false);     // computing is not a failure (HOMEWORK.md 9)
                try {
                    app.handle(new Ex(request, response));
                    callback.succeeded();
                } catch (Throwable failed) {
                    callback.failed(failed);
                }
                return true;
            }
        };
        QoSHandler limit = new QoSHandler(routes);                  // over the limit a request waits, holding no thread
        limit.includePath("/data/*");
        limit.setMaxRequestCount(s.dataLimit());
        SizeLimitHandler size = new SizeLimitHandler(s.maxBody(), -1);
        size.setHandler(limit);
        GracefulHandler graceful = new GracefulHandler();
        graceful.setHandler(size);
        server.setHandler(graceful);
        server.setStopTimeout(s.stopMs());
        server.start();
        return connector.getLocalPort();
    }

    @Override
    public void stop() throws Exception {
        server.stop();
    }

    private record Ex(Request request, Response response) implements Bake.Ex {
        @Override
        public String method() {
            return request.getMethod();
        }

        @Override
        public String path() {
            return request.getHttpURI().getPath();
        }

        @Override
        public String query() {
            return request.getHttpURI().getQuery();
        }

        @Override
        public InputStream body() {
            return Content.Source.asInputStream(request);
        }

        @Override
        public OutputStream begin(int status, long length) throws IOException {
            response.setStatus(status);
            if (length >= 0) {
                response.getHeaders().put(HttpHeader.CONTENT_LENGTH, length);
            }
            return Content.Sink.asOutputStream(response);
        }

        @Override
        public boolean onGone(Runnable then) {
            request.addFailureListener(failure -> {
                if (!(failure instanceof TimeoutException)) {       // an idle period is not a client gone
                    then.run();
                }
            });
            return true;
        }
    }
}
