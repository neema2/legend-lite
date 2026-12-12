// Tomcat 11.0.30 embedded (tomcat-embed-core, the servlet API inside it, and tomcat-annotations-api) under Bake.java's
// checks: every limit a setting of a class Tomcat ships, where it ships one.
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.apache.catalina.Context;
import org.apache.catalina.connector.Connector;
import org.apache.catalina.connector.Request;
import org.apache.catalina.connector.Response;
import org.apache.catalina.core.StandardService;
import org.apache.catalina.startup.Tomcat;
import org.apache.catalina.valves.SemaphoreValve;

public final class TomcatSut implements Bake.Sut {
    private Tomcat tomcat;

    @Override
    public int start(Bake.Settings s, Bake.App app) throws Exception {
        Logger.getLogger("").setLevel(Level.WARNING);
        String dir = Files.createTempDirectory("tomcat-bake").toString();
        tomcat = new Tomcat();
        tomcat.setBaseDir(dir);
        Connector connector = new Connector("org.apache.coyote.http11.Http11NioProtocol");
        connector.setPort(0);
        connector.setProperty("address", "127.0.0.1");
        connector.setProperty("maxThreads", String.valueOf(s.threads()));
        connector.setProperty("minSpareThreads", String.valueOf(Math.min(s.threads(), 8)));
        connector.setProperty("connectionTimeout", String.valueOf(s.idleMs()));   // a read or a write that waits this long
        if (!Boolean.getBoolean("tomcat.noMaxPost")) {
            connector.setMaxPostSize((int) s.maxBody());                          // (a form's size: see the body check)
        }
        connector.setProperty("maxSwallowSize", String.valueOf(s.maxBody()));
        tomcat.getService().addConnector(connector);
        tomcat.setConnector(connector);
        Context context = tomcat.addContext("", dir);
        Tomcat.addServlet(context, "routes", new HttpServlet() {
            @Override
            protected void service(HttpServletRequest request, HttpServletResponse response) throws IOException {
                try {
                    app.handle(new Ex(request, response));
                } catch (IOException | RuntimeException e) {
                    throw e;
                } catch (Exception e) {
                    throw new IOException(e);
                }
            }
        });
        context.addServletMappingDecoded("/", "routes");
        // over the limit a request waits on the valve's semaphore, on its own thread: Tomcat ships no other wait
        SemaphoreValve limit = new SemaphoreValve() {
            @Override
            public boolean controlConcurrency(Request request, Response response) {
                return request.getRequestURI().startsWith("/data/");
            }
        };
        limit.setConcurrency(s.dataLimit());
        limit.setFairness(true);
        context.getPipeline().addValve(limit);
        ((StandardService) tomcat.getService()).setGracefulStopAwaitMillis(s.stopMs());
        tomcat.start();
        return connector.getLocalPort();
    }

    @Override
    public void stop() throws Exception {
        tomcat.stop();
        tomcat.destroy();
    }

    private record Ex(HttpServletRequest request, HttpServletResponse response) implements Bake.Ex {
        @Override
        public String method() {
            return request.getMethod();
        }

        @Override
        public String path() {
            return request.getRequestURI();
        }

        @Override
        public String query() {
            return request.getQueryString();
        }

        @Override
        public InputStream body() throws IOException {
            return request.getInputStream();
        }

        @Override
        public OutputStream begin(int status, long length) throws IOException {
            response.setStatus(status);
            if (length >= 0) {
                response.setContentLengthLong(length);
            }
            return response.getOutputStream();
        }

        @Override
        public boolean onGone(Runnable then) {
            return false;   // the servlet API tells a blocking servlet nothing until it reads or writes
        }
    }
}
