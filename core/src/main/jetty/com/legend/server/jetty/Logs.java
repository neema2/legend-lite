// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server.jetty;

import org.slf4j.ILoggerFactory;
import org.slf4j.IMarkerFactory;
import org.slf4j.Logger;
import org.slf4j.Marker;
import org.slf4j.event.Level;
import org.slf4j.helpers.BasicMarkerFactory;
import org.slf4j.helpers.LegacyAbstractLogger;
import org.slf4j.helpers.MessageFormatter;
import org.slf4j.helpers.NOPMDCAdapter;
import org.slf4j.spi.MDCAdapter;
import org.slf4j.spi.SLF4JServiceProvider;

import java.util.concurrent.ConcurrentHashMap;

/**
 * WHERE JETTY'S LINES GO (the serving path's step 2, 2026-12-12; the plan's D5): Jetty logs through slf4j's API, and
 * with no backend slf4j prints three warnings and logs nothing. This is the backend, of the module's own and no jar:
 * every line handed to the JDK's {@link System.Logger} of the same name, at the same level, so whoever runs the server
 * sets levels and destinations the JDK's way ({@code java.util.logging}'s configuration, by default: its console
 * handler prints INFO and above on standard error).
 *
 * <p>slf4j finds it by its service file ({@code META-INF/services/org.slf4j.spi.SLF4JServiceProvider} in this
 * module's jar, a row of {@code ServiceLoaderSitesTest.PROVIDERS}; the plan's D5, the user, 2026-12-12: "For logs your
 * pick"): the declared way, which needs nothing set before Jetty's first class is initialized and which a merged
 * jar keeps. The loader's call is slf4j's own; no code of the product looks a provider up. Until then it was named by
 * the system property {@code slf4j.provider}, set by the module's {@code main} and by the transport's own initializer.
 */
public final class Logs implements SLF4JServiceProvider {

    /** The logger a request's one line goes to ({@code JettyTransport}'s request log), at INFO. */
    private static final System.Logger REQUESTS = System.getLogger("com.legend.server.request");

    private final ConcurrentHashMap<String, Logger> loggers = new ConcurrentHashMap<>();
    private final IMarkerFactory markers = new BasicMarkerFactory();
    private final MDCAdapter mdc = new NOPMDCAdapter();

    /** For slf4j's loader, which makes the one its service file names. */
    public Logs() {
    }

    /** {@code java.util.logging}'s own property for its console's line. */
    private static final String FORMAT = "java.util.logging.SimpleFormatter.format";

    /**
     * A record on one line: the time, the level, the logger's name, the message, what was thrown. The JDK's default is
     * two lines, the first naming this class as the caller of every one. For the shipped server's {@link Main} alone
     * (a process of its own), and only where whoever runs it configured no logging themselves: a format, a
     * configuration file or a configuration class named is left as theirs.
     */
    static void oneLine() {
        if (System.getProperty(FORMAT) == null && System.getProperty("java.util.logging.config.file") == null
                && System.getProperty("java.util.logging.config.class") == null) {
            System.setProperty(FORMAT, "%1$tFT%1$tT.%1$tL%1$tz %4$s %3$s: %5$s%6$s%n");
        }
    }

    /** One request's line ({@code JettyTransport}: the method, the path, the status, the bytes, the time). */
    static void request(String line) {
        REQUESTS.log(System.Logger.Level.INFO, line);
    }

    @Override
    public ILoggerFactory getLoggerFactory() {
        return name -> loggers.computeIfAbsent(name, Line::new);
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
        // nothing to set up: a logger is made when it is first asked for
    }

    /** One slf4j logger as the JDK's logger of its name: the level and the words as given, nothing added. */
    private static final class Line extends LegacyAbstractLogger {
        private static final long serialVersionUID = 1L;

        private final transient System.Logger to;

        Line(String name) {
            this.name = name;
            this.to = System.getLogger(name);
        }

        private static System.Logger.Level level(Level level) {
            return switch (level) {
                case ERROR -> System.Logger.Level.ERROR;
                case WARN -> System.Logger.Level.WARNING;
                case INFO -> System.Logger.Level.INFO;
                case DEBUG -> System.Logger.Level.DEBUG;
                case TRACE -> System.Logger.Level.TRACE;
            };
        }

        @Override
        public boolean isTraceEnabled() {
            return to.isLoggable(System.Logger.Level.TRACE);
        }

        @Override
        public boolean isDebugEnabled() {
            return to.isLoggable(System.Logger.Level.DEBUG);
        }

        @Override
        public boolean isInfoEnabled() {
            return to.isLoggable(System.Logger.Level.INFO);
        }

        @Override
        public boolean isWarnEnabled() {
            return to.isLoggable(System.Logger.Level.WARNING);
        }

        @Override
        public boolean isErrorEnabled() {
            return to.isLoggable(System.Logger.Level.ERROR);
        }

        @Override
        protected String getFullyQualifiedCallerName() {
            return Line.class.getName();
        }

        @Override
        protected void handleNormalizedLoggingCall(Level level, Marker marker, String message, Object[] arguments,
                Throwable thrown) {
            String text = arguments == null ? message : MessageFormatter.basicArrayFormat(message, arguments);
            if (thrown == null) {
                to.log(level(level), text);
            } else {
                to.log(level(level), text, thrown);
            }
        }
    }
}
