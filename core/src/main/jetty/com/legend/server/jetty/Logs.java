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
 * <p>slf4j finds it by the system property {@code slf4j.provider}, which {@link #install} sets before the first class
 * of Jetty's is initialized ({@link Main}, and {@link JettyTransport}'s own initializer for whoever makes a transport
 * without the main): slf4j loads the class the property names. No service file names it, so no service loader's site
 * is added (the service file is the other answer, and the user's to choose: D5). A provider someone else names in that
 * property is left as theirs.
 */
public final class Logs implements SLF4JServiceProvider {

    /** slf4j's own property for a provider named outright ({@code LoggerFactory.PROVIDER_PROPERTY_KEY}). */
    private static final String PROVIDER = "slf4j.provider";

    /** slf4j's own property for how much it says about itself: without it, one line a process that it took the
     *  provider {@link #PROVIDER} names. */
    private static final String VERBOSITY = "slf4j.internal.verbosity";

    /** The logger a request's one line goes to ({@code JettyTransport}'s request log), at INFO. */
    private static final System.Logger REQUESTS = System.getLogger("com.legend.server.request");

    private final ConcurrentHashMap<String, Logger> loggers = new ConcurrentHashMap<>();
    private final IMarkerFactory markers = new BasicMarkerFactory();
    private final MDCAdapter mdc = new NOPMDCAdapter();

    /** For slf4j, which makes one by its name. */
    public Logs() {
    }

    /** This provider named to slf4j, unless one is named already. Called before any class of Jetty's is initialized. */
    static void install() {
        if (System.getProperty(PROVIDER) == null) {
            System.setProperty(PROVIDER, Logs.class.getName());
            if (System.getProperty(VERBOSITY) == null) {
                System.setProperty(VERBOSITY, "WARN");
            }
        }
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
