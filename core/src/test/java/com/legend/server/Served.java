// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import com.legend.server.jetty.JettyTransport;

import java.io.IOException;
import java.net.InetAddress;
import java.nio.file.Path;
import java.time.Duration;

/**
 * A SERVER ON A SOCKET, FOR A TEST: the server's routes carried by the product's own transport, Jetty's
 * ({@link JettyTransport}), as the shipped binary carries them (the serving path's step 2, 2026-12-12: the core names
 * no transport, so {@link LegendHttpServer} has no constructor that takes a port any more; a test that needs a socket
 * makes its server here, and one that needs none calls the routes through {@link Call}).
 */
final class Served {

    private Served() {
    }

    /** Lite's own routes on {@code port} of {@code bind}, at the default write stall and the standing limits. */
    static LegendHttpServer on(int port, InetAddress bind, LegendHttpServer.Origins origins,
            @com.legend.base.Nullable Path queryStore, String sources) throws IOException {
        return on(port, bind, origins, queryStore, sources, LegendHttpServer.LITE);
    }

    /** {@link #on(int, InetAddress, LegendHttpServer.Origins, Path, String)} with {@code mount}'s modules. */
    static LegendHttpServer on(int port, InetAddress bind, LegendHttpServer.Origins origins,
            @com.legend.base.Nullable Path queryStore, String sources, LegendHttpServer.Mount mount)
            throws IOException {
        return new LegendHttpServer(origins, queryStore, sources, mount,
                JettyTransport.MAKER.at(new Transport.Listen(bind, port, Transport.Listen.DEFAULT_STALL,
                        Transport.Limits.named(null, null, null, null))));
    }

    /** A server and the transport that carries it: for a test that reads the transport's own counts. */
    record Carried(LegendHttpServer server, JettyTransport transport) {
    }

    /** {@code mount}'s modules beside lite's routes on any free port of the loopback interface, a client that accepts
     *  no bytes cut after {@code stall}, at {@code limits}. */
    static Carried on(LegendHttpServer.Mount mount, Duration stall, Transport.Limits limits) throws IOException {
        JettyTransport[] made = new JettyTransport[1];
        Transport.Binder binder = JettyTransport.MAKER
                .at(new Transport.Listen(InetAddress.getLoopbackAddress(), 0, stall, limits));
        LegendHttpServer server = new LegendHttpServer(LegendHttpServer.Origins.LOOPBACK, null,
                LegendHttpServer.NO_SOURCES, mount, (routes, runs, always) -> {
                    made[0] = (JettyTransport) binder.bind(routes, runs, always);
                    return made[0];
                });
        return new Carried(server, made[0]);
    }
}
