// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server.jetty;

import com.legend.server.LegendHttpServer;

import java.io.IOException;

/**
 * THE SHIPPED SERVER'S MAIN (the serving path's step 2, 2026-12-12; K2's server half, the user's ruling of 2026-11-18:
 * "Product root, edge opt-in"): lite's own server ({@link LegendHttpServer#launch}: its settings, its routes, the
 * module {@code --engine} names and no other), carried by Jetty. It lives here because the core names no transport:
 * this module hands the core its {@link JettyTransport#MAKER} and nothing else.
 */
public final class Main {

    private Main() {
    }

    public static void main(String[] args) throws IOException {
        // first, before a class of Jetty's or slf4j's is initialized: Jetty's lines go to the JDK's own logger
        Logs.install();
        Logs.oneLine();
        LegendHttpServer.launch(args, JettyTransport.MAKER);
    }
}
