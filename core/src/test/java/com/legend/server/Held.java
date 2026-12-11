// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

/** Lite's routes for a test, each answer held whole ({@link LiteV1Api.Buffered}): the server streams a streamed
 *  answer's body (the Arrow data path's P0, 2026-12-07); a test reads it as the answer's bytes. */
final class Held {

    private Held() {
    }

    static LiteV1Api.Answer route(String path, String body, LiteV1Planning.Runner runner, LiteV1Api.Models models) {
        LiteV1Api.Buffered whole = new LiteV1Api.Buffered();
        return whole.answer(LiteV1Api.route(path, body, runner, models, whole));
    }
}
