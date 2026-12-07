// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.result.Output;

import java.io.Writer;

/** PLANTED (OneSeamScoreboardTest's writer-choices bite, build G2, 2026-12-07): a class pinned at one choice of writer
 *  that makes a second, so the measure must see two. */
public final class PlantedWriterChoices {

    private PlantedWriterChoices() {
    }

    static Output first(Writer out) {
        return new Output.Csv(out);
    }

    static Output second(Writer out) {
        return new Output.JsonRows(out);
    }
}
