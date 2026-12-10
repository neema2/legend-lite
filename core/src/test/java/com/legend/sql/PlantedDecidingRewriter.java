// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.sql;

/**
 * L-B's planted rewriter (EdgeOnlyDataTest.theGuardBites, 2026-11-18, train 18): a {@link SqlRewriter} reading one
 * component to decide -- a product use, as EnumValueTables reads a plan parameter's kind -- and another only to rebuild
 * the record -- a copy. Read as bytecode alone; nothing runs it.
 */
public final class PlantedDecidingRewriter extends SqlRewriter {

    /** A decision: the flag read, no record made. */
    public static boolean decides(PlantedEdgeOnlyMir.Ruled r) {
        return r.flag().isEmpty();
    }

    /** A make from nothing: no instance read (piece 2A's build, 2026-12-05). */
    public static PlantedEdgeOnlyMir.Node fresh() {
        return new PlantedEdgeOnlyMir.Fresh();
    }

    /** A make of what was read: the instance tested, then made again (a copy). */
    public static PlantedEdgeOnlyMir.Node rebuilt(PlantedEdgeOnlyMir.Node n) {
        return n instanceof PlantedEdgeOnlyMir.Rebuilt ? new PlantedEdgeOnlyMir.Rebuilt() : n;
    }

    /** A make of what a pattern switch matched (a copy), as {@code UnqualifyPivotArgs} rebuilds a row order. */
    public static PlantedEdgeOnlyMir.Node switched(PlantedEdgeOnlyMir.Node n) {
        return switch (n) {
            case PlantedEdgeOnlyMir.Switched ignored -> new PlantedEdgeOnlyMir.Switched();
            default -> n;
        };
    }

    /** A rebuild: both read to make the record again. */
    public static PlantedEdgeOnlyMir.Ruled rebuild(PlantedEdgeOnlyMir.Ruled r) {
        return new PlantedEdgeOnlyMir.Ruled(r.flag(), r.copied());
    }
}
