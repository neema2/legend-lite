// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package org.finos.legend.lite.pct;

import java.util.List;

/**
 * THE LANES WHOSE EXPECTED FAILURES ARE NOT PINNED WHOLE YET: the one named residue (the honest-verdicts build's audit,
 * 1g, 2026-12-05; the orchestrator's ruling: "ONE shrink-only named list in one place"). On every other lane an
 * expected failure -- channel A's ({@link WholeFailures}) and channel B's ledger row ({@code channelb.ChannelBLedger})
 * -- is held to its WHOLE message, normalized ({@link WholeFailures#pinned}). A lane on this list keeps legend-pure's
 * own rule, a message that CONTAINS the row's text, and its runs say so by name. The list only shrinks
 * ({@code channelb.ChannelBLedgerTest.theNotPinnedYetListOnlyShrinks}): a lane leaves it when a run of that lane captures its pins (an embedded server's or a
 * cloud lane's session; this container ran DuckDB, lite's rules on DuckDB, H2 and SQLite).
 */
public final class NotPinnedYet {

    private NotPinnedYet() {
    }

    /** The lanes, by {@code PctBackend.name()}. */
    public static final List<String> LANES = List.of("postgres", "mariadb", "mysql", "clickhouse", "trino", "mongodb",
            "databricks", "snowflake", "bigquery");

    /** The lanes of a listed database that ARE pinned whole: lite's own channel B on Postgres (2026-12-06, captured at
     *  its first run; docs/records/build-both-judges-2026-12-06/BUILD.md). Only grows as a lane captures its pins. */
    public static final List<String> PINNED_WHOLE = List.of("postgres-lite");

    /** Whether {@code lane} (a lane name, its door's suffix included) is on the list: its database's name is, and the
     *  lane is not one of {@link #PINNED_WHOLE}. */
    public static boolean has(String lane) {
        String database = lane.contains("-") ? lane.substring(0, lane.indexOf('-')) : lane;
        boolean listed = LANES.contains(database) && !PINNED_WHOLE.contains(lane);
        if (listed) {
            System.out.println("[pct] " + lane + ": expected failures match by containing their text, NOT PINNED WHOLE"
                    + " YET (NotPinnedYet)");
        }
        return listed;
    }
}
