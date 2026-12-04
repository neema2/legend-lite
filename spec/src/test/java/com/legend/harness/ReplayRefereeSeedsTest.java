// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.harness;

import com.legend.compat.SqlReplayReferee;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The referee's seed of a golden's in-list temp table (the one-seam program's build 1 and its second audit,
 * 2026-12-04): the door carries a date-time list's UTC texts and the connection's zone, and the referee shifts each
 * value that is an instant into that zone; a Year or a year and month in the same list is written as the door wrote
 * it (shifted, {@code 2014} raised a {@code DateTimeParseException}).
 */
class ReplayRefereeSeedsTest {

    @Test
    void aYearInADateTimeListIsSeededAsWrittenAndAnInstantIsShifted() {
        List<String> seeds = ReplayReferee.tempSeeds(List.of(new SqlReplayReferee.TempTable("tempTableForIn_1",
                "datetime", List.of("2014", "2014-02", "2014-02-26T15:00:00", "2014-02-26T15:00:00.123"), "EST")));
        assertEquals(List.of(
                "DROP TABLE IF EXISTS tempTableForIn_1",
                "CREATE LOCAL TEMPORARY TABLE tempTableForIn_1 (ColumnForStoringInCollection TIMESTAMP)",
                "INSERT INTO tempTableForIn_1 VALUES (TIMESTAMP '2014')",
                "INSERT INTO tempTableForIn_1 VALUES (TIMESTAMP '2014-02')",
                "INSERT INTO tempTableForIn_1 VALUES (TIMESTAMP '2014-02-26 10:00:00')",
                "INSERT INTO tempTableForIn_1 VALUES (TIMESTAMP '2014-02-26 10:00:00.123')"), seeds);
    }

    @Test
    void withNoZoneNothingIsShifted() {
        List<String> seeds = ReplayReferee.tempSeeds(List.of(new SqlReplayReferee.TempTable("tempTableForIn_1",
                "datetime", List.of("2014", "2014-02-26T15:00:00"), null)));
        assertEquals(List.of(
                "DROP TABLE IF EXISTS tempTableForIn_1",
                "CREATE LOCAL TEMPORARY TABLE tempTableForIn_1 (ColumnForStoringInCollection TIMESTAMP)",
                "INSERT INTO tempTableForIn_1 VALUES (TIMESTAMP '2014')",
                "INSERT INTO tempTableForIn_1 VALUES (TIMESTAMP '2014-02-26 15:00:00')"), seeds);
    }
}
