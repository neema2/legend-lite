// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.testbackend.TestBackends;

import java.util.List;

import org.junit.jupiter.api.Test;

/**
 * {@link MapOfOneTest}'s cases on the embedded Postgres 16 (2026-12-06): a {@code map} over one value is its function
 * over that value, no array and no unnest (until then 868 characters and six SELECTs for {@code $n * 1.1}).
 */
class MapOfOnePostgresTest {

    @Test
    void aMapOverOneValueIsItsFunctionOverThatValue() throws Exception {
        assertEquals(List.of(), MapOfOneTest.wrong(TestBackends.of(DatabaseType.Postgres)), "every case");
    }

    @Test
    void aMapOverAValueDrawnAfreshBindsItOnce() throws Exception {
        assertEquals(List.of(), MapOfOneTest.drawnTwice(TestBackends.of(DatabaseType.Postgres)), "every case");
    }
}
