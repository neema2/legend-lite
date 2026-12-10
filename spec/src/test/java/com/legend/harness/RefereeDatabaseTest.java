// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.harness;

import com.legend.testbackend.RefereeBackend;
import com.legend.testplan.RefereeCopy;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The referee runs on the referee's database, legend-engine's own H2 (2.1.214) loaded apart from lite's (2026-11-05):
 * another backend object than the lane's, of the same database. Here since step 9's S7 (2026-11-30), where both halves
 * are reached: the test runner's copy of a seed names the database ({@link RefereeCopy#DATABASE}), the compatibility
 * harness's backend opens it ({@link RefereeBackend#instance}); the test runner's own tests reach no compatibility code.
 */
class RefereeDatabaseTest {

    @Test
    void theRefereesBackendRunsOnTheRefereesDatabase() {
        assertEquals(RefereeCopy.DATABASE, RefereeBackend.instance().type());
    }
}
