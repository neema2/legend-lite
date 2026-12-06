// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.testbackend.TestBackends;

import java.util.List;

import org.junit.jupiter.api.Test;

/** {@link NarrowedStarReferenceTest} on Postgres, the database that folds a bare name to lower case (the embedded
 *  server): before 2026-12-06 its two keyed joins over upper-case columns were refused, "column t1.v does not exist". */
class NarrowedStarReferencePostgresTest {

    @Test
    void aColumnAStarPassedIsReadAsItsSubselectLabelsIt() throws Exception {
        assertEquals(List.of(), NarrowedStarReferenceTest.wrong(TestBackends.of(DatabaseType.Postgres)), "every case");
    }
}
