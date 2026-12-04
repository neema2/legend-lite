// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.integration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.Compiler;
import com.legend.compat.ServiceTestRunner;
import com.legend.model.ServiceDefinition;
import com.legend.testing.LaneFloor;
import com.legend.testing.Own;
import java.util.List;
import org.junit.jupiter.api.Test;

/** EmbeddedDataKindsTest's service test, run by legend-engine's service test runner (step 9, 2026-11-30: out of the
 *  core's tests; its service is EmbeddedDataKindsTest's). */
@org.junit.jupiter.api.extension.ExtendWith(LaneFloor.class)
class EmbeddedDataKindsServiceTest {

    private static final String SERVICE = EmbeddedDataKindsTest.SERVICE;

    /** A service test whose data is a document for a relational store: refused as not implemented yet, naming the kind
     *  and the store (until B2e a skip, "not provisioned by this runner"). */
    @Test
    void aServiceTestsDataOfAnotherKindIsNotImplementedYet_byName() {
        var ctx = Compiler.compileModel(SERVICE);
        ServiceDefinition svc = Own.model(SERVICE).elements().stream()
                .filter(e -> e instanceof ServiceDefinition)
                .map(e -> (ServiceDefinition) e).findFirst().orElseThrow();
        try (ServiceTestRunner runner = new ServiceTestRunner(ctx, () -> ServiceSessions.of(LaneFloor.backend()),
                ServiceTestRunner.Sessions.FRESH_PER_TEST, LaneFloor.backend().type())) {
            List<ServiceTestRunner.Result> results = runner.run(svc);
            assertEquals(1, results.size(), results.toString());
            ServiceTestRunner.Result r = results.get(0);
            assertEquals(ServiceTestRunner.Status.FAIL, r.status(), r.reason());
            assertTrue(r.reason().contains("ExternalFormat (a document of application/json) data is not implemented yet")
                    && r.reason().contains("local::DB"), r.reason());
        }
    }
}
