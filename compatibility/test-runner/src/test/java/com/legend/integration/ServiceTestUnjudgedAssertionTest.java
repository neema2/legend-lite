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

/** An assertion the service test runner does not judge FAILS, refused by name (census F14, 2026-12-06,
 *  docs/records/build-both-judges-2026-12-06/BUILD.md; until then it was SKIPPED, a test no verdict was given counted
 *  apart from the failures). The control: the same service with an assertion the runner judges passes. */
@org.junit.jupiter.api.extension.ExtendWith(LaneFloor.class)
class ServiceTestUnjudgedAssertionTest {

    private static String model(String contentType) {
        return """
                ###Pure
                Class local::P { name: String[1]; }
                ###Relational
                Database local::DB ( Table T (ID INTEGER PRIMARY KEY, NAME VARCHAR(32)) )
                ###Mapping
                Mapping local::M ( *local::P: Relational { ~mainTable [local::DB] T
                    name: [local::DB] T.NAME } )
                ###Connection
                RelationalDatabaseConnection local::Conn
                { type: DuckDB; specification: DuckDB { }; auth: Test; }
                ###Runtime
                Runtime local::RT
                { mappings: [ local::M ]; connections: [ local::DB: [ c1: local::Conn ] ]; }
                ###Service
                Service local::S
                {
                  pattern: '/s';
                  documentation: '';
                  execution: Single
                  {
                    query: |local::P.all()->project(~[name: x | $x.name]);
                    mapping: local::M;
                    runtime: local::RT;
                  }
                  testSuites:
                  [
                    suite:
                    {
                      data:
                      [
                        connections:
                        [
                          c1:
                            Relational
                            #{
                              default.T:
                                'ID,NAME\\n1,a\\n';
                            }#
                        ]
                      ]
                      tests:
                      [
                        reads:
                        {
                          serializationFormat: PURE_TDSOBJECT;
                          asserts:
                          [
                            rows:
                              EqualToJson
                              #{
                                expected:
                                  ExternalFormat
                                  #{
                                    contentType: '%s';
                                    data: '[{"name":"a"}]';
                                  }#;
                              }#
                          ]
                        }
                      ]
                    }
                  ]
                }
                """.formatted(contentType);
    }

    private static ServiceTestRunner.Result run(String contentType) {
        String model = model(contentType);
        var ctx = Compiler.compileModel(model);
        ServiceDefinition svc = Own.model(model).elements().stream()
                .filter(e -> e instanceof ServiceDefinition)
                .map(e -> (ServiceDefinition) e).findFirst().orElseThrow();
        try (ServiceTestRunner runner = new ServiceTestRunner(ctx, () -> ServiceSessions.of(LaneFloor.backend()),
                ServiceTestRunner.Sessions.FRESH_PER_TEST, LaneFloor.backend().type())) {
            List<ServiceTestRunner.Result> results = runner.run(svc);
            assertEquals(1, results.size(), results.toString());
            return results.get(0);
        }
    }

    /** A session that does not open is the run's failure, outside the test's catch: it reaches the runner's harness
     *  wording, never the test's "execute:" (the backfill audit of 2026-12-07: B1a's N6 had put the session inside the
     *  test's catch, worded through legend-pure's compile message). Both session policies: a fresh session per test,
     *  and the shared session a read-only test opens on first use (the build audit's NIT, 2026-12-07: the fresh one
     *  alone was tested). */
    @Test
    void aSessionThatDoesNotOpenIsTheHarnessesFailure_neverTheTestsExecute() {
        for (ServiceTestRunner.Sessions policy : ServiceTestRunner.Sessions.values()) {
            aSessionThatDoesNotOpenIsTheHarnessesFailure(policy);
        }
    }

    private static void aSessionThatDoesNotOpenIsTheHarnessesFailure(ServiceTestRunner.Sessions policy) {
        String model = model("application/json");
        var ctx = Compiler.compileModel(model);
        ServiceDefinition svc = Own.model(model).elements().stream()
                .filter(e -> e instanceof ServiceDefinition)
                .map(e -> (ServiceDefinition) e).findFirst().orElseThrow();
        try (ServiceTestRunner runner = new ServiceTestRunner(ctx, () -> {
                    throw new IllegalStateException("no session for this test");
                }, policy, LaneFloor.backend().type())) {
            List<ServiceTestRunner.Result> results = runner.run(svc);
            assertEquals(1, results.size(), policy + ": " + results);
            ServiceTestRunner.Result r = results.get(0);
            assertEquals(ServiceTestRunner.Status.FAIL, r.status(), policy + ": " + r.reason());
            assertTrue(r.reason().startsWith("harness: IllegalStateException"), policy + ": " + r.reason());
        }
    }

    @Test
    void anAssertionItJudgesPasses() {
        ServiceTestRunner.Result r = run("application/json");
        assertEquals(ServiceTestRunner.Status.PASS, r.status(), r.reason());
    }

    @Test
    void anAssertionItDoesNotJudgeFailsRefusedByName_neverSkipped() {
        ServiceTestRunner.Result r = run("application/xml");
        assertEquals(ServiceTestRunner.Status.FAIL, r.status(), r.reason());
        assertEquals("refused by name: assertion 'rows': content type 'application/xml' is not judged by this runner",
                r.reason());
    }
}
