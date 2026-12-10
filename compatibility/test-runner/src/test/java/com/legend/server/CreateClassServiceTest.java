// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.database.Databases;
import com.legend.compat.ServiceTestRunner;
import com.legend.model.ServiceDefinition;
import com.legend.testbackend.TestBackends;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** CreateClassTest's sample rows read by a service over the made class, its test's data the sample, run by
 *  legend-engine's service test runner (step 9, 2026-11-30: out of the core's tests; the class it makes is
 *  CreateClassTest's, its helpers read from there). */
class CreateClassServiceTest {

    @Test
    @DisplayName("the sample rows load as a service test's data, and a service over the class reads them")
    void theSampleRowsLoadAsAServiceTestsData() {
        Map<String, Object> a = CreateClassTest.make("", CreateClassTest.TAB, CreateClassTest.QUERY, "Trade",
                CreateClassTest.KEYED + ", " + CreateClassTest.WHERE);
        // a service over the class, its test's data the sample: run by lite's service test runner on DuckDB
        String model = CreateClassTest.project(a) + """
                ###Service
                Service trades::Check
                {
                  pattern: '/check';
                  documentation: '';
                  execution: Single
                  {
                    query: |%s;
                    mapping: trades::mapping::Model;
                    runtime: trades::runtime::Browser;
                  }
                  testSuites:
                  [
                    sample:
                    {
                      data:
                      [
                        connections:
                        [
                          browser:
                            Reference
                            #{
                              trades::data::Trades_2Sample
                            }#
                        ]
                      ]
                      tests:
                      [
                        rows:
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
                                    contentType: 'application/json';
                                    data: '[{"trade_id":1,"region":"EMEA","Trade Note":"first, of two","notional":150.50,\
                "big":true},{"trade_id":3,"region":"AMER","Trade Note":null,"notional":300,"big":true}]';
                                  }#;
                              }#
                          ]
                        }
                      ]
                    }
                  ]
                }
                """.formatted(CreateClassTest.made(a).get("query"));
        ServiceDefinition service = com.legend.testing.Own.model(model).elements().stream()
                .filter(e -> e instanceof ServiceDefinition s && s.qualifiedName().equals("trades::Check"))
                .map(e -> (ServiceDefinition) e).findFirst().orElseThrow();
        List<ServiceTestRunner.Result> results = new ServiceTestRunner(com.legend.Compiler.compileModel(model),
                TestBackends.platform()::openSession, ServiceTestRunner.Sessions.FRESH_PER_TEST,
                Databases.PLATFORM).run(service);
        assertEquals(1, results.size(), results.toString());
        assertTrue(results.get(0).pass(), results.toString());
    }
}
