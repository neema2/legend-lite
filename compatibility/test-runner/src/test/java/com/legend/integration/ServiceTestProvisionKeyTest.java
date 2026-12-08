// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.integration;

import com.legend.testing.LaneFloor;

import com.legend.Compiler;
import com.legend.model.ConnectionDefinition;
import com.legend.model.ServiceDefinition;
import com.legend.compat.ServiceTestRunner;
import com.legend.testing.Own;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Review #15, fixed by rebuild W0.6 push 8: ServiceTestRunner keyed a provisioned CSV by its 32-bit String.hashCode,
 * so two services whose test data differed but collided ("Aa" vs "BB") shared one test runtime and the second ran on
 * the first's rows; the runtime's NAME was a hash of the same key, so under the SHARED policy they also shared a
 * session. Provisions are keyed by value now and runtimes are named by ordinal.
 */
@org.junit.jupiter.api.extension.ExtendWith(LaneFloor.class)
class ServiceTestProvisionKeyTest {

    private static final String CSV_A = "ID,NAME\n1,Aa\n";
    private static final String CSV_B = "ID,NAME\n1,BB\n";

    private static String service(String name, String pattern, String suite, String test, String value) {
        return """
                Service local::%s
                {
                  pattern: '%s';
                  documentation: '';
                  execution: Single
                  {
                    query: |local::P.all()->project(~[name: x | $x.name]);
                    mapping: local::M;
                    runtime: local::RT;
                  }
                  testSuites:
                  [
                    %s:
                    {
                      data:
                      [
                        connections:
                        [
                          c1:
                            Relational
                            #{
                              default.T:
                                'ID,NAME\\n1,%s\\n';
                            }#
                        ]
                      ]
                      tests:
                      [
                        %s:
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
                                    data: '[{"name":"%s"}]';
                                  }#;
                              }#
                          ]
                        }
                      ]
                    }
                  ]
                }
                """.formatted(name, pattern, suite, value, test, value);
    }

    private static final String MODEL = """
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
            """ + service("ServiceA", "/a", "suiteA", "readsA", "Aa")
            + service("ServiceB", "/b", "suiteB", "readsB", "BB");

    private static ServiceTestRunner runner(com.legend.compiler.element.ModelContext ctx) {
        return runner(ctx, ServiceTestRunner.Sessions.FRESH_PER_TEST);
    }

    private static ServiceTestRunner runner(com.legend.compiler.element.ModelContext ctx,
            ServiceTestRunner.Sessions policy) {
        return new ServiceTestRunner(ctx, () -> ServiceSessions.of(LaneFloor.backend()),
                policy, LaneFloor.backend().type());
    }

    private static ServiceDefinition service(String fqn) {
        return Own.model(MODEL).elements().stream()
                .filter(e -> e instanceof ServiceDefinition s && s.qualifiedName().equals(fqn))
                .map(e -> (ServiceDefinition) e)
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("no service " + fqn));
    }

    private static ServiceTestRunner.Result only(List<ServiceTestRunner.Result> results) {
        if (results.size() != 1) {
            throw new IllegalStateException("expected one test result, got " + results);
        }
        return results.get(0);
    }

    @Test
    void collidingCsvHashesDoNotShareATestRuntime() {
        if (CSV_A.equals(CSV_B) || CSV_A.hashCode() != CSV_B.hashCode()) {
            throw new IllegalStateException("the probe needs two different CSVs with one hashCode");
        }
        var ctx = Compiler.compileModel(MODEL);
        ServiceDefinition a = service("local::ServiceA");
        ServiceDefinition b = service("local::ServiceB");
        // control: B's suite passes on a runner that has provisioned nothing else
        try (ServiceTestRunner solo = runner(ctx)) {
            ServiceTestRunner.Result alone = only(solo.run(b));
            if (!alone.pass()) {
                throw new IllegalStateException("control: B alone failed: " + alone.reason());
            }
        }
        try (ServiceTestRunner shared = runner(ctx)) {
            ServiceTestRunner.Result ra = only(shared.run(a));
            if (!ra.pass()) {
                throw new IllegalStateException("control: A failed: " + ra.reason());
            }
            ServiceTestRunner.Result rb = only(shared.run(b));
            // was FAIL: B read A's rows
            assertEquals(ServiceTestRunner.Status.PASS, rb.status(), rb.reason());
            // A again on the same runner: its own runtime is still its own
            assertEquals(ServiceTestRunner.Status.PASS, only(shared.run(a)).status());
        }
    }

    @Test
    void collidingCsvHashesDoNotShareASessionUnderSharedPolicy() {
        var ctx = Compiler.compileModel(MODEL);
        try (ServiceTestRunner shared = runner(ctx, ServiceTestRunner.Sessions.SHARED)) {
            assertEquals(ServiceTestRunner.Status.PASS, only(shared.run(service("local::ServiceA"))).status());
            ServiceTestRunner.Result rb = only(shared.run(service("local::ServiceB")));
            assertEquals(ServiceTestRunner.Status.PASS, rb.status(), rb.reason());
            // two provisionings, two sessions (the runtime name used to be a hash of the key, so one)
            assertEquals(2, shared.sessions().size());
        }
    }

    @Test
    void identicalCsvSharesOneRuntimeAndSession() {
        // two services with the SAME data: sharing is preserved
        String twin = MODEL.replace(service("ServiceB", "/b", "suiteB", "readsB", "BB"),
                service("ServiceB", "/b", "suiteB", "readsB", "Aa"));
        var ctx = Compiler.compileModel(twin);
        ServiceDefinition a = Own.model(twin).elements().stream()
                .filter(e -> e instanceof ServiceDefinition s && s.qualifiedName().equals("local::ServiceA"))
                .map(e -> (ServiceDefinition) e).findFirst().orElseThrow();
        ServiceDefinition b = Own.model(twin).elements().stream()
                .filter(e -> e instanceof ServiceDefinition s && s.qualifiedName().equals("local::ServiceB"))
                .map(e -> (ServiceDefinition) e).findFirst().orElseThrow();
        try (ServiceTestRunner shared = runner(ctx, ServiceTestRunner.Sessions.SHARED)) {
            assertEquals(ServiceTestRunner.Status.PASS, only(shared.run(a)).status());
            assertEquals(ServiceTestRunner.Status.PASS, only(shared.run(b)).status());
            assertEquals(1, shared.sessions().size());
        }
    }

    /**
     * THE M4 GUARD, ON TWO PLANS SINCE 2026-12-08 (the CI clean sheet; the user: "load once upfront", as the corpus runner
     * loads a package's setups as a fixture, reversing the 2026-11-09 decision below that declined a door-level fixture):
     * a suite's data is planned once as the FIXTURE's load, run when a session opens, and a test body's plan carries
     * none of it. So the guard checks both: in the fixture's plan the data is inside a load's steps and nowhere else; in
     * the body's plan it is nowhere. Before: THE M4 GUARD (docs/DATA_IN_THE_PLAN_2026_11_09.md, census row M4, the orchestrator's decision of 2026-11-09: option 1,
     * the upstream-faithful overlay kept -- upstream's own shape, so no divergence; option 2, a door-level fixture, was
     * declined as surface with no gain to the seal): a suite's data, which the harness overlays as a synthetic connection's declared
     * test data exactly as legend-engine's service test runner does, reaches the test plan ONLY inside a load's steps --
     * never in a target's connection description, never in a statement's text.
     */
    @org.junit.jupiter.api.Test
    void aSuitesDataReachesThePlanOnlyAsALoad() {
        String json;
        String fixture;
        try (ServiceTestRunner r = runner(Compiler.compileModel(MODEL))) {
            json = r.planJson(service("local::ServiceA"), "suiteA", "readsA");
            fixture = r.fixtureJson(service("local::ServiceA"), "suiteA", "readsA",
                    com.legend.compat.EngineProjectAudience.INSTANCE.options(true));
        }
        org.junit.jupiter.api.Assertions.assertNotNull(fixture, "the suite's data has a fixture");
        java.util.List<String> where = places(fixture);
        org.junit.jupiter.api.Assertions.assertFalse(where.isEmpty(), "the suite's row is loaded: " + fixture);
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), where.stream()
                .filter(w -> !inLoadSteps(w)).toList(), "the suite's row outside a load's steps: " + fixture);
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), places(json),
                "a body's plan carries none of the suite's data (the fixture loads it): " + json);
    }

    /** Every place the suite's value sits in {@code json}, a plan's JSON ({@link #find}). */
    private static java.util.List<String> places(String json) {
        com.legend.json.Json.Obj plan = (com.legend.json.Json.Obj) com.legend.json.Json.parse(json,
                new com.legend.json.Json.Config(com.legend.executionplan.PlanJson.MAX_DEPTH));
        java.util.List<String> where = new java.util.ArrayList<>();
        find(plan, "", false, where);
        return where;
    }

    /** The same guard under the compatibility edge (the M1 correctness audit's C2, 2026-11-09): the suite's data reaches
     *  the plan as a load and, by digest, in the edge's own record of a seed -- {@code RefereeLoad}, the referee's copy
     *  of the load, its rows a content blob (B2b, 2026-11-11: until then {@code SeedTexts}, texts) -- and nowhere
     *  else. */
    @org.junit.jupiter.api.Test
    void underTheEdgeTheSuitesDataIsALoadAndTheRefereesCopyAlone() {
        String body;
        String json;
        try (ServiceTestRunner r = runner(Compiler.compileModel(MODEL))) {
            com.legend.testdoor.ExecuteOptions recording = com.legend.testdoor.ExecuteOptions.recording(
                    new com.legend.compat.CompatEdge(new com.legend.compat.RawLedger.Recorder(),
                            com.legend.executionplan.DataStores.none()), com.legend.executionplan.DataStores.none());
            body = r.planJson(service("local::ServiceA"), "suiteA", "readsA", recording);
            // the fixture's plan holds the load, and the edge's record of it (2026-12-08: a body's plan holds neither)
            json = java.util.Objects.requireNonNull(r.fixtureJson(service("local::ServiceA"), "suiteA", "readsA", recording));
        }
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), places(body),
                "a body's plan carries none of the suite's data: " + body);
        java.util.List<String> where = places(json);
        org.junit.jupiter.api.Assertions.assertTrue(where.stream().anyMatch(ServiceTestProvisionKeyTest::inLoadSteps),
                json);
        // the edge's record alone beside the loads: its copy's bundle, pinned to that field (the re-audit's small item,
        // 2026-11-09: until then any string under the extensions passed)
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), where.stream()
                .filter(w -> !inLoadSteps(w) && !(w.startsWith("outside:/extensions/byStep/") && w.contains("/content/")))
                .toList(), "the suite's row outside a load's steps and the edge's copy's bundle: " + json);
        org.junit.jupiter.api.Assertions.assertTrue(json.contains("\"refereeLoad\""), "the edge's copy: " + json);
    }

    /** Whether {@code where} (a {@link #find} path) is inside a load node's steps. */
    private static boolean inLoadSteps(String where) {
        return where.startsWith("load:") && where.contains("/steps/");
    }

    /** Every string holding the suite's value ('Aa'), each named by whether it sits inside a load node's steps. */
    private static void find(com.legend.json.Json.Node n, String path, boolean inLoad, java.util.List<String> where) {
        if (n instanceof com.legend.json.Json.Obj o) {
            boolean load = inLoad || "load".equals(o.getStringOr("_type", null));
            o.fields().forEach((k, v) -> find(v, path + "/" + k, load && !k.equals("target"), where));
        } else if (n instanceof com.legend.json.Json.Arr a) {
            for (int i = 0; i < a.items().size(); i++) {
                find(a.items().get(i), path + "/" + i, inLoad, where);
            }
        } else if (n instanceof com.legend.json.Json.Str s && s.value().contains("Aa")) {
            where.add((inLoad ? "load:" : "outside:") + path);
        }
    }
}
