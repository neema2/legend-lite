package com.legend.tools.deps;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.testing.Runfile;
import java.io.IOException;
import java.nio.file.Files;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * CORE STANDS ALONE. {@code //core:core} reaches NO external jar: it speaks
 * {@code java.sql} and the JDK, nothing else. The JDBC drivers are
 * {@code //core:drivers}, a runtime choice for whatever runs core, and they are
 * product jars (tools/deps/jars_table.bzl, fetched by http_jar) and nothing else. Nothing pct,
 * parser-equivalence or spec needs — legend-engine, legend-pure, their BOM, test
 * tooling — can reach the product, because a native image or a WASM build of
 * core carries every jar core reaches.
 *
 * <p>Both closures are Bazel's own answer (genqueries in this package), so this
 * checks the build graph itself, not a description of it. Adding a jar means
 * editing this test in the same change, with the reason.
 */
class CoreClosureTest {

    /** The drivers a running core is given — the product's whole external
     *  surface, and none of it needed to compile or to plan. */
    private static final List<String> DRIVER_JARS = List.of(
            // MongoDB's driver (2026-10-17, docs/MONGODB_PLAN_2026_10_16.md D12): the connector that rides with the
            // drivers compiles against it; four jars, the driver's required closure (tools/deps/jars_table.bzl)
            "bson",
            "bson_record_codec",
            "duckdb_jdbc",
            "h2",
            "mongodb_driver_core",
            "mongodb_driver_sync",
            // 2026-10-03 (Bazel workplan P0-08): the server's Postgres arm (ConnectionResolver opens
            // jdbc:postgresql://) had no driver, so it failed with "No suitable driver" in the server and
            // its deploy jar. 2026-10-05 (docs/BUILD_REBUILD_DESIGN_2026_10_05.md, 5b): the driver alone, without
            // the checker-qual its POM declares: annotations only, ignored at run time when absent.
            "postgresql",
            "sqlite_jdbc");

    /**
     * THE SERVER'S JARS (the serving path's step 1, docs/designs/2026-12-11-serving-path.md, signed off by the user
     * 2026-12-12; "Jetty yes", the same day): Jetty's core, four jars, and the one thing they need, slf4j's API. They
     * are the shipped server's ({@code //core:server}) and no other artifact's: one library names them
     * ({@code //core:jetty_transport}, their one user in tools/deps/jars_table.bzl), core reaches none
     * ({@link #coreReachesNoJarAtAll}), and no planner does ({@link #noPlannerReachesTheServersJars}). A sixth jar
     * here is a design change: it is the user's word, not an edit.
     */
    private static final List<String> SERVER_JARS = List.of(
            "jetty_http",
            "jetty_io",
            "jetty_server",
            "jetty_util",
            "slf4j_api");

    /** The planners' closures (ArrowClosureTest's five: the plan side, the tab's two modules, the native library, the
     *  warehouse's native image): what plans, and never serves. */
    private static final List<String> PLANNER_CLOSURES = List.of("plan_side_closure", "wasm_closure",
            "wasm_engine_closure", "native_closure", "native_image_closure");

    /** The product jars' repositories: @@+product_jars+<name>//jar:jar (tools/deps/jars.bzl makes them). */
    private static final String PRODUCT_JAR = "@@+product_jars+";

    @Test
    void coreReachesNoJarAtAll() throws IOException {
        assertEquals(List.of(), jars("core_closure"),
                "core reaches an external jar — core compiles against the JDK alone;"
                        + " a runtime jar belongs on //core:drivers or the target that runs core");
    }

    @Test
    void theDriversAreProductJarsAndOnlyTheNamedOnes() throws IOException {
        List<String> jars = jars("drivers_closure");
        for (String jar : jars) {
            assertTrue(jar.startsWith(PRODUCT_JAR) && jar.endsWith("//jar:jar"),
                    () -> "a driver is not a product jar (tools/deps/jars_table.bzl): " + jar);
        }
        assertEquals(DRIVER_JARS,
                jars.stream().map(j -> j.substring(PRODUCT_JAR.length(), j.indexOf("//"))).toList(),
                "the drivers changed — edit DRIVER_JARS in the same change, with the reason");
    }

    /** The shipped server's whole external surface: the drivers and the server's five, each a product jar, and no
     *  other jar. */
    @Test
    void theServerReachesTheDriversAndTheServersJarsAndNoOther() throws IOException {
        List<String> jars = jars("server_closure");
        for (String jar : jars) {
            assertTrue(jar.startsWith(PRODUCT_JAR) && jar.endsWith("//jar:jar"),
                    () -> "a jar of the shipped server is not a product jar (tools/deps/jars_table.bzl): " + jar);
        }
        List<String> allowed = new java.util.ArrayList<>(DRIVER_JARS);
        allowed.addAll(SERVER_JARS);
        java.util.Collections.sort(allowed);
        assertEquals(allowed,
                jars.stream().map(j -> j.substring(PRODUCT_JAR.length(), j.indexOf("//"))).toList(),
                "//core:server's jars changed -- they are DRIVER_JARS and SERVER_JARS exactly; a jar added to either"
                        + " is edited here in the same change, with the reason (a server jar: on the user's word)");
    }

    /** No planner reaches a jar of the server's: a tab, a native library or a plan-only consumer carries no network
     *  server. (Core's own closure holds no jar at all, the first test.) */
    @Test
    void noPlannerReachesTheServersJars() throws IOException {
        for (String closure : PLANNER_CLOSURES) {
            List<String> labels = jars(closure);
            assertTrue(labels.stream().anyMatch(l -> l.startsWith("//")),
                    () -> "the " + closure + " query saw no first-party target -- the guard is not looking: " + labels);
            for (String server : SERVER_JARS) {
                assertTrue(labels.stream().noneMatch(l -> l.startsWith(PRODUCT_JAR + server + "//")),
                        () -> closure + " reaches " + server + ", a jar of the server's: only //core:server does"
                                + " (through //core:jetty_transport)");
            }
            assertTrue(labels.stream().noneMatch(l -> l.equals("//core:jetty_transport")),
                    () -> closure + " reaches //core:jetty_transport, the server's transport");
        }
    }

    @Test
    void specReachesNoUpstreamJar() throws IOException {
        List<String> jars = jars("spec_closure");
        assertTrue(!jars.isEmpty(), "the spec closure query returned nothing — the guard is not looking");
        for (String jar : jars) {
            assertTrue(!jar.contains("maven_upstream//:") && !jar.contains("maven_runner//:"),
                    () -> "spec reaches an upstream or engine-runner jar: " + jar
                            + " — spec reads the pinned checkouts as files, never their Java");
        }
    }

    private static List<String> jars(String closure) throws IOException {
        return Files.readAllLines(Runfile.property("closure." + closure)).stream()
                .filter(l -> !l.isBlank())
                .sorted()
                .toList();
    }
}
