"""THE PRODUCT'S JARS, the table: the third-party jars our programs run with, each fetched by http_jar (jars.bzl).

docs/BUILD_REBUILD_DESIGN_2026_10_05.md, section 5b. These are leaf jars: each is a JDBC driver with no dependency it
needs at run time, or one of a small closure listed whole (MongoDB's driver, four jars; the server's Jetty, five), so
no Maven resolution is wanted. rules_jvm_external
stays for the pools that resolve trees (pools.bzl): upstream, the engine runner, TeaVM, test tooling and compiler
plugins.

JARS is the one source of truth. The product_jars extension (jars.bzl) makes the repositories, pools.bzl's
check_pool_use limits who may use each, and //tools/guards' classpath report reads each jar's coordinate (G11).
Bumping a jar is one edit here: the coordinate, and the sha256 of the new file. Adding a user is a reviewed edit
here, with the reason. This file is data, so a BUILD file that checks its users (pools.bzl) loads no repository rule.
"""

# name -> struct(coordinate, sha256, users): users are packages, or single targets "package:name".
JARS = {
    # core's DuckDB, through JDBC: //core:drivers, and //core:duckdb_cells compiles its cell types against it.
    # 1.4.4.0 until 2026-10-29: 1.5.0 answered zero rows for the first() lowering's LIMIT shape (duckdb/duckdb#21160,
    # docs/SESSION_HANDOFF_2026_09_02.md). Bumped to 1.5.6.0 on the user's ask (the result boundary program, D60): the
    # LIMIT shapes answer correctly there (probes/duckdb_1_5_6.txt), and ASOF LEFT JOIN keeps its left rows against a
    # derived table the planner proves empty, where 1.4.4 dropped them (register S126); the whole chain measured.
    # tools/engine-runner added 2026-11-19 (CP-9 of docs/records/compat-program-plan-2026-11-19.md, RULED by the user
    # ~10:45 UTC: "yes to 1-5", item 4, the per-push checks and the oracle's entry): the legend-engine oracle's
    # batteries read the DuckDB file legend-engine seeded (its own 1.3.0) with lite's 1.5.6, and seed lite's own file
    # from the same statements, so both sides answer from the same rows (H7). Test tooling only: every target there is
    # testonly.
    "duckdb_jdbc": struct(
        coordinate = "org.duckdb:duckdb_jdbc:1.5.6.0",
        sha256 = "04ae3375d7c40dc88dc9bf0014b82ba5e66715564584af4e3abea39c7ba144d3",
        users = ["core", "spec", "tools/engine-runner"],
    ),
    # THE WAREHOUSE's DuckDB (docs/WAREHOUSE_W1_DESIGN_2026_09_26.md): 1.5.x for chunked fetching and host functions.
    # The warehouse loads its native library through FFM (//warehouse:duckdb_library extracts it). It moves ahead of
    # core's 1.4.4, which upgrades in its own leg.
    "duckdb_jdbc_warehouse": struct(
        coordinate = "org.duckdb:duckdb_jdbc:1.5.5.1",
        sha256 = "22343dd258db1b0b51d37afc776c8dff5b19282829fa5b47f7d5d6fe02b3377a",
        # datacube's one use, the catalog-facts generator, went with DataCube's TypeScript model writer (2026-10-08)
        users = ["warehouse"],
    ),
    # lite's ONE H2 (the user, 2026-11-05: "I want latest version of H2"): core, the corpus and PCT's H2 lane. 2.5.252,
    # released 2026-09-26. Until then core and the corpus ran 2.1.214 and PCT's lane 2.4.240 (h2_modern, deleted).
    "h2": struct(
        coordinate = "com.h2database:h2:2.5.252",
        sha256 = "90b11dc413da82070ef15fc943282c1408e6ffd34fa68998335fea8603b5ff20",
        users = ["core", "pct"],
    ),
    # legend-engine's own H2 (its root POM's h2.version), for the test harness's REPLAY REFEREE alone: the referee stands
    # in for the engine's database when it replays the engine's golden SQL (the user, 2026-11-05: "Engine's 2.1.214,
    # isolated"). Never on a classpath -- a file every test JVM and corpus pass is handed by path, loaded through a class
    # loader of its own (testbackend/EngineH2Referee), so lite's 2.5.252 and it never meet.
    "h2_engine": struct(
        coordinate = "com.h2database:h2:2.1.214",
        sha256 = "d623cdc0f61d218cf549a8d09f1c391ff91096116b22e2475475fce4fbe72bd0",
        users = ["tools/junit", "spec"],
    ),
    # The server's Postgres arm (ConnectionResolver: jdbc:postgresql://). 42.7.13, released 2026-07-06.
    # Its POM declares checker-qual (annotations only) and waffle-jna (optional: Windows single sign-on). Neither is
    # fetched: annotations whose classes are missing are ignored at run time, and the Postgres tests prove it.
    # testing (2026-10-26): EmbeddedPostgres creates pgcrypto through a client connection once its server is up, and
    # the driver is that client on every JVM that starts the server (the warehouse's live tests carry no other).
    "postgresql": struct(
        coordinate = "org.postgresql:postgresql:42.7.13",
        sha256 = "6e0e4cc2d8cae902084f8a2b18728b073a6fd9d1f87c9d8bff8f298c18185b93",
        users = ["core", "testing"],
    ),
    # THE CLOUD PCT LANES' drivers (docs/CLOUD_BACKENDS_PCT_2026_10_11.md): the PCT suites on Databricks, Snowflake
    # and BigQuery, on real accounts. Test-only until the server opens those databases; each is one self-contained
    # jar (Snowflake's and Databricks' POMs declare no dependency; BigQuery's is its shaded "all" jar). Apache-2.0,
    # each checked against Maven Central's sha1 on 2026-10-11.
    # 2026-11-13 (the separation stream's item 4): core too, for one manual probe alone,
    # //core:identifier_escaping_cloud_probe -- the dialects' identifier escaping asked of a live Databricks and
    # Snowflake, its class beside the escaping tests it extends (core's dialect tests); no other core target names them.
    "databricks_jdbc": struct(
        coordinate = "com.databricks:databricks-jdbc:3.4.3",
        sha256 = "191917c5a45629d33f4734ff599f9a4d4f4bdfc82f159ed7dc9f2b285a1d35d2",
        users = ["core", "pct"],
    ),
    "snowflake_jdbc": struct(
        coordinate = "net.snowflake:snowflake-jdbc:4.4.0",
        sha256 = "eeabc114d2fd429365f8bdde0cb5dd00f0cf529b22aab754751bab1b09fc65c0",
        # core: the manual //core:ts_island_snowflake_test, ts_replay_snowflake_test and ts_documents_snowflake_test,
        # the #TS island, the gallery's replay and the documents' examples on a real account
        # (docs/TS_DECISIONS_2026_11_07.md items 9, 9b and 10, 2026-11-07); and the manual
        # //core:identifier_escaping_cloud_probe (2026-11-13, the separation stream's item 4: databricks_jdbc's note)
        users = ["core", "pct"],
    ),
    # group:artifact:version:classifier -- the shaded jar; the plain one declares 109 runtime dependencies
    "bigquery_jdbc": struct(
        coordinate = "com.google.cloud:google-cloud-bigquery-jdbc:1.6.0:all",
        sha256 = "b9d3368ae2d48721a053734745b2ef4d1cdf62f7e704e4d8a41b2a7126ca80a6",
        # core (2026-11-15, PR #104's fix round, the orchestrator's request): the manual //core:product_raise_probe,
        # the product's raise text measured on a real BigQuery account
        users = ["core", "pct"],
    ),
    # THE MARIADB PCT LANES' driver (docs/CLOUD_BACKENDS_PCT_2026_10_11.md §13): MariaDB Connector/J, which also
    # speaks to MySQL servers. Test-only; one jar, every POM dependency optional or provided. LGPL-2.1-or-later (a
    # test's runtime dependency, never shipped). Checked against Maven Central's sha1 on 2026-10-11.
    "mariadb_jdbc": struct(
        coordinate = "org.mariadb.jdbc:mariadb-java-client:3.5.10",
        sha256 = "919b8c1c771d9ee3465811462f242c9543ab401e140c64988ddbf1d8abcb18b2",
        # core: //core:data_source_servers_test, a data: source on each embedded server (2026-11-11, the user: JSON on
        # every database); a test's runtime dependency, never shipped
        users = ["core", "pct"],
    ),
    # Trino's JDBC driver (2026-10-12, docs/CLOUD_BACKENDS_PCT_2026_10_11.md §18): the PCT Trino lanes' sessions on the
    # embedded server (@embedded_trino). Test-only; one shaded jar with no dependencies. Apache-2.0. Checked against
    # Maven Central's sha1 on 2026-10-12.
    "trino_jdbc": struct(
        coordinate = "io.trino:trino-jdbc:483",
        sha256 = "518062369fdfa937b35f11aa45276daa31cccaaad3c8c05eb51e674e23a419e3",
        # core: //core:data_source_servers_test, a data: source on each embedded server (2026-11-11, the user: JSON on
        # every database); a test's runtime dependency, never shipped
        users = ["core", "pct"],
    ),
    # ClickHouse's JDBC driver (2026-10-12, docs/CLOUD_BACKENDS_PCT_2026_10_11.md §19): the PCT ClickHouse lanes'
    # sessions on the embedded server (@embedded_clickhouse), over its HTTP port. Test-only;
    # group:artifact:version:classifier -- the shaded jar with every dependency inside. Apache-2.0. Checked against
    # Maven Central's sha1 on 2026-10-12.
    "clickhouse_jdbc": struct(
        coordinate = "com.clickhouse:clickhouse-jdbc:0.10.0:all-dependencies",
        sha256 = "ba4325c59a8ff5ec6cb7cf85b206e4317e6be5d056512aadc7a6e6a4abbd3e81",
        # core: //core:ts_replay_clickhouse_test and ts_documents_clickhouse_test, the gallery's #TS and the documents'
        # examples on the embedded ClickHouse (ClickHouse a v1 database, the user 2026-11-07: "All four";
        # docs/TS_DECISIONS_2026_11_07.md items 9 and 9b); and //core:data_source_servers_test, a data: source on each
        # embedded server (2026-11-11, the user: JSON on every database); a test's runtime dependency, never shipped
        users = ["core", "pct"],
    ),
    "sqlite_jdbc": struct(
        # 3.53.1.0 (SQLite 3.53.1), 2026-11-16: 3.47.1.0's SQLite read '1.0e-300' one ulp off (9.999999999999999e-301), so
        # a Float carried as its 17-digit text did not come back exact (the product raise probe's carrier case); SQLite
        # 3.53.1 reads it exactly (measured). The natives are 3.47's but the four Linux-Android ones. The orchestrator's
        # decision (a), Phase 8. Checked against Maven Central's download on 2026-11-16.
        coordinate = "org.xerial:sqlite-jdbc:3.53.1.0",
        sha256 = "28aceecfcc9535645bd19fa988385703c7b89982c1506a6855f5942b4032eca6",
        users = ["core"],
    ),
    # MongoDB's Java driver (2026-10-17, docs/MONGODB_PLAN_2026_10_16.md D12): the MongoDB connector's client
    # (//core:mongodb_connector, which rides with //core:drivers), and the embedded server's user setup (//testing
    # EmbeddedMongoDb). Four jars, the driver's required closure (sync, core, bson, and bson-record-codec, core's one
    # non-optional runtime dependency); everything else its POM declares is optional. Apache-2.0. Each checked
    # against Maven Central's download on 2026-10-17.
    "mongodb_driver_sync": struct(
        coordinate = "org.mongodb:mongodb-driver-sync:5.13.0",
        sha256 = "b1042221132552cdf56f95bcd61d524b745923d7bc3ace1aaa882a7fd51fb94e",
        users = ["core", "testing"],
    ),
    "mongodb_driver_core": struct(
        coordinate = "org.mongodb:mongodb-driver-core:5.13.0",
        sha256 = "44f0bc54cba2ef1cbfff8ad5f84e0f1bfccf4886661a93b0e4882ed9c4fdb81d",
        users = ["core", "testing"],
    ),
    "bson": struct(
        coordinate = "org.mongodb:bson:5.13.0",
        sha256 = "51f583ee96fda9bc0897e73321c5ae1485102bfd8f95d0d34d7d57919cbc650a",
        users = ["core", "testing"],
    ),
    "bson_record_codec": struct(
        coordinate = "org.mongodb:bson-record-codec:5.13.0",
        sha256 = "0f6aca2c3c4b3c63e0c1fea65147c51af02be5d8d940f298abb3dc0906ca1ba0",
        users = ["core", "testing"],
    ),
    # THE SERVER'S JARS (the serving path's steps 1 and 2, docs/designs/2026-12-11-serving-path.md, signed off by the
    # user 2026-12-12; tools/deps' SERVER_JARS): Jetty 12.1.16's core as published, and the one jar it needs, slf4j's
    # API. Five jars, each other's whole published closure (their POMs name each other and slf4j-api; jetty-jmx is
    # optional): no servlet, HTTP/2, JMX or WebSocket module, nothing merged or trimmed
    # (docs/records/serving-path-2026-12-11/HOMEWORK.md, section 4). EPL-2.0 or Apache-2.0 (Jetty); MIT (slf4j). One
    # user, the module that adapts the server's transport to Jetty: no other code of the product names Jetty or slf4j.
    # Each checked against Maven Central's published sha256 on 2026-12-12.
    "jetty_server": struct(
        coordinate = "org.eclipse.jetty:jetty-server:12.1.16",
        sha256 = "3cd4768b25c1e7d764585e485ea1a5e6bfcb3140bb8751a6cf11bec4bdd6ccd9",
        users = ["core:jetty_transport"],
    ),
    "jetty_http": struct(
        coordinate = "org.eclipse.jetty:jetty-http:12.1.16",
        sha256 = "cf30fbee766db7c495bfdb6e3057a46be9704a3add47165ecb3eeb4a6b468613",
        users = ["core:jetty_transport"],
    ),
    "jetty_io": struct(
        coordinate = "org.eclipse.jetty:jetty-io:12.1.16",
        sha256 = "ade89a3ef354f37e04db012b22aaf611ee9abc8b7fa419c69e9913fd9d42e3c9",
        users = ["core:jetty_transport"],
    ),
    "jetty_util": struct(
        coordinate = "org.eclipse.jetty:jetty-util:12.1.16",
        sha256 = "6c9e18106ab47835af6c5ae51c10b8a2029b75abfe8e1d992508d8639b140fe7",
        users = ["core:jetty_transport"],
    ),
    "slf4j_api": struct(
        coordinate = "org.slf4j:slf4j-api:2.0.20",
        sha256 = "7e1446499b359675d8aabe6af2de86b85e72ae8a2a932c0b40d0e5ba57097439",
        users = ["core:jetty_transport"],
    ),
}

# The canonical repository name's marker: +product_jars+<name> (the extension's repositories).
REPOSITORY_MARKER = "+product_jars+"

def jar_of_label(label):
    """The JARS name a label's repository is, or None."""
    repo = label.repo_name
    if REPOSITORY_MARKER not in repo:
        return None
    return repo.split(REPOSITORY_MARKER)[-1]
