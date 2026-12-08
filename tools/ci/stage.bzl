"""THE BUILD STAGE'S PIECES, as Bazel reads them (the CI clean sheet; the landing audit's nit, 2026-12-08): each job of
gates-run.yml's mode builds and the targets it builds for the late shards -- tools/ci/builds.json's groups, and its
product_heavy as the product job's. tools/ci/BUILD.bazel queries, for each job, the lane tests that read one of its
pieces, and //tools/ci:shards_test holds every such test in a shard that waits for that job (and none in an early
shard), and this list equal to builds.json's: edit both, then tools/ci/repack.sh."""

STAGE_PIECES = {
    "image_compiler": [
        "//native:compiler",
    ],
    "image_engine": [
        "//native:engine",
    ],
    "image_server": [
        "//warehouse:server_native",
    ],
    "judge_warehouse": [
        "//spec:judge_host_warehouse",
    ],
    "generators_pct_engine_duckdb": [
        "//pct:engine_lane_table_duckdb_essential",
        "//pct:engine_lane_table_duckdb_grammar",
        "//pct:engine_lane_table_duckdb_relation",
        "//pct:engine_lane_table_duckdb_standard",
        "//pct:engine_lane_table_duckdb_unclassified",
        "//pct:engine_lane_summary_duckdb",
    ],
    "generators_pct_engine_h2": [
        "//pct:engine_lane_table_h2_essential",
        "//pct:engine_lane_table_h2_relation",
        "//pct:engine_lane_table_h2_standard",
        "//pct:engine_lane_summary_h2",
    ],
    "generators_pct_edge": [
        "//pct:edge_duckdb_essential",
        "//pct:edge_duckdb_grammar",
        "//pct:edge_duckdb_relation",
        "//pct:edge_duckdb_standard",
        "//pct:edge_duckdb_unclassified",
        "//pct:edge_h2_relation",
    ],
    "generators_pct_edge_more": [
        "//pct:edge_sqlite_essential",
        "//pct:edge_channel_b_essential",
        "//pct:edge_channel_b_sqlite_essential",
        "//pct:edge_sqlite_grammar",
        "//pct:edge_channel_b_grammar",
        "//pct:edge_channel_b_sqlite_grammar",
        "//pct:edge_sqlite_relation",
        "//pct:edge_channel_b_relation",
        "//pct:edge_channel_b_sqlite_relation",
        "//pct:edge_sqlite_standard",
        "//pct:edge_channel_b_standard",
        "//pct:edge_channel_b_sqlite_standard",
        "//pct:edge_sqlite_unclassified",
        "//pct:edge_channel_b_unclassified",
        "//pct:edge_channel_b_sqlite_unclassified",
        "//pct:edge_channel_b_h2_relation",
    ],
    "generators_corpus_duckdb": [
        "//spec:judge_host_duckdb",
        "//spec:corpus_overlay_duckdb_corpus_duckdb_host_judge-host",
        "//spec:corpus_overlay_duckdb_duckdb-fail-roster",
        "//spec:corpus_overlay_duckdb_duckdb-unordered-register",
        "//compatibility/test-runner:edge_cases",
        "//core:edge_pure_v1",
        "//parser-equivalence:gen_roster",
    ],
    "generators_corpus_h2": [
        "//spec:judge_host_h2",
        "//spec:corpus_overlay_h2_corpus_h2_host_judge-host",
        "//spec:corpus_overlay_h2_h2-fail-roster",
        "//spec:corpus_overlay_h2_h2-unordered-register",
        "//core:capability_matrix",
        "//wasm:engine_planner",
        "//sdlc-server:page",
    ],
    "product": [
        "//query-store:page",
        "//warehouse:sqlapi_page",
        "//warehouse:sqlapi_wasm",
        "//wasm:conformance_module",
        "//wasm:planner",
    ],
}
