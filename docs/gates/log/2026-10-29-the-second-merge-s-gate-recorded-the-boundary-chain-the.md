# 2026-10-29 — the second merge's gate recorded (f4ce65b2): the boundary chain, the local gate with the parser-equivalence lane, the Postgres targets unprivileged, all green

The chain the entry above left running (as root; the Postgres targets as the unprivileged user,
docs/CLOUD_SESSIONS.md), at `f4ce65b2` with nothing uncommitted: `//wasm:boundary`, `//native:compiler`,
`//wasm:planner_dir` build; `//engine-client:plan_runner_test`, `//wasm:round_trip_test`, `//pure-protocol:twins_test`,
`//datacube:wasm_differential_test` 4 of 4; `bazel test --lockfile_mode=error //gates:local //gates:parser_equivalence`
454 targets: 444 pass, 1 skipped (`//tools/guards:classpath_test`, arm64-only), 9 refused as root (the eight
`*_postgres_test` targets and `//datacube:verify_app_test`, which starts its own Postgres 16) and 9 of 9 passing
unprivileged. CI on PR #80 at `f4ce65b2` (run 40812138733): the lanes that were red (the `//wasm:boundary` builders on
Linux, macOS, Windows and arm) green where finished at the time of this entry; the run's result on the PR.
