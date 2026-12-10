# 2026-10-12 — One `DUCKDB_PLATFORMS`: DuckDB's spelling of our platform names, in one place (the Compiler Rewrite line)

A Bazel-only tidy-up after the DataCube line's PR #31: its httpfs extension (step 2b) brought a second hand-spelled copy
of the mapping from our platform names (`//tools/platforms`) to the names DuckDB publishes its extensions under --
`python/BUILD.bazel`'s `_DUCKDB_PLATFORMS` beside `warehouse/defs.bzl`'s five literal `POSTGRES_EXTENSION` labels. Now
one constant, `DUCKDB_PLATFORMS` in `tools/platforms/defs.bzl`, read by both: the five httpfs `java_run` targets and the
`platform_select` behind `//python:wheel_duckdb`, and the postgres extension's select. No behaviour change: the same
five repositories (`MODULE.bazel`'s `duckdb_*_extension_<name>`) on the same five platforms, the same
`target_compatible_with`. Left alone on purpose: the JDBC jar's library names (`warehouse/BUILD.bazel`, both macOS
builds `osx_universal`), Chromium's, esbuild's and actionlint's own names, and `MODULE.bazel`'s two pin tables, which
cannot load a `.bzl` file and so spell the five names by hand (the constant's comment says they must keep listing
these). Branch `build/duckdb-platforms`, one commit over main 47349d82a; no announcement went first (no `core/` file, no
behaviour). The audit (`docs/build-inventory/program/evidence/duckdb-platforms/AUDIT.md`): no blocker; two 122-column
lines rewrapped and its nit on the pin tables taken into the comment. The DataCube line (python's owner) approved
`python/BUILD.bazel`'s part; the warehouse's part has no live owner session, the audit read it. `//python:wheel_duckdb`
and `//warehouse:postgres_extension` build here and the five httpfs targets keep their names; `//gates:local` 348 pass,
2 skipped (the two guards incompatible on this Mac); the lane query empty; CI: run 38332350300 on the lanes the change
reaches (`checks`, `datacube`, `warehouse`: the python tests sit in the warehouse lane, DataCube's engine test carries
the wheel's extensions, `checks` holds the guards over `tools/`), every platform, green first time on every job (14 of
15, the summary job a dispatched run skips).
