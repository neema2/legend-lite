# 2026-11-06 — The corpus walk: a named allow list; the test data generator's tests skipped (S143)

The owner's ruling, verbatim: "Agree skip the tests, delete walk then we revisit to build product and maybe that's
just a java built in if makes sense to think that way". The corpus lanes and tools no longer open the walk to every
body (`-Dlegend.walk.allowed=all`): they name the bodies still allowed to walk, `spec/src/test/resources/rcorpus/
walk-allowed.txt` (59, measured at `ae378220`: every body either judge walked on either lane, the test data
generator's less), as core and PCT did before the walk closed there; the corpus names its running test
(`legend.test.current`, as channel B does). The list only shrinks; when it is empty the walk is deleted.

The generator's 66 walked tests are refused by name and are accepted non-passes on both lanes
(`not-offered:test-data-generator(S143)`, witness "no class admits the body"); `testAlloyTestDatGenWithQuotedColumnsForViews`
fails as before for its own reason (a class query under a runtime `if()`) and stays on DuckDB's fail roster. Measured
on both lanes, host and database judges green:

- DuckDB: fail roster **108, unchanged**; accepted 20 -> 86; skipped 14 -> 7; the differential floor 1009 -> 990 (19
  of the generator's passes were referee-witnessed; dated in `MinimalCorpusTest.PLATFORM_STRENGTH`); both
  engine-order registers lose the generator's 55 rows.
- H2: fail roster 276 -> 273 (three generator tests that failed on the walk are accepted now); accepted 15 -> 81;
  skipped 14 -> 7; the differential floor holds (964 >= 944).
- Both database outside-body registers lose the generator's 34 rows.

Checks: `//gates:corpus_duckdb`, `//gates:corpus_h2`, `//core:guardrails`, `//core:census`, `//spec:all` green.

What remains on the walk (`walk-allowed.txt`): 26 bodies both judges walk (metadata reads, DDL and temp tables,
`loadCsv`, post-processor hooks, paginate and slice with variables, two engine-text asserts whose expected text is
computed by `replace`, a few failing or verdictless) and 33 only the database judge walks (measured with
`-Dlegend.diagnostics=judge-declines`): 14 a check statement (a `println`) over a frame the database judge does not
run at its let; 19 refused by its static pass -- SQL or plan text reached through a helper let (the relational
mapper's 10, the datetime plan tests' 5, `planToString`, `toSQLString`, `toSQL(...).sql`) and `toCSV()` of an
`executeInDbToTDS` result.
