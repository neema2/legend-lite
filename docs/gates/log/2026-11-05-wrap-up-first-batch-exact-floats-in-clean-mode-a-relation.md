# 2026-11-05 — Wrap-up, first batch: exact Floats in clean mode (S15/S132), a relation counted as one value refused (S137), the acos/asin guard's reason (S138)

- **S15/S132 built.** Clean mode compares a Float exactly; the 2-ULP tolerance is compatibility mode's alone, read
  from the plan's rules (`JudgingRules.floatTolerance`) by both judges: the host's scalar Float (`Equality.same`) and
  the database's equality, grid and per-element statements (`VerdictSql.equality`, `gridPair`, `perElement`: the
  tolerance block is not written in clean mode). The rendered-text float tokens were compatibility-only already.
  `EqualityWorldsConformanceTest` re-pinned: `0.1 + 0.2` against `0.3` is now a declared divergence of the two
  worlds in clean mode, and holds under the compatibility rules. `DecimalKindsTest` gains the witness:
  `assertEquals(0.3, <a DOUBLE column's 0.1 + 0.2>)` fails in clean mode (`actual: 0.30000000000000004`) under every
  judge, and holds in compatibility mode. `DatabaseJudge`'s pin 824 -> 825 (the rule passed into the plan, one line;
  nothing evaluated). `DecimalKindsTest` now runs on the platform's engine (a lane's floor re-spells it): naming H2
  in the test broke the database-owners rule; it had passed on H2 under all three judges before the change.
- **S137 built, both halves.** Under the LITE rules the body router refuses `assertSize`, `assertEmpty` and
  `assertNotEmpty` over a relation at planning, naming the assert to write (`compiler.spec.RelationCountAsserts`).
  Under the compatibility rules it counts the relation as ONE value, as upstream does, by replacing it with one value
  before either judge plans (`assertSize($rel, 1)` holds, `assertSize($rel, 2)` fails `expected size: 2, actual
  size: 1`, `assertNotEmpty($rel)` holds); `assertEmpty($rel)`, which upstream fails with a message printing the
  relation itself, is refused by name there. Two core tests said the old thing (`AssertVerdictSpliceTest`): an
  execute's `$result.values` counted as one carrier now runs under the compatibility rules and is refused in clean
  mode, and the grid emptiness test reads `$result.values.rows`. PCT DuckDB channel B (every suite) reaches none of
  the three over a relation (measured with a print before the compatibility half was built).
- **S136 deferred** (the user, 2026-11-05: not in the wrap-up). It changes no test outcome; the 14 literal-decided
  errors stay raised by the database from the constant SQL lite writes.
- **Order tracking** (lite's tests deterministic, S131 compatibility-only) is the next phase
  (`docs/ORDER_TRACKING_DESIGN_2026_11_05.md`); until it lands, clean mode still compares an unsorted query as a
  multiset.
- **A stale channel B row** (SQLite, `testDateDiffWithDifferentTimeZones`): the failure now prints `expected: [0]`,
  upstream's own text when a side is not one value (`assertEquals`'s `%s` branch), where the row held `expected: 0`.

Checks for the batch (`c2207e3b`, `880ccd38`): core's full matrix (`//core:core_tests`, `//core:core_tests_judges`,
56 of 56 under the host, database and both judges) with guardrails and census at `c2207e3b`; core root under all
three judges, guardrails and census again at `880ccd38`. PCT: channel B DuckDB every suite, SQLite, MariaDB and MySQL
Essential; channel A SQLite, MariaDB and MySQL Essential (MariaDB and MySQL unprivileged: their embedded servers
refuse root, as Postgres's). `//spec:corpus_duckdb`: unchanged -- its one difference is `strictdate::testProject`,
the database pass's nested window function, already recorded as a corpus-phase item.
- **S138 built.** The acos/asin guard SQLite, MariaDB and MySQL write (they cannot hold NaN, the engine's answer)
  raises `acos of a value outside [-1, 1] is NaN, which this database cannot hold` instead of DuckDB's words; the
  six channel A and six channel B ledger rows re-texted.
- **The host judge's "legacy byte check"** (the line under BOTH on `testMixedSortNoComparator`) is dead by
  construction: its rider always declines ("the database judge is the referee") and it reports a census line, never
  a verdict. Its deletion is the walk deletion's.
