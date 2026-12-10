# 2026-10-20 — Object identity: every lane at the identity head (968c8b99, 94a55a24, 31196a87)

Each lane's ledgers on both channels, measured by the step-9 lane sessions at b0d5e435 and here at each commit.

**Landed:**
- **Postgres** reads an equality's key fields typed (it carries a struct as JSON: the canon's key-collection element
  and `contains`' element are typed as their collection's element, `CanonicalRenderSql.element`; the empty key
  collection typed as the list it defaults, `emptyLike`; a cast of the empty list literal written as the typed empty
  array), and a coalesce's empty list arm is typed by its siblings (`'{}'`: an equality canon is json, a list of JSON
  values jsonb). Cured: testContainsNonPrimitive, testInNonPrimitive, testEqualNonPrimitive, testEqualVarIdentity.
- **MariaDB**: a JSON value cast to text is `CAST(... AS CHAR)`, so a JSON container holds it as a string
  (testContainsNonPrimitive and testInNonPrimitive answered false); a lambda parameter's field read typed as the
  column it replaces (the folds' accumulator kept its last name).
- **ClickHouse**: an object's declared-fields-only form inside a collection takes no null guard (Pure's collections
  hold no nulls; ClickHouse has no NULL tuple: channel B's testExistsInSelect).
- **Ledgers**: on SQLite, MongoDB, MariaDB, MySQL, ClickHouse and Trino the folds and the four equality tests pass,
  their pins removed; testComplexClassToString prints `'@_o1'` and testMapRelationshipFromOneToOne pins the class (the
  interpreter's ids vary per run), as on the DuckDB lane; SQLite's testBigFloatAbs reads the database's double;
  Postgres's folds re-pinned by name (a list accumulator of objects has no jsonb form there).
- **Channel B on Postgres**: grammar's wire bugs 3 -> 5 (channel A now passes eq's and equal's testEqVarIdentity and
  testEqNonPrimitive, which channel B's legacy route still refuses there; they failed on both before); floors raised
  as measured: Essential 330, Relation 467, Standard 205, Unclassified 92.

**Measured** (this container, each commit): the lane suites named in each commit message exact; `//pct:pct_duckdb`,
`//pct:pct_channel_b`, `//spec:corpus_duckdb`, `//spec:corpus_h2` and `//core:core_tests` green. Channel B on MariaDB,
MySQL, ClickHouse and Trino has floors red at the head (MariaDB Relation 418 < 440, MySQL Essential 327 < 331,
ClickHouse Essential 318 < 333, Grammar 133 < 137, Standard 197 < 202, Trino Essential 328 < 331, Relation 385 < 463,
Standard 203 < 205): the lane sessions measure them test by test against the merge-base (the next entry's merge gate).
