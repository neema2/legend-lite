<!-- Research appendix, written by a read-only research agent on 2026-12-04 for the referee rebuild's homework, at commit ceaeacbdc; its claims cite file:line and were spot-checked by the working session, not re-derived line by line. -->
# B. The referee's comparison vs the product's, and the reference database

Tree: `/home/user/referee` at `ceaeacbdc`. All paths below are relative to it. "INFERENCE" marks what was not read
in code (driver behaviour, database behaviour) but deduced.

## 0. Where the comparison actually lives

The compat classes named in the task do not compare rows. They shape the facts and hand them to the SPI:

- `SqlTextAtTheDoor.judged/failure` (compatibility/test-harness/src/main/java/com/legend/compat/SqlTextAtTheDoor.java:1061-1135)
  takes our rows from the carried side (`sides.get(rows.side())`, :1119; read on the lane's own session, planned by
  `test-runner/.../testplan/EdgeJudgedPlans.java:46-58`, judged at its step through `testexec/EdgeHearing.judged`,
  EdgeHearing.java:113) and calls `SqlTextRuns.rowsAtTheDoor` (:1134).
- `SqlTextRuns.rowsAtTheDoor` (SqlTextRuns.java:168-206) builds `ReplayFacts(extentSubset, ordered, sortKeys[, population])`
  and calls `SqlReplayReferee.verify` / `verifyPlan`; MATCH -> pass, DIVERGED/FAULT/DECLINED -> the assert FAILS
  (:197-205; "a replay the referee declines fails the assert", :165).
- `ordered`/`sortKeys`/`extentSubset` are computed from LITE'S typed chain, not from the golden SQL:
  `compatibility/test-runner/src/main/java/com/legend/compat/ReplayGates.java:22-27` (`OrderView.of(chain) == SORTED`),
  extent-subset :32-62, tail-most sort keys :77-142.
- The SPI interface: `SqlReplayReferee.java:37-171`. Its only implementation is test code:
  `spec/src/test/java/com/legend/harness/ReplayReferee.java` (session machinery, seeding, temps) and the comparison
  policy `spec/src/test/java/com/legend/harness/RefereeVerify.java` (`compareFrame` :347, `goldenRowsCompare` :707,
  `goldenGraphCompare` :450, `norm` :1333, `orderedVerdict` :1032, `unpaired`/2-ULP :889-968, `pageMembership` :1115,
  TDG `multisetCompare`/`rawRows` :1224/:1297).

## 1. The referee's row comparison, rule by rule

Every cell on BOTH sides goes through one stringifier, `RefereeVerify.norm` (:1333-1416); rows are `Cells` (list of
strings, compared cell by cell, lexicographic order for sorting, :850-875). There is no type tag in a cell: the
comparison is of canonical TEXT.

| # | Rule | Referee (cite) |
|---|---|---|
| R1 | Column matching, tabular/collection/scalar frames | BY POSITION. Only the COUNT is checked: golden column count != our column count -> DECLINED ("column arity differs", :767-785; "population statement" variant :768-778). Golden labels are never compared with our column names. |
| R2 | Column matching, instance (graph) frames | BY LABEL: golden alias == JSON property key; both tupled over the sorted key set (:572-610). Bookkeeping aliases dropped (`pk_N`, `u_type`, `from_z/thru_z/in_z/out_z`, `k_businessDate`, `k_processingDate`; :426-434). Every frame key must be a golden alias, else DECLINED (:565-568); golden-only aliases dropped, counted `golden-stitch-keys-dropped` (:569-571). Duplicate golden alias -> DECLINED (:517-520). `businessDate`/`processingDate` frame keys removed when the golden does not select them (:550-555). Nested JSON -> DECLINED (:1068-1076). |
| R3 | Column matching, TDG chained fetch | By lower-cased NAME, columns name-sorted, a `<cols>` header row must be equal else DECLINED "projection differs" (:1224-1233, :1248-1320). |
| R4 | Row order | Decided by OUR chain (ReplayGates.ordered). (a) Unordered chain -> multiset (sort both, compare), counted `unordered-chain` (:833-843; graph :682-698). (b) Ordered + sort keys map to our columns -> `orderedVerdict`: equal size, key tuples equal POSITIONALLY, full rows a multiset inside each run of equal keys (tie groups) (:819-822, :1032-1056). Key lookup exact then case-insensitive (:980-1002). (c) Ordered, keys unmappable -> equal in sequence = MATCH counted `ordered-in-sequence` (:823-830); else falls back to multiset, counted `ordered-keys-unmappable` (:831, :1014). The golden's own ORDER BY is never read. |
| R5 | Paging | Chain with a typed tail page: PAGE-MEMBERSHIP: page sizes equal and every golden row a member (multiset, 2-ULP) of OUR UNPAGED population (:1115-1132, :808-818), counted `page-membership`. A golden with `fetch/offset/limit` and no typed tail page -> DECLINED (:361-369, regex :408-410). |
| R6 | Duplicates | Counted (multiset by sorted lists / count map, :838-841, :889-932). Exceptions: (a) value frame (Collection/Scalar), golden single-column ALL-NULL rows are DROPPED golden-side only, UNCOUNTED (:725-726, :756-758); (b) graph frame + `extentSubset` + golden has `pk_`: golden rows identical across every column incl. pk collapsed to one, counted `golden-fanout-collapsed` (:625-639, :662-666, :691-696). |
| R7 | Integers / decimals / floats | `norm` of any `Number`: `new BigDecimal(v.toString()).stripTrailingZeros().toPlainString()` (:1340-1358). So Long 1, Double 1.0, BigDecimal 1.00 all spell `1`; BigDecimal 1.50 and Double 1.5 both `1.5`. NO number family, no type: exact vs approximate never distinguished. |
| R8 | Float tolerance | After exact multiset matching, leftover rows pair cell-for-cell where cells are equal text or both parse as doubles within 2 ULP and at least one spelling has a `.` (two integral spellings: text only). Counted `float-2ulp` (:877-968; rule `compat/CompiledPureHostForms.withinUlps`, compatibility/test-runner/.../CompiledPureHostForms.java:28-40, also bumps `TestCensus.ULP_FIRINGS`). Also applied inside tie groups (:1050) and page membership (:1124). |
| R9 | Timestamps | `PureDateLiteral` of HOUR precision or finer -> `toInstantFloor()` LocalDateTime (:1368-1375); `java.sql.Timestamp` -> `toLocalDateTime()` (:1376-1378); LocalDateTime spelled `yyyy-MM-dd HH:mm:ss[.frac]`, the fraction FLOORED TO MICROSECONDS, trailing zeros removed; a floor that changed digits counted `micro-floor` (:1379-1404). No zone arithmetic: wall clocks compared (JVM `-Duser.timezone=GMT`, tools/junit/defs.bzl:52, spec/BUILD.bazel:281 etc.). |
| R10 | Dates | Our `StrictDate`/Year/YearMonth -> `canonicalText()` (:1373); golden `java.sql.Date` -> `toString()` `yyyy-MM-dd` (INFERENCE: H2 2.1 getObject(DATE) returns java.sql.Date). DATE vs TIMESTAMP never equal (`2014-12-01` vs `2014-12-01 00:00:00`). |
| R11 | Zoned / time values | No arm: `OffsetDateTime` (H2 TIMESTAMP WITH TIME ZONE), `java.sql.Time`, our `PureTimeLiteral` fall to `toString()` (:1405). (Our side refuses `OffsetDateTime` at decode: core/src/main/java/com/legend/exec/JdbcDecode.java:332.) |
| R12 | Timestamp-shaped STRINGS | Any `toString()` matching `\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d+` loses trailing fractional zeros and a bare `.` (:1409-1414) -- this applies to VARCHAR cells too (`'2015-08-26 00:00:00.0'` == `'2015-08-26 00:00:00'`). Uncounted. |
| R13 | Booleans | `Boolean.toString()` -> `true`/`false` (:1337-1339). |
| R14 | Strings | `toString()`, exact: case-sensitive, NO trimming (except R12). |
| R15 | NULLs | `<null>` token on both sides (:1334-1336): NULL equals NULL. (A string cell holding the text `<null>` would equal a NULL.) |
| R16 | Cross-type | Because cells are untyped text, String `'1'` == Integer 1 == Float 1.0 == Decimal 1.00; String `'true'` == Boolean true. Uncounted. |
| R17 | Enums | Golden raw source codes decoded to enum names by the mapping's EnumerationMapping (or identity over the enum's values when the mapping has none) (:1176-1216); a code not in the map passes through as itself (`getOrDefault(cell, cell)`, :591, :754), uncounted; an enum column with no derivable map -> DECLINED (:274-282, :476-481). |
| R18 | Instant-dependent golden | A `datediff(... now()/current_*/today() ...)` in the golden's select list -> DECLINED (:302-342, :380-401). |
| R19 | Empty | Empty vs empty = MATCH, counted `EMPTY_MATCHES` (ReplayReferee.java:452-460). Graph frame with no instances: golden data rows (rows not all-NULL across data aliases) must be 0 (:526-542). |
| R20 | Case | Values case-sensitive; tabular labels ignored; sort-key names case-insensitive fallback (:989-994); graph keys exact; TDG names lower-cased. |

Outcomes: MATCH / DIVERGED / DECLINED / FAULT (SqlReplayReferee.java:148-171); declines and faults funnel through
`RefereeVerify.decline/fault` into `UNVERIFIABLE_CENSUS` (:174-187) via `ReplayReferee.outcome` (ReplayReferee.java:567-576).

## 2. The product's comparison of two tables

### `==` of two tables
- Planned by `planner/RootComparison.plan` -> `tables` (core/src/main/java/com/legend/planner/RootComparison.java:60-117, :340-367).
- Columns: `SideEqualities.columnsDiffer` -- same COUNT and same NAMES at the same POSITIONS, else the answer is the
  constant FALSE with no read (core/src/main/java/com/legend/lowering/SideEqualities.java:1214-1218;
  RootComparison.java:347-351). A late-bound schema -> not planned (:342-346).
- Order: a side whose order the query does not define is a COMPILE ERROR naming `hasSameElements`
  (`refuseUnordered`, RootComparison.java:379-389, via `OrderedAsserts.unorderedSide`), checked for `==` only (:357-359).
- Rows paired by ordinal `__rn` (ROW_NUMBER over the side's own sort expressions, `lowering/SideOrdinal`
  javadoc :8-30; `SideEqualities.tableSide` :1245-1258, `typedCells` :1047-1074) and compared by `SqlFn.SAME_IN_ORDER`
  (SideEqualities.java:1165-1168): same count, and every place's two rows equal column by column `IS NOT DISTINCT FROM`
  (portable form, core/src/main/java/com/legend/sql/dialect/SameValuesForm.java:93-120; H2 renders the portable form,
  `H2.java:707` -> `AnsiSqlRenderer.nullSafe/sameValues` :1377-1413; DuckDB its own `list IS NOT DISTINCT FROM list` over row
  structs, `DuckDb.java:617`, `AnsiSqlRenderer.sameLists` :1416-1434). No tie groups: rows tied on the sort key are
  numbered as the database returns them (INFERENCE from SideOrdinal's ROW_NUMBER over the sort expressions).
- Cells by type (`grids`, SideEqualities.java:1120-1180; `typedClass` :755-762): String, Integer, Float, Boolean, enum,
  StrictDate, DateTime, Nil as themselves; every Decimal as Decimal. Two columns of different typed classes are
  compared by KIND TAG (`CASE WHEN c IS NULL THEN NULL ELSE 'Integer' END`, :1057-1060): never equal unless both NULL --
  except Integer vs Decimal, carried to one type and compared BY VALUE (:1132-1142, `besideExact` :1192-1201).
  Float vs Integer/Decimal: kind-tagged, never equal. StrictDate vs DateTime: never equal. A StrictDate column must be
  a SQL DATE, a DateTime a SQL TIMESTAMP, else not planned (`typedGrid` :1269-1287).
- No tolerance: database `=`/`IS NOT DISTINCT FROM` on DOUBLE, TIMESTAMP at the database's precision.
- Both sides run on ONE database (the lane's), so there is no cross-driver coercion question.

### `hasSameElements` (register S430, docs/SEMANTICS_REGISTER.md:290)
- Same planner entry (RootComparison.java:67, `anyOrder`), same `tables` path, same `columnsDiffer` (names in order),
  same typed cells; rows compared by `SAME_IN_ANY_ORDER` = signed `UNION ALL` grouped by every value column, no group
  with a non-zero sum (SameValuesForm.java:122-149): a multiset, duplicates counted, NULLs group together.
- Never a compile error for order; two known differing types refused at typing (`EqualityClasses`, :77, :104-110;
  RootComparison.java:89-101).

## 3. Side by side

| Rule | Referee | `==` (two tables) | `hasSameElements` | Differ? |
|---|---|---|---|---|
| Column match | position; count only (R1). Graph: label set, one-directional (R2) | names equal, same order, same count; else FALSE | same as `==` | YES (referee ignores names; product ignores nothing) |
| Column order | position | must match | must match | same for tabular; graph referee is order-free |
| Row order | in order only if OUR chain ends in a sort; tie groups as multisets; else multiset (R4) | strict positional; unordered side = compile error | any order | YES vs `==` (ties, unordered chains); referee-unordered == hasSameElements |
| Paging | page membership in our unpaged population (R5) | strict | multiset | YES |
| Duplicates | counted, but golden all-NULL 1-col rows dropped (value frames) and graph pk fan-out collapsed (R6) | counted | counted | YES (the two golden-side drops) |
| Integer vs Decimal | text of value (`1` == `1.00`) | by value | by value | no |
| Exact vs Float | text (`1` == `1.0`, `1.5D` == `1.5`) | never equal (kind tag) | never equal | YES |
| Float vs Float | exact text, then 2-ULP on leftovers (R8) | exact DB equality | exact | YES |
| Decimal scale | stripped (`1.50` == `1.5`) | by value | by value | no |
| String vs number/boolean | equal when spellings coincide (R16) | never equal | never equal | YES |
| Date vs DateTime | never equal (different spellings) | never equal | never equal | no |
| DateTime precision | floored to microseconds (R9) | DB TIMESTAMP equality (DuckDB micros, H2 nanos) | same | YES (on H2 lane: nanos) |
| Zones | none; wall clock text | DB TIMESTAMP (no zone in product) | same | no (INFERENCE) |
| Time / TIMESTAMPTZ | raw `toString` (R11) | TIME has typed slot; TIMESTAMPTZ refused at decode | same | edge |
| Booleans | `true`/`false` text | BOOLEAN | BOOLEAN | no (but see String-vs-Boolean) |
| Strings | exact, case-sensitive, no trim; timestamp-shaped strings trimmed (R12) | DB VARCHAR equality | same | YES (R12 only) |
| NULL | `<null>` == `<null>`; literal text `<null>` collides | IS NOT DISTINCT FROM | group-by: NULLs equal | tiny |
| Enums | golden codes decoded by mapping; unknown codes pass through (R17) | enum names | enum names | n/a (one side is SQL) |
| Empty | empty == empty (counted) | equal | equal | no |
| Instant-dependent | DECLINED (R18) | computed | computed | n/a |

### Which corpus asserts depend on each difference, and where to count them

All places are in `spec/src/test/java/com/legend/harness/RefereeVerify.java` (the referee is test code, so a counter
is a `LENIENCY_CENSUS`/`ORD_CENSUS`/`VERDICT_ROSTER`-style map keyed `tag + ' ' + CURRENT_TEST`, printed by
`spec/src/test/java/com/legend/rcorpus/MinimalCorpusTest.java:398-459,634-674`). A "shadow" re-compare under the
product's rule at the MATCH return sites is the general recipe: the MATCH sites are :829 (in sequence), :820 (ordered
tie groups), :840 (multiset/2-ULP), :1131 (page), and the graph returns :660, :665, :678, :689, :695.

1. **Names ignored (R1).** Asserts whose golden aliases differ from our TDS/relation column names (case, `"COUNT(*)"`,
   engine-generated aliases) but whose cells agree. Counter: in `goldenRowsCompare` read
   `rs.getMetaData().getColumnLabel(i)` at :740-741 and compare with `tab.columns().get(i).name()`; count
   `labels-differ` when the verdict later MATCHes.
2. **Unordered chains under multiset (R4a).** Golden SQL with or without ORDER BY compared to an UNSORTED Pure query:
   these are exactly the asserts `==` would refuse at compile time and only `hasSameElements` would accept. Already
   counted: `ORD_CENSUS` tag `unordered-chain` (:836, graph :683). Refine with a golden `ORDER BY` regex at the same line
   (golden ordered, ours not).
3. **Ordered chains vs a golden without ORDER BY (R4b).** The referee compares our sorted rows in order against the
   golden's H2 arrival order. Count at :819 (`facts.ordered() && keyIdx != null`) and :823 when `goldenSql` has no
   top-level ORDER BY.
4. **Tie groups (R4b).** Sorts with ties pass the referee where strict `==` could flap. Count in `orderedVerdict`
   (:1039-1054) when a group has j-i > 1 and `theirs.subList(i,j)` != `mine.subList(i,j)` before sorting.
5. **Keys unmappable, multiset fallback (R4c).** Counted: `ordered-keys-unmappable` (:1014-1016).
6. **Paging (R5).** Counted `page-membership` (:1130); `==` would require the same page rows in the same order.
7. **Golden all-NULL single-column rows dropped (R6a).** Value-frame asserts where the golden SQL returns a NULL row
   for an empty to-many under a preserved root (testChainedUnionsWithMapAggregation, cited :718-721). UNCOUNTED:
   count at :756-758 (`valueFrame && n == 1 && allNull`).
8. **Graph fan-out collapse (R6b).** Counted `golden-fanout-collapsed` (:664, :677, :694).
9. **Exact vs Float coincidence (R7).** H2 2.1 LEGACY answering DECIMAL/BigDecimal (e.g. an AVG or a DECIMAL arithmetic,
   cf. JdbcDecode.java:42 "H2's LEGACY mode hands a DOUBLE aggregate back" as BigDecimal) against DuckDB DOUBLE; an
   H2 INTEGER `1` against our Float `1.0`. UNCOUNTED. Counter: a class-tagged twin of `norm` (prefix each Number cell with
   its family: integral `Long/Integer/BigInteger`, `BigDecimal`, `Double/Float`) computed beside :748 and :791, and
   re-run the equality at the MATCH sites; count `number-family-differs` when the plain compare matched and the
   family-tagged one did not. Note the golden side carries only a JDBC type (`md.getColumnType`), so "family" there means
   the driver's Java class, and our side has `tab.columns().get(i).pureType()`.
10. **2-ULP (R8).** Counted `float-2ulp` (:929) and `TestCensus.ULP_FIRINGS`.
11. **Micro floor (R9).** Counted `micro-floor` (:1397); fires on both lanes (MinimalCorpusTest's ceilings, cited :1392-1394).
12. **Timestamp-shaped string trim (R12).** UNCOUNTED: count at :1409 when the replaced text differs from `s`.
13. **String vs number/boolean (R16).** UNCOUNTED: include `String` in the class tag of item 9 (the shadow compare).
14. **Unknown enum code pass-through (R17).** UNCOUNTED: count at :591 and :754 when `dec != null && !dec.containsKey(cell)`.

## 4. The reference database

### Which H2
- legend-engine's H2 **2.1.214**: `tools/deps/jars_table.bzl:47-55` (`h2_engine`, `com.h2database:h2:2.1.214`, sha256 pinned,
  users `tools/junit`, `spec`); asserted at load: major.minor must be `2.1` (compatibility/test-harness/src/test/java/com/legend/testbackend/EngineH2Referee.java:156-170).
  The pin is tied to the engine's POM by `spec/src/test/java/com/legend/rcorpus/EngineH2VersionPinTest.java:21-28`
  (reads `<h2.version>` from the pinned engine root POM, equals `RawSqlBoundary.H2_DIALECT_VERSION = "2.1.214"`,
  compatibility/test-harness/src/main/java/com/legend/compat/RawSqlBoundary.java:97; that constant also replaces
  `H2VERSION()` in raw text, :111-112).
- Lite's own H2 **2.5.252**: `tools/deps/jars_table.bzl:40-46` (`h2`, users `core`, `pct`), on the classpath through
  `//core:drivers` (core/BUILD.bazel ~:410-420 `@h2//jar`). MODULE.bazel:118 imports both repos.

### Two versions at once: how
- Not shading, not a second Bazel classpath: the 2.1.214 jar is **never on any classpath**; it is a data file whose path
  is passed as `-Dlegend.referee.h2=$(execpath @h2_engine//jar:file)` (spec/corpus.bzl:61, :110) or
  `-Dlegend.referee.h2.rlocation=...` for every test JVM (tools/junit/defs.bzl:61-64; spec/BUILD.bazel:335-339).
- `EngineH2Referee.load` creates a child-first `URLClassLoader` (`H2First`) over that jar: `org.h2.*` from the jar, every
  other class from the test's loader (EngineH2Referee.java:161-164, :178-204), instantiates `org.h2.Driver` reflectively
  and calls `driver.connect(...)` directly -- never `DriverManager`, which would not hand this driver to lite's callers
  (class javadoc :49-59).
- `available()` = the property is set (:88-91); `RefereeVerify.READY` caches it (RefereeVerify.java:75-79); without it every
  replay is DECLINED "h2 driver not on classpath" (ReplayReferee.java:307-310).
- Bazel target: `//compatibility/test-harness:referee_backend`, `testonly`, sources `src/test/java/com/legend/testbackend/*.java`
  (compatibility/test-harness/BUILD.bazel:52-70); the corpus depends on it (spec/BUILD.bazel:137-138).

### How it is opened
- URL: `jdbc:h2:mem:<name>;NON_KEYWORDS=<H2.NON_KEYWORDS>;MODE=LEGACY;DEFAULT_NULL_ORDERING=HIGH`, user `sa`, empty password
  (EngineH2Referee.java:94-104; `H2.NON_KEYWORDS` = core/src/main/java/com/legend/sql/dialect/H2.java:42-44).
  No `DB_CLOSE_DELAY` (lives as long as its connection). Time zone: none on the URL; the JVM's, `-Duser.timezone=GMT`
  (tools/junit/defs.bzl:52; spec/BUILD.bazel:281,320,344,...).
- Then every session runs `CREATE ALIAS IF NOT EXISTS legend_h2_extension_<fn> FOR "...H2ExtensionFunctions.<fn>"` for the
  engine's extension functions (EngineH2Referee.java:105-111; aliases at core/src/test/java/com/legend/testbackend/H2ExtensionFunctions.java:212-218).
  These are Java static methods in CORE'S TEST sources, resolved by the referee's H2 through the parent loader.
- Names: the corpus mirror `c2Mirror<N>` (spec/src/test/java/com/legend/rcorpus/MinimalCorpus.java:568), a fresh replay
  `advisory<N>` / `tdgreplay<N>` (ReplayReferee.java:169-174, :199-202), `referee<nanos>` for `open()` (EngineH2Referee.java:120-123).

### How it is seeded today
- The ledger: `RawLedger.Recorder` (RawLedger.java:94-140): entries recorded AFTER execution; `seeds()` = the non-query
  entries (:122-124). One Recorder per test, prefixed with the package session's seed ledger when the test shares the
  session (MinimalCorpus.java:605-616, refreshed at `bodyFinished` :656-664).
- What is recorded, all through `CompatEdge` (CompatEdge.java:41-116):
  - each seed step's REFEREE'S COPY (`RefereeLoad`, planned at the seed step, :53-56; RefereeLoad.java:21-33), made by
    `test-runner/.../testplan/RefereeCopy.java:34-64`: the platform's DDL and the rows' inserts written in **lite's H2
    dialect** (`Databases.dialect(H2)`, i.e. the 2.5.252 spelling) and an author's SQL blob as written; at run
    `CompatEdge.seeded` records, for each plan step that ran, the copy's statement / each insert of the rows blob /
    a `FileRead` (verified bytes + the referee's own `CSVREAD` statements) (:59-92);
  - each effect's ledger texts (`EffectTexts`, `effectRan`, :111-116).
- Replay: `ReplayReferee.replay` executes each seed (split on `;`+newline), or writes a FileRead's bytes to a temp file
  and runs its statements with the path bound, then its undo (ReplayReferee.java:248-291).
- Per-verify extras, never advancing the mirror cursor: in-list temps `tempTableForIn_N` from the query's literal list
  (`SqlTextVerdicts.inListSeed` :287-339 -> `SqlTextRuns.inListTemps` :222-231 -> `ReplayReferee.tempSeeds` :660-699,
  date-times shifted to the connection zone, `inZone` :709-715); population temps from the attempt's last
  `select distinct` golden (:528-551); a golden plan's allocation tables (`verifyPlan0` :617-654, `PlanReplay`).
- The golden itself runs verbatim (RefereeVerify.java:496, :739); the referee never runs our SQL
  (REFEREE_OURS deleted, RefereeVerify.java:33-36).

### Lifecycle
- Per PACKAGE session: `sessionBegan` opens one mirror and installs it (`mirrorBegin`), `sessionEnding` detaches and
  closes it (MinimalCorpus.java:563-588; runner calls at test-runner/src/main/java/com/legend/test/PureTestRunner.java:167-187).
- Per verify on the mirror: the ledger's not-yet-applied seeds are applied incrementally (`applyPendingSeeds`,
  ReplayReferee.java:225-237); a seed the referee rejects POISONS the mirror for the rest of the package (FAULT, :188-190, :232-233).
- A test on a PRIVATE workspace (inline CSV seeds) suspends the mirror (MinimalCorpus.java:590-593;
  PureTestRunner.java:313, :329) and every verify opens a fresh in-memory referee replaying the whole ledger
  (ReplayReferee.java:199-220).
- Effectful bodies: `beginAttempt/commitAttempt/rollbackAttempt` bracket the lane session; a rollback truncates the
  ledger and DETACHES a mirror whose cursor ran ahead, so later verifies take the fresh path (ReplayReferee.java:104-152;
  MinimalCorpus.java:619-653).
- A side read on the graph's SYSTEM database is DECLINED (ReplayReferee.java:796-801).

### What it would take to be a DECLARED CONNECTION exec opens
Today exec cannot do it, for five reasons, each in code:

1. **One connector per database type, one H2.** `Connectors.of(DatabaseType)` maps `H2 -> H2Connector.INSTANCE`, no version
   dimension (core/src/main/java/com/legend/exec/Connectors.java:22-43). `H2Connector` opens with
   `DriverManager.getConnection("jdbc:h2:...")` (H2Connector.java:93-95, :157-160; `Sessions.open(Url)` Sessions.java:537-546),
   which resolves the driver on core's classpath: **2.5.252**. `ExecutionPlan.Target` holds no server version ("No server
   version: ... one H2", core/src/main/java/com/legend/executionplan/ExecutionPlan.java:1029-1031). A 2.1.214 session needs a
   new `DatabaseType` (or a version in the connection) plus a connector that loads the jar apart -- and
   `Connectors.of(Connection)` matches by `jdbcProduct()` = `"H2"` (Connectors.java:70-79), which two H2 connectors would share.
   The only loader-found connector mechanism is MongoDB's ServiceLoader path (Connectors.java:37-58).
2. **Settings.** A plan's H2 target may declare only `MODE` and `DEFAULT_NULL_ORDERING`, as plain words (H2Connector.java:100-129);
   the referee's `MODE=LEGACY;DEFAULT_NULL_ORDERING=HIGH` are already expressible -- legend-engine's are the edge's
   `PureText.EDGE_CONNECTION` data (core/src/main/java/com/legend/edge/PureText.java:112-118, :138). NON_KEYWORDS is the
   dialect's session statement (H2.java:48). So settings are not the obstacle.
3. **Extension functions.** The referee's sessions alias Java static methods that live in core's TEST sources
   (H2ExtensionFunctions); a target's `session` statements could carry the `CREATE ALIAS` texts, but exec's wall forbids
   exec reaching anything outside its pinned deps (AGENTS.md, `ArchitectureTest.execReachesNoPlanning`,
   tools/deps/core-layers.txt), so those functions would have to become main code reachable from the H2 being opened.
4. **Two databases in one plan.** Each `ExecutionPlan.Sql` carries its own `Target` (ExecutionPlan.java:739, :1044), and the
   runner opens a session per statement by target (`sessions.open(sql.target())`, PlanRunner.java:247, :270, :745, :954).
   But both walkers refuse a plan whose non-system steps name two targets: `ProgramRunner.sameTarget`
   ("a plan whose steps name different targets", ProgramRunner.java:504-510; shape :380-493) and
   `PlanRunner.productSequence` (PlanRunner.java:361-386). The ONE allowed second session is the graph's SYSTEM catalog,
   read-only, routed by `PlanSessions.Given`/`OnCatalog` (PlanSessions.java:126-143, :183-203; ProgramRunner.java:489-493).
   The test body's source is `PlanSessions.of(session, system)`: every non-system target becomes the caller's ONE session
   (Given.open :193-202) -- it does not even distinguish two declared connections. The `Shared` source would open a
   session per distinct target (PlanSessions.java:105-118, `openShared` :269-313), but the program runner refuses first.
5. **Seeding through exec.** A referee target would need its data as the target's loads (`Load` PER_ACQUISITION /
   ONCE, PlanSessions.acquired/openShared, :216-260) -- the RefereeLoad copy is already exec's `LoadStep` shape
   (RefereeLoad.java:21; RefereeCopy.java:39-63), so this part is close; the effect replay and the per-verify temps are not.

Which H2 jar exec would load: as written, **lite's 2.5.252** (`@h2//jar` via `//core:drivers`), never 2.1.214. The JDBC
seam guard (`ArchitectureTest.javaSqlIsFunnelledToTheCharteredSeam`, `JdbcSurfaceCensusTest.REGISTER`) would also have
to register any new opener/loader class.
