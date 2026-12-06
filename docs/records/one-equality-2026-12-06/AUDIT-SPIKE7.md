# Independent audit: one-equality spike 7 (64355378 + table abddfa6b, base main e515db55)

Read only. No Bazel run, nothing tracked edited. "By reading" means not run. Line numbers are at 64355378 unless
marked "main". SQLite behaviour marked "measured" was run with Python's sqlite3 3.53.1, the same engine version as the
pinned `org.xerial:sqlite-jdbc:3.53.1.0` (`tools/deps/jars_table.bzl:133`), on the spike's normal-form SQL copied verbatim.

**Ledger first:** `OneEqualityLedgerTest` over its 24 files, recounted at both commits: main **13,857** (= the pin),
spike **13,869**, **+12** (AssertConditions +7, DatabaseJudge +5). Not counted: SQLite.java **+54 net** (57 added, 3
removed; the claim's "+52" is off by 2) and TypedNativeCall.java **+20 net** (25 added; the claim's "+25" is the
insertions). The honest growth of comparison code is about +86 lines. Nothing is deleted.

## Verdicts

| # | Claim | Verdict | Why (evidence) |
|---|---|---|---|
| 1 | Each side once, main's order; product's comparison over bound sides; no ThreadLocal, no stderr | **HOLDS** | `DatabaseJudge` equals main except the JSON lambda (`:1207-1212`). `theProductsComparison` and `overBound` are main's (`:291-331`). No `ThreadLocal`/`System.err` added in main code (the diff's only prints are the two scratch probes' `System.out`). The spike-6 regression `sidesTheDatabaseCannotHold` should be gone, because this is main's binding. Not run. |
| 2a | `asserted` is a typed fact; `authored()` = `pos != null \|\| asserted`; read by `kindsApart` and `refuseAcrossKinds`; no position borrowed | **HOLDS** (mechanism) | `TypedNativeCall.java:40-42, 99-107`. Read at `Equalities.java:426` and `HeldKinds.java:89`. These were main's only two "pos means authored" reads in lowering. `assertsOwn` marks after `comparedAsInAQuery` (`AssertConditions.java:581, 595, 618, 653, 671`). No `SourceInfo` is copied. |
| 2b | Carried through every rebuild | **HOLDS WITH CONDITIONS** | It is kept by `withChildren`, `with`, `calling`, `withInfo` (`:141-177`). It is dropped by any direct constructor: the 5-arg constructor defaults it to `false` (`:79-83`). `Typer.java:441` (the edition swap) rebuilds that way. That is safe only because the mark is applied after `comparedAsInAQuery`. `LiteCrossTypeRule:255`, `DateShifts:220` and the resolver's rebuilders also drop it, but none of them rebuilds an assert's condition today. `equals`/`hashCode` ignore it, as they ignore `pos` (`:110-120`). The record's javadoc `@param` list does not mention it. |
| 2c | Could a comparison inside a user function called from an assert inherit it? | **NO, by reading** | Only the top call that `AssertConditions` builds is marked. The sides are bound (`overSides`), or lowered as their own nodes (`planCondition`). A function body's `==` keeps the position `notTheQuerys` stripped (`EqualityClasses.java:54-62`). One design point: an assert written inside a helper function's body is now "the author's". `notTheQuerys` already keeps an assert's position there, so this is consistent with main. HeldKinds' javadoc ("one written in a function's body is the function's") says otherwise. |
| 2d | Is `asserted` a one-seam flag? | **NOT A WHO-IS-ASKING FLAG; the user's to classify** | Its value comes from the program (the test's assert) and is the same at every door and edition. On engine/pure doors `comparedAsInAQuery` swaps in the edition's function, and neither `READ` (`HeldKinds.java:61-77`) nor `kindsApart` applies there. No hook type: `OneSeamLedgerTest` cannot see it. By the letter of AGENTS.md's definition, though ("a boolean ... code branches on", "a method answering what am I"), `asserted`/`authored()` look like one. Precedent: the boolean stamp `TypedNativeCall.outsideStore`, read after the type-checker, was pinned and then deleted (`ComparisonDoorReadsRatchetTest.java:62-75`, pin 0). |
| 2e | Effect of K1 | **UNMEASURED; no row moves** | No R7A row moves. The probes cannot reach it. The "held kinds" probes compare a Decimal with an Integer (one family, so never refused). The model has no Float column and no abstract-`Date` property. In practice `DatabaseJudge`'s own `twoTypes`/`apart` (`:205-236`) takes most cross-family pairs before any `==` is built. What K1 newly allows, by reading: (i) a planning refusal (`HeldKinds.java:127-142`) of a database-judged assert whose two sides are open-typed and read from DATE vs TIMESTAMP (or exact vs Float) columns. Bound values are always `Column`s, so `aColumn` is always true. The host judge would answer `AssertFailed`, so the judges disagree. (ii) `refuseMixedDays` on assert sides. (iii) `kindsApart` answering false for assert conditions. Its stated purpose, deleting `DatabaseJudge`'s own T2/T3 reading, is not done. |
| 3a | SQLite: `=`, `<>`, null-safe pair, `<`..`>=`, `IN`, `SAME_IN_*` rows read S399's normal form; rtrim gone | **HOLDS for those arms** | `SQLite.java:1700, 1706, 1707, 1926, 1946-1975, 1983-1986`. It applies only when both operands' type facts are `TIMESTAMP`. No K2 rtrim (the `rtrim`s left are unrelated). |
| 3b | "Every date-time comparison" | **DOES NOT HOLD** | Still raw text on SQLite: list membership `SqlExpr.Membership` (`SQLite.java:1175-1187`, `json_each ... WHERE __e = needle`). That is the TSV's surviving judge split "contains store date-time" (host pass, database `AssertFailed`). Also `EqForm.dateForm` (`EqForm.java:51-52`, `CAST(timestamp AS VARCHAR)` = raw text against `instantOfText` on the other side): the surviving split "k2 max". So follow-up 5e's "SQLite's two max() gaps close" is **not** reached by spike 7. Also raw: `ORDER BY`/sort, `MIN`/`MAX`, `LIST_MIN`/`LIST_MAX` (`:2356-2357`), `DISTINCT`/`GROUP BY`/`LIST_DISTINCT`, window `ORDER`/`PARTITION`, `indexOf`. Also any pair where one operand's type fact is not `TIMESTAMP` (unknown included), and an `IN` list with one non-TIMESTAMP element (e.g. NULL). |
| 3c | Is the nine-digit cast exact for every text the product holds? | **HOLDS WITH CONDITIONS** (measured) | Exact for `YYYY-MM-DD HH:MM:SS[.f1..9]` (lite's literals: `timestampLit :771`, MatchFold pads hour/minute; loads: `isoCheck :3467-3477`). `10:00`, `10:00:00`, `10:00:00.000` all give `...10:00:00.000000000`. `59.9996` does not roll over, because 3.53.1's parser truncates sub-ms. The exactness depends on that SQLite behaviour. Not exact, all text the CHECK lets in (`GLOB '... HH:MM:SS*'`): `2020-02-30` normalizes to `2020-03-01`, so the two compare equal; hour `24`/second `60` texts pass through raw; a zone suffix is shifted to UTC; more than 9 nonzero digits RAISES inside a product query (the judge's `JUDGED_INSTANT_NOT_HELD` text). All are foreign or invalid data, not lite's own. |
| 3d | Does normalizing inside `SAME_IN_ANY_ORDER`'s grouping change a printed value? | **NO** | The riding rows (args 3-4) feed `SameValuesForm.boundOnce`'s Boolean only (`AnsiSqlRenderer.java:1409-1431`). Records come from the held columns. The TSV shows no record text moved. List rows from `Equalities.sameValues` are already normalized by `SideEqualities.instants`, so `instantRows` normalizes them twice: harmless, but costs. |
| 3e | Ordering vs `==` on SQLite | **STILL INCONSISTENT** (measured) | `<`/`<=` now agree with `==`. But `'..10:00:00'` and `'..10:00:00.000'` are: `==` true, `<` false, yet `ORDER BY` puts the shorter first, `rank()` gives 1, 2, and `DISTINCT`/`GROUP BY` give 2 groups. That breaks S399's tie rule and the equality rule's "the deduplications, joins and ordering all hold to it". On main SQLite was consistently text (wrong but self-consistent). The spike leaves it half by instant, half by text. Different instants still order correctly as text (seconds always present), except years past 9999 (`12020 < 2020` true both ways; a pre-existing defect the normal form does not fix). |
| 3f | Cost | **NOTED** (by reading; timing probe below) | Each date-time comparison becomes two ~560-character scalar subqueries with `strftime`. A column side is computed per row. No index on the column can be used (a PRIMARY KEY date-time included), and a date-time join becomes a nested loop evaluating the form per pair. An `IN` of N literals writes N+1 subqueries. The time-series documents' SQL size (`TsDocumentsTest` `SQL_CAP`) and run time on SQLite are unmeasured. |
| 4 | JSON: `==` / `hasSameElements` over named bound values via `SidePlanner.over`; nothing by hand | **HOLDS WITH CONDITIONS** | Nothing is written by hand (`DatabaseJudge.java:1203-1212`). For an ordered root (`r == null`) the SQL is the same as main's (`eNode`/`aNode` were already named variables). **Unordered root (an actual whose order the query does not define): by reading, a regression.** `Lowerer.over` gives no rows. `RootComparison`'s `sideRows($e)` is null (`RootComparison.java:200-206`), so `Equalities.sameValues` writes a 2-argument `SAME_IN_ANY_ORDER`, which `AnsiSqlRenderer.sameValues` refuses (`:1416-1421`). That covers every dialect but DuckDB (H2, SQLite, Postgres, Trino, Snowflake, Databricks, BigQuery, MariaDB/MySQL, ClickHouse; Mongo refuses too). Main passed the rows (`overSides`), so it answered the multiset there (`SameValuesForm`), at least on SQLite. On H2 the root's element rows may refuse first (not checked). Not measured: the store-JSON probe never typed (`toJSONString` is not a lite function). |
| 5 | 282 rows; 10 move, all SQLite queries, each equal to DuckDB/H2; no assert answer moves | **HOLDS (count); coverage overstated** | 234 R7A + 48 R7Q. The 10 MOVED rows are all `R7Q SQLite`, each now equal to both others. No R7A row moves. Judge splits (host vs database, one side passing) are the same 5 on both commits: SQLite "contains store date-time", SQLite "k2 max", H2 "list" (the **host** judge's SQL is an H2 syntax error), H2 "mixed list", H2 "store optional empty". Dead probes: the three multi-row tables (`AB`/`BA`/`ABB` use `\\n`, so both sides print `[]` and identical tables "fail"); "table store dates" (String cells); "json store document" (type error); "held kinds" (same family); "contains date-time precision" (refused on H2/SQLite); "dt list ==" / "hasSameElements" / "sort" on SQLite (refused, or ties invisible). Answers are cut at 240 characters. |
| 5b | Are the 10 S399's ruled answers? | **YES** | Instant equality and ties (S399, `SEMANTICS_REGISTER.md:275`). Main's SQLite answers matched legend-pure's (precision-as-written, coarser first) by accident of text. They now take lite's ruled departure, already recorded. No new row or ruling is needed for these 10, but they are moved answers to list for the user. |
| 6 | Code C stays, by design of item 1 | **HOLDS** | `overSides`, `boundSides`, `overBound`, `SidePlanner.overSides`, `amongRows` and `sameBoundDates` are all still called (`DatabaseJudge.java:307, 704`). JSON leaves Code C, so it has one caller fewer, but nothing is deleted. |
| 7 | Ledger 13,869 vs 13,857 (+12) | **HOLDS** (recounted) | See the top. A raise needs the user's word, or 12 lines deleted. |
| 8a | Hidden fallbacks or defaults (invariant 4) | **MINOR, no scaffolding** | (i) The 5-arg constructor's silent `asserted=false` (row 2b). (ii) `byTheirInstants` and the `IN` arm quietly keep raw text when an operand's type fact is not `TIMESTAMP`, unknown included. A stricter arm would refuse a date-time against an unknown-typed operand. (iii) `assertsOwn` passes a non-call through unmarked, which is fine today. |
| 8b | New hooks or call sites | **NONE** | No interface, no function-typed field. `DatabaseJudge` already calls `SidePlanner.over` (`:565, 606, 755, 816`). `authored()` is not on a hook type. |
| 8c | Overstated | **YES** | "Every date-time comparison" (3b). "Widened probes" (5). "+52/+25" (top). The JSON route "refused on H2 and SQLite": it is every database but DuckDB, and it is a refusal where main answered. |

## Background timing (measured, sqlite3 3.53.1, 200,000 rows, an index on the column)

See the table at the end of this file: a filter goes from ~0 to 0.37 s on 200k rows, and a join from ~0 to 1.2 s per outer row.

## What blocks landing

1. **JSON unordered root (claim 4):** by reading, a database-judged `assertJsonStringsEqual` over a store document with no
   defined order is refused on every database but DuckDB, where main answered. Fix: pass each name's rows to
   `Lowerer.over`, or keep `overSides` for JSON. Then measure: corpus on H2, and an unordered-root body on SQLite and
   Postgres.
2. **SQLite is half by instant, half by text (claims 3b, 3e):** follow-up 5e's bar ("one normal form for every date-time
   comparison on SQLite, measured over all those shapes") is not met. `Membership`, `EqForm.dateForm`,
   sort/`MIN`/`MAX`, `DISTINCT`/`GROUP BY`/window and `indexOf` still read text. The two SQLite judge splits remain.
3. **K1 is unmeasured and changes refusals (claim 2e):** no probe reaches it. If kept, it needs probes that hit
   `HeldKinds` (an abstract `Date` over DATE vs TIMESTAMP columns; Number over INTEGER vs DOUBLE), run under both judges.
4. **The ledger goes up +12**, and +86 counting SQLite and TypedNativeCall. The pin moves only on the user's word.
5. **No test pins any of it:** the two probes assert nothing and are registered in `runner_tests.bzl`; they must not
   land. Not run: `AssertBarTest` (S399 rows, `eachBodyIsOneOutcomeUnderEveryJudgeOnEachDatabase`,
   `sidesTheDatabaseCannotHold`), core's SQLite suites, `//pct:pct_sqlite`, the corpus, the time-series documents.

**Separable?** Yes. The SQLite hunks depend on nothing else in the spike, and they change product answers on SQLite
only, at every door. They are not landable as "S399 on SQLite" until 3b/3e are closed or each remaining gap is a
register row. A landing needs an asserting test of the 10 shapes (plus `>`, `>=`, a NULL in the null-safe pair and in
`IN`, a store join), and runs of `JudgedInstantTest`, `SqliteIsoCheckTest`, `AssertBarTest`'s S399 rows,
`//pct:pct_sqlite`, `TsDocumentsTest`/`TimeseriesLibraryTest` (SQL size, speed) and `RootComparisonTest`.

## What the user must rule on

1. **Is `asserted` acceptable?** It is a boolean stamp on the typed call that lowering reads, like the deleted
   `outsideStore`. It extends main's "a position means authored" reading. Or must the type-checker settle it?
2. **Should a database-judged assert be refused like `==`** for sides typed only by their columns (HeldKinds), including
   an assert inside a helper function's body? K1 starts this without saying so. It was spike 6's ruling 2, still open.
3. **SQLite, one of three:** (a) normalize every comparison, ordering, grouping and membership, at a per-row cost and with
   no index use; (b) store and write one normal form (literals and loads in the nine-digit text, the ISO CHECK
   requiring it), so text order and text equality are the instant everywhere, at no run-time cost. To check first:
   nothing reads a SQLite date-time's written precision; (c) land the operators only, with register rows for the
   remaining gaps.
4. **The JSON route:** named values with rows, or keep `overSides` for JSON. Either way, Code C stays for now.
5. **The +12 ledger raise.**
6. **Side findings, outside this spike** (present on main): H2 "list" assert, where the host judge's SQL is an H2
   syntax error (`CAST(NULL AS BIGINT[*][])`, probe row R7A H2 list HOST). SQLite date-time ordering is wrong for
   years past 9999.

## Timing (measured; sqlite3 3.53.1 = the pinned engine; the spike's normal-form SQL verbatim; 200,000 rows, an index on the column)

| Query | Raw text (main) | Normal form (spike) |
|---|---|---|
| `WHERE at = <literal>` (2 rows match) | ~0.000 s, index used | 0.369 s, full scan; 59 -> 1,549 SQL characters |
| 5 rows joined to 200,000 on `at` | ~0.000 s, index used | 5.919 s (~1.2 s per outer row; a 200-row join would take minutes) |

Script: `/tmp/claude-0/s/840299938062/scratchpad/s7probe/perf2.py` (the normal form: `s7probe/norm.py`).
