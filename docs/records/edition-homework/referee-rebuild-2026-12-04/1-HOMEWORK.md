# 1. Homework: how the referee works today, measured over the corpus

The referee rebuild's homework (the orchestrator's brief of 2026-12-04; the user: "kick off the research and homework
and spike piece of referee rebuild so we get a deep understanding and real spike code that proves it out"). Base:
`ceaeacbdc` on `claude/c07-wip-z7trsb`. Every count below is MEASURED by a corpus pass with the spike's step-0
counters (commit `ce2ed1c2a`, no behaviour change: the same pass/fail as the base on both lanes), read from each lane's
`host.log` (`[referee-spike] outcome` and `[referee-spike] cmp` lines). The class-by-class reading, the door's record
field by field, every special case with its code site, the referee's comparison rule by rule and the product's
capabilities are the three appendices (`appendix-A-classes.md`, `appendix-B-compare-and-db.md`,
`appendix-C-product.md`), written by read-only research agents with file:line citations and spot-checked here.

## 1.1 The referee in one paragraph

The corpus's door (`compat.SqlTextAtTheDoor`) recognises an assert on legend-engine's SQL text and replaces it by a
generic node carrying a 15-field record (`Judged`); the test planner plans the golden and our rows as sides
(`testplan.EdgeJudgedPlans`); at the verdict the run hands the edge the typed sides (`testexec.EdgeHearing`, through
`compat.Appeals`), and the harness replays legend-engine's golden SQL on a reference H2 of its own -- legend-engine's
2.1.214, loaded from a jar by a class loader of its own, `MODE=LEGACY;DEFAULT_NULL_ORDERING=HIGH`, legend-engine's H2
extension functions aliased in -- seeded from a ledger (`compat.RawLedger`) the compatibility edge fills with each seed
step's H2 copy (`testplan.RefereeCopy`, `compat.CompatEdge`), emulating parts of legend-engine's executor (parameter
holes, in-list temp tables, plan-template helpers, enum decodes, the zone), and compares rows with its own comparison
(`spec/.../harness/RefereeVerify`), a third beside the product's and the host judge's.

## 1.2 Its classes and sizes (lines, `wc -l` at the base)

| Where | Class | Lines | Role |
|---|---|---:|---|
| compatibility main | `SqlTextAtTheDoor` | 1,154 | recognise the assert, build the record; the verdict's front |
| | `SqlTextVerdicts` | 428 | shape finders over the typed tree |
| | `EdgeCodec` (part) | 373 | the record in the plan's JSON (shared with other extensions) |
| | `SqlTextReferee` | 236 | golden-text shapes, fixed parameter bindings |
| | `SqlReplayReferee` | 172 | the referee's interface |
| | `CompatEdge` | 157 | fills the seed ledger at run |
| | `SqlTextReads` | 144 | unpaged population, enum decodes |
| | `RawLedger` | 141 | the seed ledger |
| | `AppealJson`, `Appeals`, `AppealRun`, `Appeal`, `EffectTexts`, `RefereeLoad` | 125+72+36+68+28+34 | hearing, codecs, records |
| | `SqlTextRuns` | 91 | the verdict's rows leg |
| test runner main | `EdgeJudgedPlans`, `RefereeCopy`, `EdgeHearing` | 86+85+71 | planning the node; the seed copy; the hook |
| core main | `TypedJudgedAtEdge`, `edge.SqlTextInputs` | 71+70 | the node; the door's inputs |
| harness (spec test) | `RefereeVerify`, `ReplayReferee`, `PlanReplay` | 1,417+833+406 | the comparison; the replay; the plan-template replay |
| harness (test) | `EngineH2Referee`, `RefereeBackend` | 174+31 | the reference H2 |

About 6,400 lines in all, about 2,650 of them in the harness's test sources; and one pinned jar (H2 2.1.214,
`tools/deps/jars_table.bzl`).

## 1.3 The judged asserts, per lane (step 0's counters)

| | DuckDB | H2 |
|---|---:|---:|
| SQL-text asserts judged at the verdict | 1,684 | 1,642 |
| ... in tests | 1,554 | 1,517 |
| MATCH | 1,610 | 1,571 |
| DIVERGED | 13 | 10 |
| DECLINED by the referee | 33 | 31 |
| a foreign dialect's golden (DB2 18/17, Composite 3) | 21 | 20 |
| our rows underivable | 7 | 10 |

By form (DuckDB): `assertEquals` 924 (860 match), `assertSameSQL` 455 (445), `assertEqualsH2Compatible` 305 (305).
(The brief's 1,660 / 1,598 / 13 / 28 are the same run counted per verify call; these are per assert.)

## 1.4 Each field of the door's record and each special case, with how many asserts need it (DuckDB / H2)

Of the judged asserts (all / those that MATCH):

| The record's field or special case | DuckDB all / match | H2 all / match |
|---|---:|---:|
| our rows read under a mapping (`mappingFqn`) | 1,625 / 1,554 | 1,583 / 1,515 |
| the golden a literal the door read (`golden`) | 1,597 / 1,536 | 1,555 / 1,497 |
| ... computed at the verdict instead | 87 / 74 | 87 / 74 |
| compared as a multiset (`ordered` false) | 1,564 / 1,492 | 1,525 / 1,456 |
| the chained-plan warning stripped (`strip`) | 1,194 / 1,158 | 1,173 / 1,139 |
| a graph fetch's extent (`extentSubset`) | 431 / 419 | 413 / 401 |
| enumerations in scope (`enums`) | 150 / 136 | 145 / 132 |
| ordered, with sort keys (`ordered`, `sortKeys`) | 120 / 118 | 117 / 115 |
| a plan text with `${...}` holes (`spellings`, `planBindings`) | 65 / 33 | 65 / 33 |
| a paged chain's population (`population`) | 49 / 47 | 49 / 47 |
| an in-list seed (`seed`) | 42 / 42 | 42 / 42 |
| a plan text replayed as its one SQL node | 40 / 19 | 39 / 19 |
| a plan text replayed whole (`PlanReplay`) | 19 / 14 | 17 / 14 |
| a foreign dialect (`contract`) | 21 / 0 | 20 / 0 |
| named in-list temps (`temps`), the zone shift | 2 / 2 | 2 / 2 |

The comparison features the matches lean on (tests among the matching tests, from the `cmp` lines):

| Feature | DuckDB | H2 |
|---|---:|---:|
| compared as a multiset (an unordered chain) | 1,330 | 1,298 |
| a golden DECIMAL column against our Float | 87 | 88 |
| column labels that differ from our names (position decides) | 55 | 52 |
| a golden timestamp against our date (text equal) | 39 | 38 |
| page membership (a paged chain) | 36 | 36 |
| an enum code decoded on the golden's side | 19 | 20 |
| a Float within 2 ULP | 17 | 5 |
| a golden timestamp against our date-time with sub-seconds | 17 | 3 |
| a golden INTEGER against our String | 10 | 11 |
| golden-only stitch keys dropped (graphs) | 8 | 8 |
| in sequence where the sort keys were unmappable | 8 | 7 |
| the microsecond floor | 7 | 7 |
| a single-column all-NULL golden row dropped | 2 | 2 |
| a golden STRING against our Boolean | 2 | 2 |
| a golden row fan-out collapsed | 1 | 1 |

## 1.5 The referee's comparison beside the product's

Written out rule by rule in `appendix-B-compare-and-db.md` sections 1 to 3. In short: the referee compares untyped
TEXT (every number through `BigDecimal.stripTrailingZeros()`, a String `'1'` equal to an Integer 1, date-times floored
to microseconds), columns by POSITION, rows as a multiset unless our chain is ordered (then in order with ties
grouped), with a 2-ULP float tolerance, page membership, and two golden-side row drops. The product's `==` of two
tables compares columns by NAME in order and rows strictly in order, cells by type (an Integer and a Decimal by value;
a Float never equal to an exact number; a date never equal to a date-time), no tolerance; `hasSameElements` is the same
in any order. Every difference, and how many matches depend on it, is the table above; the spike (section 3) measures
what the product's comparison answers for each.

## 1.6 The reference database

legend-engine's H2 2.1.214 (`tools/deps/jars_table.bzl:47-55`, tied to legend-engine's POM by `EngineH2VersionPinTest`),
never on a classpath: its jar's path in `-Dlegend.referee.h2`, loaded by a class loader that reads `org.h2.*` from it
first (`EngineH2Referee`); lite's own H2 2.5.252 is the one on the classpath (`//core:drivers`). Opened as
`jdbc:h2:mem:<name>;NON_KEYWORDS=...;MODE=LEGACY;DEFAULT_NULL_ORDERING=HIGH` (user `sa`, the JVM's GMT), legend-engine's
H2 extension functions aliased in on every session (`H2ExtensionFunctions`, core's TEST sources). Seeded per package
session from the seed ledger (each seed step's H2 copy, written in lite's H2 spelling, file loads by `CSVREAD`; the
texts of effects); one mirror per package session, poisoned by a seed it rejects; a fresh in-memory referee replaying
the whole ledger otherwise.

To be a declared connection the product plans against (appendix B, section 4): exec opens H2 through one connector and
`DriverManager` (2.5.252), with no version field; the extension functions are test code exec cannot reach; and exec
refuses a plan with two non-system targets (`ProgramRunner.sameTarget`) and hands a test body's one session to every
target (`PlanSessions.Given`). The settings are not a blocker: `MODE` and `DEFAULT_NULL_ORDERING` are already plan data.

## 1.7 What the product already has, part by part (appendix C)

| The design needs | The product today |
|---|---|
| raw SQL on a connection | `executeInDb(<literal>, conn)` typed as a raw grid (`TypedRawSqlRelation`), planned as `SqlSource.RawSql`, its columns the driver's (a whole grid's admitted cell kinds are a closed list); the connection argument is read statically for its LANGUAGE only and the statement runs on the body's one session ("the connection argument is NEVER evaluated", `BodyDriver`) |
| a body with two targets | no: a test plan has one session target; exec refuses a second (`ProgramRunner.sameTarget`), the one second session being the read-only system catalog; `->from(otherRuntime)` adds that runtime's seeds to the same session; a body naming two runtimes and given none is refused |
| a table comparison across two databases | no: the database judge writes both sides into one statement; the host judge refuses "the sides of X read stores on two databases"; and a raw grid reads no store, so it counts as store-free and is planned onto the OTHER side's database (a silent trap: the golden would run on the lane's database) |
| loads and seeds as plan data | yes, per target and per dialect (`LoadPlanner`, `CsvSeed`); the H2 copy of each seed step exists (`RefereeCopy`) but as a supplier handed to the JDBC mirror, not as a second target's loads |
| typed golden columns | the driver's types (`WireTypes`): no declared Pure type; a NULL-typed column refused by name |

## 1.8 The three assert forms (legend-engine 4.144.1's sources, appendix C section 7)

All three compare SQL TEXT, never rows: `assertEquals('<sql>', $result->sqlRemoveFormatting())` or over
`toSQLString(...)`; `assertSameSQL(sql, result)` is `assertEquals(sql, sqlRemoveFormatting(result))`;
`assertEqualsH2Compatible(legacy, upgraded, actual)` picks the golden by `executeInDb('SELECT H2VERSION();')` -- a raw
read of its own. lite writes no SQL text of legend-engine's (the user's ruling of 2026-12-04), so the rows decide.
