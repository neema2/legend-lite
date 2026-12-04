# 4. Round 2: the audit answered by measurement (2026-12-04)

The independent audit of round 1 (`docs/records/edition-homework/builds-2026-12-04/audit-referee-spike.md` on
`claude/c07-wip-z7trsb`) withdrew round 1's headline (88% strict / 93% with the cast): it measured something other than
the design. This round measures the design's own forms, joins every number per assert, and commits the counting so it
reproduces. **Where this file and files 2 and 3 differ, this file holds.** README.md is rewritten from it.

## 4.1 What was measured, and how it reproduces

- **The reference is legend-engine's H2 2.1.214, opened by the harness and handed to exec as a session** (the audit's
  S8 branch for F1): the golden is an ordinary test body (`executeInDb('<golden>', <an H2 connection>)`) planned by the
  test planner and run by exec on that session (`SessionSource.given`). Exec loads no jar; `Sessions.check` matched it
  as H2. Every golden the referee compared on its flat path was read this way after the body's run (the runtime wall
  forbids it during the run: 3.2), on a fresh connection seeded from the referee's own ledger (a measurement crutch; the
  design's setup is planned per target, M6 below).
- **Each assert joined**: one `[referee-spike] outcome2` line per judged assert (a sequence number, the assert, the
  door's features, the referee's verdict) and one `new2` line per golden read, with the same sequence number.
- **The verdict forms**, each under the CORPUS's equality (legend-engine's code: `HostEquality.AS_WRITTEN_IN_PLACE`, an
  Integer and a Decimal of one value NOT equal), not lite's: as today's referee orders it; unordered (the form that
  plans: `assertSameElements`); sorted by our sort keys then in order (the ordered form that plans, 4.3); the
  product's own per-column cast (4.4); and the Java stand-in of round 1, for comparison.
- **Reproduce:** `round2/count.py` over `round2/spike-duckdb.txt` and `round2/spike-h2.txt` (the `[referee-spike]` lines
  extracted from each lane's `host.log`): `python3 -I count.py spike-duckdb.txt spike-h2.txt`. The probes are
  `round2/PROBES.md`. Commits: this branch, from `ce2ed1c2a` (step 0) to the round-2 commits.

## 4.2 The honest number

Every one of today's matches, declined BY NAME in this order where the design cannot write it, the rest judged by the
form that plans:

| | DuckDB | H2 |
|---|---:|---:|
| today's matches (the referee on 2.1.214) | 1,610 | 1,571 |
| declined: a computed golden (no literal to read; M3) | 74 | 74 |
| declined: a plan text (holes and bindings, a single SQL node, a multi-node replay) | 12 | 12 |
| declined: a paged chain (page membership) | 45 | 45 |
| declined: the referee's in-list temp tables | 44 | 44 |
| **not measured: a graph fetch or an object result** | 392 | 374 |
| declined: an enum decode changed a cell (no counterpart) | 20 | 21 |
| refused by the product (a multi-node plan's `TDSVAR`) | 2 | 2 |
| **measured by the form that plans** | **1,021** | **999** |
| ... still MATCH, strict (the corpus's equality) | **897 (55.7% of all matches)** | **877 (55.8%)** |
| ... still MATCH with the product's own cast (judged unordered: the 27 order-only losses of 4.3 come on top for the ordered asserts) | **973 (60.4%)** | **951 (60.5%)** |
| ... (round 1's Java stand-in for the cast, for comparison) | 979 (60.8%) | 957 (60.9%) |

**So: 56% of today's matches survive strictly, 60% with the product's cast; and the 392 graph fetches (24%) are
unmeasured, so the ceiling, if every one survived, is about 85% (973 + 392 of 1,610).** The 392 are the one bucket that decides
whether the form is worth it, and they need a door rewrite of their own (F4).

The declines' sizes (each by the door's own feature, so a match with two reasons counts once, under the first):
the computed goldens are 74 on both lanes (M3); the paged chains 45, more than round 1's 33 because round 1 counted
only those that reached the flat path; the in-list temp tables 44 (42 seeded in-lists, and 2 more whose verify needed
the referee's extras).

## 4.3 M2, the ordered form

A raw grid cannot be sorted: `executeInDb(...)->sort(~v)` is refused while typing ("unknown column 'v' in ()": the
columns are late-bound). **Cast each column first, and the ordered form plans and runs**
(`->extend(~w:r|$r.v->toOne()->cast(@Integer))->select(~w)->sort(~w->ascending())`, `assertEquals`: pass, PROBES.md).
Measured: 118 of today's matches are ordered on DuckDB (112 with sort keys). Of the 108 measured with the golden
sorted by our keys: 51 match in order, 28 hold the same rows in another order (the keys tie, and the golden's ties fall
otherwise), 29 diverge in their values too. So the ordered form, written honestly, loses about a quarter of the ordered
asserts to ties alone; the product's own rule for a sort is "strict on its keys, ties free" (the print rule's S131),
which an `assertEquals` of two sorted tables does not yet hold. Declining the order (comparing them unordered) keeps
them, and silently drops the order check the referee makes today. Neither is free: the user's to rule.

## 4.4 M4, the cast as a product construct

**The construct exists:** `->extend(~[c0:r|$r.'<the golden's column>'->cast(@<our declared type>), ...])->select(~[c0,
...])`, written by the door after the raw read (PROBES.md: it plans and runs on DuckDB and H2, NULLs included;
`toFloat` is refused, the column being `Any`). The measurement writes exactly that into each golden's read
(`ProductGolden.castChain`).

**It found a product defect first:** on H2, the product writes a raw grid's column bare (`"t0".fullName`), H2 folds it to
FULLNAME, and every mixed-case label is refused ("Column t0.FULLNAME not found"): 1,000+ of the corpus's goldens. A raw
grid's column is the label its database reported, case and all, so it must be written delimited. Fixed on this branch
in one line (`lowering.Fold`: `Column.physical(raw.alias(), column, true)`); core's and the test runner's raw-grid
targets stay green (`//core:core_tests_{exec,builtin,server,testdatagen}`, `//test-runner:runner_tests_{exec,testplan}`,
`//compatibility/test-runner:tests`). It is a finding for the product, independent of the referee: a user's
`executeInDb('select 1 as "fullName"', ...)` read by its column fails on H2 today.

Measured with the product's cast written into each read: 973 survive on DuckDB, 951 on H2, against 979 and 957 with
round 1's Java relabel. Six differ, both lanes alike: 2 the product refuses (`$r.'x'->cast(@Boolean)` over a String
column holding 'true' is planned, and exec then refuses the value -- "column 'c1' is declared Boolean, and the driver's
value, a java.lang.String true, is not of that kind": the cast to Boolean is a relabel, not a conversion, a second
product finding); 4 more (5 on the whole flat set) the product's cast makes diverge where the relabel matched (the
`contractmoneyscenario` and join-isolation tests; the cause was not read).

What the cast needs that the door does not have: our columns' declared types, known only after type-checking, where
the door works program to program before the planner. The door would write the cast as the typer's job (a function the
typer resolves against the other side's declared types), or the test planner would. That is unbuilt and now in the
estimate (4.8). And the cast makes a type difference undetectable by construction (the golden takes our types); it is
defensible as legend-engine's own result typing for a declared numeric column (its `dataTypeTransformer`), and not for
a `Number` column, where legend-engine keeps the wire's kind (S7): the 40 `Number` columns below stay diverged.

## 4.5 What still diverges (strict), by the column whose VALUES differ

The label is now the first column whose own values differ as a multiset, with both sides' kinds (S1's correction; round
1's label read the first column whose type NAMES differed, and four of its rows were impossible). DuckDB, of 124:

| Count | The column that differs |
|---:|---|
| 52 | a golden Decimal against our Float (legend-engine's H2 types a computed column DECIMAL under `MODE=LEGACY`) |
| 40 | a golden Decimal (39) or Integer (1) against our `Number` (carried as a Double) |
| 2 | a golden Decimal against our Integer |
| 1 | a golden String against our Boolean |
| 2 | the row count (the referee's own leniencies: a golden NULL row dropped, a fan-out collapsed) |
| 27 | the order only (4.3; the same rows, ties ordered otherwise) |

No date and no enumeration column diverges once the enum decode's 20 are declined by name.

## 4.6 M1, whose comparison

The comparison measured is the host judge's (`testexec.Equality` under `HostRules`), called by the harness: compatibility's
one judge under tenet 5 of the six, NOT the product's database comparison (`planner.RootComparison`, `hasSameElements`),
and NOT planned as an assert (so a planner refusal is not seen; the probes stand in for that, 4.3 and 4.4). The design's
rewritten assert would be judged the same way: by the host judge in compatibility, under legend-engine's equality.
Measured, lite's equality and legend-engine's differ by 2 asserts on DuckDB (1,079 against 1,077 flat matches) and 0 on
H2: the strict number does not hang on it.

## 4.7 M6, S6 and S8: the plumbing, again

- **Two programs (F5's B) keeps a copy of the data.** A second program cannot run during the body's run (3.2), so the
  golden runs after it, on a reference rebuilt to the assert's moment: a ledger or a copy -- the very mechanism the
  rebuild deletes -- and wrong for an assert in the middle of a body whose later steps change the data. This round's
  measurement IS that branch, crutch and all (it replays the referee's ledger). Its cost: the ledger stays.
- **One program, two targets (F5's A)** needs, beyond round 1's list: the reference as a connection element of its own
  that the harness's overlay declares (so placing a raw read by its connection never asks "is this the corpus's
  reference": the corpus's own `^TestDatabaseConnection(type=H2)` setups must keep running on the lane, S6); the
  attempt-and-rollback brackets across two sessions; legend-engine's H2 extension functions, which are static methods
  in the tests' sources, so the harness's session must carry them -- which it does when the harness opens the session
  (F1's branch C below).
- **F1, branch C (new): legend-engine's 2.1.214, opened by the harness and handed in as a session.** No jar in exec, no
  version on a connection; the extension functions are aliased by the harness as today. Measured here: it works
  (every number of this round). It keeps `EngineH2Referee` (174 lines) and the jar's pin.
- **F5, branch C (new): one target, the golden adapted to the lane** (build 8's `H2Text`, parked on
  `claude/build-raw-sql-f4703r`). No plumbing at all; but it judges legend-engine's SQL as the lane's database reads it,
  not as legend-engine's database answers it, so it measures our adaptation, not legend-engine. Not measured.

## 4.8 The deletions and the build, corrected (S5, Q7)

**Deleted whole** (lines at the base): `SqlTextRuns` 91, `SqlTextReads` 144, `SqlReplayReferee` 172, `RefereeLoad` 34,
`Appeal` 68, `CompatEdge` 157, `AppealRun` 36, `AppealJson` 125, `EffectTexts` 28 (compatibility); `EdgeJudgedPlans` 86
(test runner); `TypedJudgedAtEdge` 71 (core); `ReplayReferee` 833, `RefereeVerify` 1,417, `PlanReplay` 406 (the harness):
**3,668 lines**, plus `EngineH2Referee` 174 and `RefereeBackend` 31 only if F1's branch A (the product's own H2) is
ruled. **Kept, in part, because they have other users:** `Appeals` (72: also the print rule's hearing and `caught`),
`RawLedger` (141: PCT's channel B and `HarnessDoor` pass its recorder), `RefereeCopy` (85: core's `Databases` and
`CsvSeed`, the test planner's `EffectPlanner` and `TestKinds`). The "about 550 in part" of round 1 is not itemized and is
withdrawn.

**Built** (none of it estimated from a file list; each is a separate piece): the product's two-target plumbing (exec's
session per target, a raw read placed by its connection element, the host judge's sides on two targets, the setup
planned per target, transactions across two sessions); the typed cast (the declared types reach the cast: 4.4); the
ordered form's tie rule (4.3); the graph-fetch projection (unmeasured, the largest bucket); the guard and ledger moves
(`OneSeamLedgerTest`, `CoreContractLedgerTest`, the rules on exec's one target). Round 1's "three to four builds" holds
only if the graph fetches, the ordered asserts and the computed goldens are declined.

## 4.9 The Q3 finding

On the product's own planning entry, a runtime given by the caller silently wins over a `->from(<another runtime>)` the
query names (PROBES.md). Documented as written (`PlanMaker.runtimeOf`), never refused where the two differ. Its own
finding for the user; round 1's "silent wrong-database trap" was the test road's ruled D2 behaviour, and not silent.

## 4.10 Timings (each corpus pass alone)

| Commit | DuckDB pass | H2 pass |
|---|---:|---:|
| the base `ceaeacbdc` | 87 s | 55 s |
| round 2 (each golden read again by the product on 2.1.214, twice with the cast) | 97 s | 72 s |

The round-2 pass reads every flat golden two more times after the body (the read, and the read with the cast) on a
fresh, re-seeded connection: it measures the answers, not the program form's cost, which still cannot be measured
without its plumbing.
