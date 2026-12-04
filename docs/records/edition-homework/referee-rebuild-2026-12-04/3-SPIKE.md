# 3. The spike: real code, measured by the real lanes

> **Superseded by 4-ROUND2.md where they differ:** round 1 measured on lite's H2 2.5.252 under lite's equality, with the
> cast as a Java relabel, ordered asserts compared in order, and the declines counted only on the flat path; its cause
> labels read the first column whose type NAMES differed (four rows impossible), and its "declined by the product: 40"
> was 33 of the spike's own skips. Round 2's numbers are joined per assert and reproduce from `round2/`.

Branch `claude/spike-referee-f4703r` (from `ceaeacbdc`). Every number is a corpus pass run ALONE on this container
(each lane's judge rebuilt by itself, the disk cache off), read from the lane's `host.log`.

## 3.1 What was built, step by step

| Step | Commit | What it does |
|---|---|---|
| 0 | `ce2ed1c2a` | counters only (`[referee-spike] outcome` per judged assert, `cmp` per comparison feature); the same pass/fail as the base |
| 1 | `3cdb13cd6` | the golden read BY THE PRODUCT (an ordinary test body, `executeInDb(<golden>, <an H2 connection>)`, planned by the test planner and run by exec, its rows typed by exec) and judged by the host judge's `testexec.Equality` (lite's rules), on the product's own H2 2.5.252 in legend-engine's settings (`EngineH2Referee` no longer loads legend-engine's 2.1.214) |
| 1b | `7f88e9e98`, `3ee5d64e9` | the same read DEFERRED until the body's run has returned (step 1 was refused by the runtime wall, below); the referee's own verdict still decides, so each lane's pass/fail moves only by the H2 version |
| 1c | `3eb07bb69` | a second verdict: each golden column cast to our column's declared type first (one cast a value, as a door could write it) |
| 2 | this branch's last commits | a probe test (`TwoConnectionProgramSpikeTest`): the door's program stated as a test body, run through the product, to see where today's product stops |

## 3.2 The first result: the runtime wall says where the golden must be read

Step 1 planned and ran the golden's program at the verdict, inside the body's run. `RunScope` refused it, by name:
"the runtime wall: parse a model (phases A and B) while a plan runs" (rule 1: a run plans nothing; rule 4: a run starts
no run). Neither the harness nor any door may read a golden by running a program of its own during the body's run. The
golden's read can only be a STEP OF THE BODY'S OWN PLAN -- which is the design (one program over two connections) -- or
a program of its own after the body's run, which is how this spike measures the answers (step 1b). The referee today
escapes the wall only because it sends its statements on a JDBC connection of its own, outside exec's sessions.

## 3.3 The answers: of the asserts that match today, how many still match judged the new way

The new way here = the golden READ BY THE PRODUCT on the product's H2 (legend-engine's settings as the plan's
connection data) and JUDGED BY THE PRODUCT'S COMPARISON (the host judge's `Equality`, lite's rules: same kind and
value; an Integer and a Decimal by value; in order where our chain is ordered, as a multiset where not; columns by
position, the rename the door would write). Measured on the tabular path: the referee's `goldenRowsCompare`, which the
matches of flat goldens go through.

| | DuckDB | H2 |
|---|---:|---:|
| matches today (step 0) | 1,610 | 1,571 |
| ... on the tabular path, measured here | 1,188 | 1,167 |
| ... a graph fetch's or a plan's replay, NOT measured here (3.5) | 422 | 404 |
| **still MATCH, strictly** | **1,047** (88.1%) | **1,025** (87.8%) |
| **still MATCH with each golden column cast to our declared type** | **1,102** (92.8%) | **1,081** (92.6%) |
| DIVERGED (after the cast) | 46 | 46 |
| DECLINED by the product | 40 | 40 |

Each that moves, grouped by cause (DuckDB; H2 the same but for one more enum column):

| Cause | Strict | With the cast | What it is |
|---|---:|---:|---|
| a golden DECIMAL against our Float | 49 diverge | match | legend-engine's H2 answers DECIMAL where the lane's database answers DOUBLE (H2's LEGACY mode, a computed column); the families never compare equal |
| a golden DECIMAL against our column declared `Number` | 43 diverge | 43 diverge | our carrier is the lane's Float; `Number` names no type to cast to, so no per-column cast exists: needs a ruling (a Number column compared as a Float on both sides) |
| a golden INTEGER against our `Number` | 1 | 1 | the same |
| a golden DATE against our `Date` | 3 diverge | match | read as our declared kind |
| a golden VARCHAR against our Boolean | 2 diverge | match | a text the cast reads as the Boolean |
| a golden INTEGER code against our enumeration | 1 diverge | match | the enum decode, read as our kind |
| a row count (the referee's golden NULL-row drop and fan-out collapse) | 2 diverge | 2 diverge | the referee's own leniencies; the product's comparison counts every row |
| a paged chain (page membership) | 33 declined | | a comparison the product does not have |
| a multi-node cross-database plan (its allocation table, `TDSVAR`) | 5 declined | | the referee's plan-template replay; no program counterpart |
| a golden column of SQL type NULL (`castNull`, a literal NULL) | 2 declined | | exec refuses a raw grid's column with no Pure type, by name |

## 3.4 The reference H2's version: legend-engine's 2.1.214 against the product's 2.5.252

Moving the reference to the product's own H2 moved six asserts on each lane (the referee's own verdict, step 0 against
step 1b):

| Test | 2.1.214 | 2.5.252 |
|---|---|---|
| `calendarAggregations::testP12WaValue`, `testP52WaValue`, `testPwaValue`, `testUnionWithWtdAndPwa` | DIVERGED | MATCH |
| `acos::testFilterUsingArcCosFunction`, `asin::testFilterUsingArcSinFunction` | MATCH | DECLINED (golden execution) |

So the lanes' pass/fail move by those six alone: DuckDB 2,282 to 2,280 passing, H2 2,153 to 2,151 (the four new matches
were in tests that fail for another assert as well).

## 3.5 Not measured, and why

- **Graph fetches (419 matches on DuckDB, 401 on H2):** the referee stitches the golden's flat rows (primary-key
  aliases, a fan-out) into our graph's objects. The product's comparison compares like with like; the program form
  must write our side as the graph query's flat projection (the same query, its properties projected as the golden's
  columns), or decline. Not spiked: it is a door rewrite of its own, and the decision is a fork (2-DESIGN.md).
- **Plan replays (14 matches):** a plan text's holes filled by the referee's fixed bindings and its template helpers
  emulated (`PlanReplay`): legend-engine's executor, emulated. No program counterpart; declined in the design.
- **The program form itself:** the spike could not build it as one program (3.6), so its own timing is not measured.

## 3.6 Where today's product stops: the two-connection probe

`TwoConnectionProgramSpikeTest` states the door's program as a body (a golden only H2 answers, read on a reference
runtime; a read on the lane's runtime) and runs it through the product, on a DuckDB lane. What it did, measured:

- The lane's runtime given: with `assertEquals`, refused first because a raw grid's order is not defined ("assertEquals
  compares in order, and its expected side's order is not defined ... say assertSameElements"); with
  `assertSameElements`, the golden RAN ON THE LANE'S DATABASE: DuckDB answered "Catalog Error: Scalar Function with
  name h2version does not exist!". `->from(ref::RT)` added nothing but seeds; the raw grid read no store, so it was
  planned onto the other side's database. No refusal: the trap is silent.
- No runtime given: refused, "a query naming the runtimes [lane::RT, ref::RT] in its from()s, and given none: which one
  it runs on is the caller's to say".

The code sites behind it, read in appendix C: the test
plan's one session target (`TestPlan`), exec's one target per program (`ProgramRunner.sameTarget`), the host judge's
one database per verdict step (`HostSides`), a raw grid counted store-free and placed on the other side's database,
and a body naming two runtimes refused unless one is given.

## 3.7 The timings (each corpus pass run alone)

| Commit | DuckDB pass | H2 pass |
|---|---:|---:|
| the base `ceaeacbdc` | 87 s | 55 s |
| step 0 (counters) | 85 s | 53 s |
| step 1c (the deferred product read + cast verdict, on the product's H2) | 88 s | 61 s |

Within the user's bounds (DuckDB under 100 s, H2 50 to 60 s) on the base; step 1c's H2 pass is just over at 61 s, and
it does each golden's read twice (the referee's and the product's), on a fresh connection replayed from the ledger, so
it is no measure of the program form. The program form's own cost is the golden planned as one more raw grid per assert
and the setup sent twice (to the lane and to the reference): estimated, not measured.
