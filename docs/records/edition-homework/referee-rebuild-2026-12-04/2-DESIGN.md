# 2. The design, on one page

> **Round 2 (4-ROUND2.md) corrects this page:** the ordered form plans only with each column cast first and loses
> the tied rows (4.3); the cast is a product construct but needs our declared types (4.4); F1 and F5 each gain a branch C
> (4.7); the deletions are 3,668 lines whole, `Appeals`, `RawLedger` and `RefereeCopy` kept in part (4.8).

**A corpus test's SQL-text assert becomes an ordinary program over two connections.** The door rewrites the assert
(program to program, its one seam); the product plans it, runs it and judges it like any other; nothing beside the
product replays or compares.

## 2.1 The program the door writes

For each of the three forms -- `assertEquals('<sql>', <our SQL text>)` (924 judged on DuckDB), `assertSameSQL(sql,
result)` (455), `assertEqualsH2Compatible(legacy, upgraded, actual)` (305), the third with its `upgraded` golden (the
reference is an H2 2.x) -- the door writes:

```
let golden = executeInDb('<the golden>', <the reference connection>);      // a raw grid on the REFERENCE target
let ours   = <the read whose SQL the assert names>;                          // as the door carries it today: our
                                                                             //   query under its mapping and frame
assertSameElements(golden->cast(<our columns' declared types>)               // unordered chain (1,492 of the matches)
                         ->rename(<our columns' names>), ours)
-- or assertEquals(..., ours) where our chain is ordered (118), its order the golden's own ORDER BY
```

The comparison is the product's (`hasSameElements` / `==` of two tables, held by the host judge in compatibility); the
cast is one per value (lite's text rule: proportionate); the rename is the golden's own columns by position.

## 2.2 Where the setup runs, and where the H2 mode lives

- **The setup on both connections.** The test's seeds and setup effects are planned for each target: on the reference
  H2 as written; on the lane's database adapted by the product's dialect (build 8's part 1, `sql.dialect.H2Text`, parked
  on `claude/build-raw-sql-f4703r`). Seeds are plan data per target already; the reference's copy stops being a ledger.
- **The H2 mode is the reference connection's own data.** The harness's model overlay declares the reference connection
  (type H2, in memory, its session settings `MODE=LEGACY`, `DEFAULT_NULL_ORDERING=HIGH`), carried verbatim into the plan
  target's settings, read by no branch (build 8's part 2, `PlanStyle` deleted: the research's design (c)). legend-
  engine's H2 extension functions are that connection's own setup statements (`CREATE ALIAS ...`).

## 2.3 What is declined, by name, at the door

Paged chains (page membership is no comparison the product has: 33 matches on each lane); a plan text with holes, its
parameters bound by fixed values (65 asserts, 33 matching today) and a multi-node plan replayed through legend-engine's
templates (19, 14 matching); a foreign dialect's golden (21, failing today); a golden column the database types NULL (2).
Each is counted by its reason, as the door's unclaimed census does today.

## 2.4 The forks (each shown with its cost; none picked silently)

| Fork | Branch A | Branch B |
|---|---|---|
| F1 the reference's H2 | the product's own 2.5.252 (one H2 in the product): measured, 6 asserts move on each lane (4 divergences become matches, `acos`/`asin` decline) | legend-engine's 2.1.214: exec loads a second H2 jar (a version on the connection, class loading in exec): a new mechanism in exec for the harness alone |
| F2 a Decimal against a Float | strict: 92 matches diverge | the door's cast to our declared type: 49 + 6 recover; 44 stay where our column is declared `Number` |
| F3 a `Number` column (44) | diverge (the product's rule: two families never equal) | the door casts both sides of a `Number` column to Float (a comparison rule the door writes; a ruling) |
| F4 graph fetches (419 matches) | the door writes our side as the graph query's flat projection (unmeasured: the spike could not build the program form) | declined by name (419 asserts fail) |
| F5 the plumbing | ONE program, two targets: exec holds a session per target, a raw read is placed on its connection's target, the host judge reads sides from two targets | TWO programs (the golden's, ours) each on one database, the test runner comparing their rows: no exec change, but the assert is no longer one program and the comparison is the test runner's |

## 2.5 What is deleted if it is adopted

Whole classes: `SqlTextRuns` 91, `SqlTextReads` 144, `SqlReplayReferee` 172, `RawLedger` 141, `RefereeLoad` 34, `Appeal` 68,
`CompatEdge` 157, `Appeals` 72, `AppealRun` 36, `AppealJson` 125, `EffectTexts` 28 (compatibility); `EdgeJudgedPlans` 86,
`RefereeCopy` 85 (test runner); `TypedJudgedAtEdge` 71 (core); `ReplayReferee` 833, `RefereeVerify` 1,417, `PlanReplay` 406
(the harness); `EngineH2Referee` 174, `RefereeBackend` 31; the H2 2.1.214 jar's pin: about **4,170 lines**. In part: the
door's record and its verdict half, `SqlTextReferee`'s replay helpers, `EdgeCodec`'s record codec, `EdgeHearing#judged`:
about 550 more. Added: the program's plumbing in the product (F5 A: exec's sessions per target, the raw read's
placement, the host judge's two-target sides, the setup per target; estimated 600 to 1,000 lines), the door's rewrite
(replacing its record, about 300), build 8's parts 1 (built, about 400) and 2 (about 300 net down).

## 2.6 The hidden-switch checklist, answered for the design

1. New interface or function-typed parameter: none (the reference connection is data; the door's rewrite is its seam).
2. New boolean, enum or nullable branched on: none by design. Risk to audit: the planner must place a raw read by the
   connection its argument names; that is connection data the planner reads (AGENTS.md: "connection data ... is data
   the dialect reads, not a hook"), never "is this the corpus's reference".
3. New `instanceof` of a compatibility type outside compatibility: none; three go (`Judged`, `TypedJudgedAtEdge`,
   `EdgeHearing#judged`'s record).
4. "What am I" or a named door: none.
5. An edition read: none.
6. A name comparison: the door recognises the three asserts by their functions, as it does today, at its seam.
7. A catch onto another path: none; each decline is a refusal by name.
8. A rule that reads looser: YES, by name: exec's "a program's steps run on one session, in one transaction"
   (`ProgramRunner.sameTarget`) and the host judge's "a verdict step's sides run on one" (`HostSides`) become "one
   session per target". The user's to rule (F5).
