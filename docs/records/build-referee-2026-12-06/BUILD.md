# The referee build (piece 3(b) of the one-edition program, 2026-12-06)

Branch `claude/build-referee-f4703r`, from `main` (e515db55). The brief is the orchestrator's, written on the user's
rulings of 2026-12-06 (`docs/records/referee-leaks-2026-12-06/FOR-THE-USER.md` on `claude/c07-wip-z7trsb`) and the
spikes (`SPIKES.md` on `claude/spike-referee-leaks-f4703r`, 1a2c12b7). Nothing in the product changes.

## The numbers

| Lane | pass | unwitnessed | fail | accepted | skipped | fail roster against main's |
|---|---|---|---|---|---|---|
| DuckDB | 2206 | 75 | 277 | 50 | 5 | identical |
| H2 | 2079 | 75 | 410 | 44 | 5 | identical |

**Verdicts moved: none, on either lane.** No test moved under L4's typed read, and none under L9's strict page.

**Checks:** `//spec:corpus_duckdb`, `//spec:corpus_h2`, `//compatibility/test-runner:guardrails`, `//core:guardrails`,
`//:generated`, `//spec:spec_tests` and `//compatibility/test-runner:tests` are green.

**Pins:**

| Pin | Before | After | Direction |
|---|---|---|---|
| `MinimalCorpusTest` leniency ceiling `golden-number-in-our-type`, DuckDB | none | 97 | NEW (L4) |
| the same, H2 | none | 95 | NEW (L4) |
| `MinimalCorpusTest` leniency ceiling `golden-boolean-text`, each lane | none | 2 | NEW (S485) |
| `MinimalCorpusTest` leniency ceiling `micro-floor`, each lane | 7 | deleted | down (L3) |
| `PlanTypesAreDataTest` FACTS | — | + `SqlTextAtTheDoor$Judged.pageKeys` | NEW plan-data field |
| `FixtureWriteCensusTest`, `ReplayReferee.java` | 7 | row gone | down |
| `HarnessDisciplineTest`, `RefereeVerify.java` sort sites | 11 | 10 | down |

- **New pins:** the three new ceilings and the new FACTS field. Each is a new counted thing, and none is a raise of an
  existing pin. They are listed here for the user.
- **Counted Java files:** `SqlTextAtTheDoor` keeps its line count, and `SqlTextRuns` keeps its count. Both are in the
  OneEquality and JavaEval ledgers, and neither ledger moved.

## What was built, by ruling

**L4: the golden's number in our declared type.**
- Where: `RefereeVerify.golden`, ruling 1.
- What it does: the golden's cell is read in the number type our plan declares for its column, in Java, in the
  referee:
  - a Float as a double;
  - an Integer only where the value is whole (otherwise a mismatch);
  - a Decimal as its exact value.
- A column declared `Number` or `Any` is read in the kind it holds: one kind per column, as `ours` holds our cells.
- Counted as `golden-number-in-our-type` on a test whose golden column delivers another kind of number.
- Measured: 97 tests on DuckDB and 95 on H2. That is more than the spike's 54, because it counts every
  golden/declared kind difference: Integer against DECIMAL and Number columns as well as Float against DECIMAL.
- A side effect: L2's 2-ULP pairing now decides fewer tests. Tests counted: DuckDB 17 → 14, H2 5 → 1. The golden is
  now a double before the comparison. The ceilings are left as they were.
- The golden's rows are now spelled after ours, so the held kinds are known.
- The graph compare still spells both sides by value. The graph frame carries no declared type, and the
  honest-verdicts build measured that adding one would cost three pins and declined it.

**L4n.**
- **The 5 String-against-INTEGER cells:** they stand under S484, which is now marked FINAL for legend-engine's edition
  with the user's words. Updated in the register and in `DIFFERENCES_FROM_LEGEND_ENGINE.md` §40.
- **The 3 text Booleans: legend-engine's own runner was asked first.**
  - How: `planoracle.GoldenRunMain` was run over a small H2 model of the same shape, a Boolean property mapped by
    `case(equal(col,'Y'),'true','false')`.
  - The model, the requests and the answers are in `engine-probe/`. The runner target was temporary and is not
    committed.
  - **legend-engine answers a Boolean:**
    - a TDS column typed Boolean over `VARCHAR(5)`, with cells `false`/`true`;
    - objects with `"active":false`;
    - and `testInWithDynaFunction`'s own source asserts `[false, '4']`.
  - So no stop and no product change. Register row **S485** is drafted (representation; its id is provisional until
    landing).
  - The referee now reads the golden's text `'true'`/`'false'` as the Boolean our column declares (`golden`, counted
    `golden-boolean-text`: 2 tests per lane, the two tabular ones).
  - The graph one (`testAllWithJoinToView`) compares by value.

**L9: the page verdict, print rule 3.**
- Where: `RefereeVerify.pageVerdict`, which replaces `pageMembership`.
- Facts: the door now carries the keys of the sort a tail page reads. They come from `ReplayGates.pageKeys`, through
  `Judged.pageKeys`, `EdgeCodec` and `ReplayFacts.pageKeys`. This is the page's INPUT order, not the chain's last sort
  (the audit's correction).
- Checks on every page:
  - the two pages have one size;
  - **our page is rows of our own population** (new);
  - every golden row is a member of our population.
- Where the output is sorted and its keys map, both pages' keys are in one sequence.
- Then, by what Pure defines of the page's rows:
  - a page that holds the whole population is that population (`page-whole`);
  - a page of a sorted input whose keys we carry is strict on the keys and on every tie it holds whole, and free among
    a tie it cuts (`page-sorted`);
  - otherwise the page is judged by membership (`page-membership`, or `page-keys-unmappable` for a sorted page whose
    keys our rows do not carry).
- Measured, the same on both lanes: 45 page verdicts.
  - `page-whole`: 12.
  - `page-sorted`: 4.
  - `page-membership`: 28.
  - `page-keys-unmappable`: 1 (`query::paginate::testPaginatedByVendor`, the spike's "unknown").
  - 0 moves.
- Unit tests in `RefereeVerifyNormTest`: a cut tie passes; a wrong key, a wrong page of the right size, a foreign
  row and a wrong whole page fail.

**L3 deleted.**
- `norm` keeps all nine sub-second digits.
- Its false comment is gone, and so is its ceiling.

**Dead code deleted.**
- From `RefereeVerify`: `multisetCompare`, `transcriptRows`, `rawRows`, `header`, `nameOrder`, `firstDiff`.
- From `ReplayReferee`: `tdgChainedReplay`, `goldenWithTemps`, `TDG_SESSION`.

**L2, L5, L6, L7, L8, L12 kept.**
- Each is named, with its reason, in `RefereeVerify`'s class javadoc: one list of the referee's leniencies.
- For L8 and L12 the list notes that neither has been checked against Pure's answer for its one test.

**Question 4: the tests that compare lite's SQL with lite's own SQL stand.**
- These are 11 tests on DuckDB and 12 on H2:
  - 5 | 6 compare two of lite's texts;
  - 6 read one text's contents.
- They test lite's own output against itself, which CP-4 does not forbid.
- The list is `SPIKES.md` round 2 §3. No change.

**Question 6: a seed that is a query.**
- The test is `EdgeRefereeLoadTest.aSeedThatIsAQueryIsClassifiedAsTheRunAnswered`.
- It plants five seed statements:
  - `SELECT 1`;
  - a `WITH ... SELECT`;
  - a query behind a `--` comment;
  - a query behind a `/* */` comment;
  - a `CREATE`.
- It pins three things:
  - each is recorded as the run answered;
  - no query seeds the referee;
  - `RawSql.isSingleQuery` agrees with the run's flag on all five.

## Question 5: the spike (NOT landed; for the user)

**Scratch branch:** `claude/spike-q5-f4703r` (bbc6d529).

**The change:** the `relationalSqlRead` call is deleted from `ResultEnvelopeSplice.rewrite`. That is the branch that
planned `execute(...).activities->filter(instanceOf RelationalActivity)->at(0)->cast(...).sql` as a constant.

**Result: the filtered shape plans as a READ, not a refusal.**
- The probe is `QueryDoorTest.spikeQ5ActivitySqlShapes`, through the product's query door.
- With the branch deleted, both shapes plan a `TdsResult` that reads `activities_..._sql` from the frame's rows,
  the same plan.

**Tests moved: none.** These were run on the spike and are green:
- `//spec:corpus_duckdb` and `//spec:corpus_h2`, with rosters identical to main's;
- `//compatibility/test-runner:tests`;
- `//test-runner:all`;
- `//core:core_tests_builtin`;
- `//core:edge_tests`, including `PureV1SqlTextTest` and `QueryDoorTest`.

The full `//core:core_tests` was not run on the spike. The branch is ready for the user's word. C9's
`SQL_FQN`/`SQL_REMOVE_FORMATTING_FQN` names in core are untouched: they are `sqlProducerCall`'s, which still decides
11 | 12 corpus passes, and they are core work.

## The audit's fixes (2026-12-06)

The independent audit of 1204c52b found 0 blockers and 13 notes. Its report is `audit-BUILD.md`, on
`claude/c07-wip-z7trsb`. Six notes are fixed here, in one commit. Each fix makes the referee stricter or more
honest. None makes it looser.

- **N1: a page of a sorted input whose sort keys cannot be derived is now refused by name.**
  - Such a key is a computed one or a native sort.
  - `ReplayGates.pageKeys` hands an empty list for it, and `RefereeVerify.pageKeyIndexes` refuses it as unverifiable.
  - Until now it was judged by membership, as if the input were unsorted.
  - It is reached 0 times today, so nothing moves.
- **N2: each page verdict kind has a ceiling at its measured value** (`MinimalCorpusTest.PAGE_VERDICTS`):
  - whole 12;
  - sorted 4;
  - membership 28;
  - keys-unmappable 1.
- **N4: L4 no longer rounds a whole number a double cannot hold.**
  - A whole golden number above 2^53 keeps its exact text under a Float column, as on main.
  - With the rounding, two different whole numbers could have compared equal.
- **N6: the float-2ulp ceilings are tightened** to the measured values, and the census javadoc is corrected.
  - DuckDB: 23 → 14.
  - H2: 5 → 1.
- **N8: three silent by-value comparisons are now counted**, each with a ceiling at its measured value (the same on
  both lanes):

  | Count | What it is | Measured |
  |---|---|---|
  | `golden-text-under-number` | a golden text under our number column | 0 |
  | `golden-boolean-under-string` | a golden Boolean under our String column | 0 |
  | `golden-boolean-text-graph` | S485's graph case (`testAllWithJoinToView`) | 1 |
- **N13: the unit tests are stronger.**
  - Each failing case now checks its failure's reason.
  - The fraction-under-Integer case now checks its exact spelling.
  - New cases cover:
    - N4, either side of 2^53;
    - the Boolean text;
    - a tie the page holds whole beside a cut one;
    - a sorted page's sequence.

**The run after the fixes.** The numbers are as above on both lanes, the fail rosters are identical to main's, and no
verdict moved. These are green (87 targets):
- `//spec:corpus_duckdb` and `//spec:corpus_h2`, with their `update_rcorpus` diff tests;
- both guard targets;
- `//:generated`;
- the spec tests and the compat tests.

**Pins added by the fixes:**
- New: the 4 page-verdict ceilings and the 3 N8 ceilings.
- Down: float-2ulp, 23 → 14 and 5 → 1.

## Follow-ups (the audit's notes left open, by the orchestrator's word)

N3, N5, N7, N9, N10, N11 and N12 of `audit-BUILD.md`. Each is open as the audit words it.

## Left for others (core, or not this build's)

- Landing the question 5 deletion, and C9's names: these are core work, for the user's word.
- The graph compare's declared types, so that L4 and S485 reach the graph path. The honest-verdicts build declined
  that on cost.
