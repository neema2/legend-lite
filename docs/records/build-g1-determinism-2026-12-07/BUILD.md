# The determinism build (goal 1, invariant 1.6), 2026-12-07

Branch `claude/build-g1-determinism-f4703r`, from the order-rule spike's head (`claude/spike-g1-order-rule-f4703r`,
which holds the determinism spike `claude/spike-g1-determinism-f4703r` 61b48bd9 and main 808d54e6). Session
`session_0195rQEkNqDta8MPMS5YcFPF`. No pull request.

## The user's rulings it builds (docs/records/ROADMAP-goals-2-and-3-2026-12-06.md, 2026-12-07)

- **18** ("18 okay"): the three ladder pins of the database judge's DuckDB SQL (r06, r11, r12) rise +89 each.
- **19** ("it should let users write those but assert should not be allowed on those ... Tests for 19 and 20 can use
  hasSameElements"; 19b "yes in lite mode"): the equality rule of 2026-11-27 applied to (a) a written table under limit
  (defined), a limit with no sort over a database table (which rows are the database's: a sort is the only fix), (b) a
  join (undefined), (c) a group's list or joined text (undefined unless the aggregate orders it). Lite's edition only.
- **20** ("Yes on 20"): F1, F2 and F4 carry the query's order into the list or text they gather; the lean-SQL size pins
  rise by what that costs.
- **21**: a guard counting `ROW_NUMBER() OVER ()` in channel B DuckDB's judge statements, shrink-only, pinned at the
  measured value.
- **22** (no ruling needed): the zip fix -- a written list's rows carry their written positions (`SideOrdinal`), and
  `zipRows` stays ordered with a test that reaches it, or is deleted.

## The determinism spike's F-list (its report, verbatim in substance; it wrote no record until this one)

The sites that gather rows or number them with no ORDER BY, found by reading (a subagent surveyed every dialect but
SQLite; F1, F2 and F4 were verified in the code by the spike's author):

- **F1**, `ValueCollections.columnList`: a sorted single-column relation read as a list. `LIST(col)` had no ORDER BY and
  relied on the derived table's sort. FIXED here (decision 20).
- **F2**, `ValueCollections.collectAsList`: `relation->map(...)` as a list, the same pattern. FIXED here (decision 20).
- **F3**, `ValueCollections.rowMajorCellList`: `LIST_FLATTEN(LIST([cells]))` with no order (class columns). The same
  pattern; see the build's commits for whether it is included.
- **F4**, `ProductRelationText`: a relation's toString/toCSV text, a STRING_AGG ordered only by the relation's own lifted
  sort keys; a written TDS, a concatenate or a collection relation was gathered unordered. FIXED here (decision 20).
- **F5**: the remaining arrival numbering in `SideEqualities.rowNumber` and `SideOrdinal`'s fallback, reached by a
  COMPUTED list's explode, a DISTINCT over a sorted subselect, and a LIMIT over a sorted subselect. FOLLOW-UP.
- **F6**, `Lowerer` around 1180-1190 (`Fold.cellPresentFiltered`, `Fold.unnestColumn`): rows at the root from a map
  over a sorted relation, where the outer select has no ORDER BY. FOLLOW-UP.
- **F7**, `gridReport`: `ROW_NUMBER() OVER ()` (H2 and DuckDB only). FOLLOW-UP.
- **F8**, Snowflake: a running window `ARRAY_AGG` with no WITHIN GROUP. FOLLOW-UP.

The one order reader for F1, F2 and F4 (`ValueCollections.gatheredOrder`): the relation's own ORDER BY lifted
(`Render.liftOrder`); else the one a star wrapper's subselect states (`carriedOrder`, as `rowMajorTaggedList` reads it);
else the ordinal its plan defines (`SideOrdinal.defined`: a written `#TDS`, a concatenate's operands in turn, a written
list's positions). A relation whose query defines no order (a store read with no sort) still gathers in the database's
order: a product `toString` or list of it is the database's order (S446's kind), and decision 19 refuses an equality
over it.

## Follow-ups (decision 19 (e), written up only)

- Window columns (`TypedExtendWindow`): a `joinStrings` or a list over a window partition with no order in it is not
  classified by `OrderView.chosenByTheDatabase`.
- A `joinStrings` or `makeString` over plain unordered rows outside any group (the text rule the code notes as deferred,
  measured 2026-11-24 at about 30 corpus tests).
- A single value taken from a pick (`limit(1)` then a property): left to the position-read rule where it is an `at`,
  `first`, `head` or `last`; a pick to one value by `limit(1)` is exempt as "one value" today.
- F5 to F8 above.

## State at the handoff (2026-12-07 ~13:55Z, session_0195rQEkNqDta8MPMS5YcFPF; a fresh session takes over)

The tree was clean at the handoff; everything below is in the branch's commits. NOTHING has been re-pinned yet: every
pin named below is still at its old value in the repository, so the targets named fail until the next session re-pins
them (with a dated note naming the ruling) or finds the growth is not this build's.

### Commits, in order (on top of 66f677ed = the determinism spike 61b48bd9 merged with main 808d54e6)

| Commit | Item |
|---|---|
| c1ff7b26, 7cc2eca2 | the order-rule spike (19's rule, measured): `OrderView.chosenByTheDatabase`, `OrderedAsserts.refuseChosen`, `RootComparison.refuseChosen` |
| ac556944 | 19 (a)-(c) |
| 50e0a697 | 20, F1/F2/F4 (`ValueCollections.gatheredOrder`) |
| 2cd0dc7c | 21, the guard (pins NOT yet written) |
| a53666bf | 20, the order a query defines without a sort carried (`SideOrdinal.defined`); this record |
| c5b49b3b | 22, `zipRows` deleted |

### Each item's state

- **22: DONE.** The fix itself is the spike's (`SideOrdinal.writtenRows`). `zipRows` was reached by nothing: a probe
  throw in it, run over `//core:core_tests`, `//test-runner:runner_tests`, `//pct:pct_duckdb_lite`, `//pct:pct_duckdb`
  and channel B lite's five suites, hit zero times; nine candidate queries in a temporary `StructValueTest` probe
  (zips of written lists through map, filter, sortBy, project, size, a nested zip, a range's map, and two `#TDS` selects
  zipped) never reached it either (the relation-armed zip is refused earlier: "lowering not yet implemented for
  TypedMap"). Deleted (`zipRows`, `zipRelation`, its arms); the Lowerer's zip-at-row-position arm now explodes. Main
  code for this commit: about -90 lines. The MariaDB zip flake is expected FIXED by the spike's written positions (not
  re-measured on MariaDB in this session: the database lanes are the orchestrator's).
- **18: NOT STARTED.** The three ladder pins (r06, r11, r12, +89 each by the ruling) were NOT checked or re-pinned: the
  ladder's diff target is `//core:update_ladder_tests` (a suite) -- this session ran `//core:update_ladder_test`, which
  does not exist, so the ladder was never run. The channel B judge-character check on main 808d54e6 alone was not run
  either (see the red below).
- **19: (a)-(c) DONE, (d) NOT STARTED, (e) written below.**
  - (a) `RootComparisonTest.aSideWhoseOrderLiteCannotTellIsRefusedUnderEquals`: the `tail()` case now expects "the
    database's choice". The channel-B ledger row for `testHashCodeAggregate` needed NO edit: with (b) it is refused by
    the old order rule again, with its old message (all five channel B lite ledgers match).
  - (b) `OrderView.chosen` returns three levels (NOT_CHOSEN, CELLS_CHOSEN: a group's gathered cell; ROWS_CHOSEN: which
    rows a pick kept). The closed list `clears(...)` = `size` (collection and relation), `count`, `isEmpty`,
    `isNotEmpty` returns NOT_CHOSEN; a map whose lambda's last expression is one of them clears CELLS (not ROWS).
  - (c) `RootComparisonTest.aGroupsJoinedTextIsComparedOnlyWhereItsAggregateOrdersIt`: `==` and `hasSameElements` of a
    sorted group with an unordered `joinStrings` are refused; `$r->joinStrings(~s, '*', ~s->ascending())` compares true.
    Passes (`//core:core_tests_exec`).
  - (d) assertSameElements over a pick with no sort, refused in every edition on a scratch commit and measured on the
    corpus rosters and PCT A and B on DuckDB: NOT STARTED. Where to put it: `OrderedAsserts.refuseChosen`, add
    `NativeFn.Verdict.ASSERT_SAME_ELEMENTS` for a side at `ROWS_CHOSEN` only (expose the level from `OrderView`; today
    only the boolean `chosenByTheDatabase` is public).
- **20: F1, F2, F4 DONE in code; F3 UNDECIDED; size pins MEASURED, NOT re-pinned.** One reader,
  `ValueCollections.gatheredOrder` (record `Gathered(SqlQuery source, keys)`): `Render.liftOrder`, else `carriedOrder`,
  else `SideOrdinal.defined` (its `__ord`), else the database's order; an uncarriable order refused with the existing
  message. F3 (`rowMajorCellList`) is the same pattern and a few lines with the same reader; not done.
- **21: guard WRITTEN, pins NOT in ratchets.tsv.** `ChannelB.unorderedRowNumbers` counts `ROW_NUMBER() OVER ()` per
  judge statement; `ChannelBLane.judgeSqlHeld` holds `channel_b.<suite>.judge.unorderedRowNumbers` exactly (it is
  checked after chars and plan, so it is not reached while those are red); `PctRatchets` writes the key, with a dated
  note. NOTE: the measured counts are far above the "8" the brief expected (see below): the count is over every judge
  statement of a suite, not the one combined assert statement; read them before pinning.

### Measured (this build's tree, c5b49b3b; `//pct:ratchets` generated, diffed against the committed file)

| Key | Committed | Measured |
|---|---|---|
| channel_b.essential.judge.chars | 667,997 | 669,632 |
| channel_b.essential.judge.plan | 13,234,573 | 13,278,116 |
| channel_b.essential.judge.unorderedRowNumbers | (new) | 1,254 |
| channel_b.grammar.judge.chars | 364,142 | 365,670 |
| channel_b.grammar.judge.plan | 7,413,842 | 7,449,281 |
| channel_b.grammar.judge.unorderedRowNumbers | (new) | 388 |
| channel_b.relation.judge.chars | 1,162,880 | 1,165,762 |
| channel_b.relation.judge.plan | 21,320,443 | 21,374,601 |
| channel_b.relation.judge.unorderedRowNumbers | (new) | 940 |
| channel_b.standard.judge.chars | 728,307 | 728,529 |
| channel_b.standard.judge.plan | 12,152,587 | 12,157,431 |
| channel_b.standard.judge.unorderedRowNumbers | (new) | 1,098 |
| channel_b.unclassified.judge.chars | 75,260 | 75,438 |
| channel_b.unclassified.judge.plan | 1,502,130 | 1,505,860 |
| channel_b.unclassified.judge.unorderedRowNumbers | (new) | 214 |

Discovery and statement counts did not move.

**Which of the judge-character growth is red on the base too:** on 66f677ed (main 808d54e6 + the determinism spike,
before any of this build), Grammar measured 365,670 and Unclassified failed the same way (the same numbers as this
build): their growth is the determinism spike's (decision 22/18), not this build's. Essential failed there too (669,632
in the order-rule spike's run, before item 20). Relation measured 1,163,418 on the order-rule spike and 1,165,762 here:
+2,344 from item 20; Standard's +222 shows only here (it failed its ledger first before). NOT checked: main 808d54e6
alone (item 18's check) -- if main is clean, all of the pre-build growth is the spike's zip fix and is re-pinned with
decision 18's note.

**The lean-SQL size pins (`//core:lean_sql_baseline_test`, `core/src/test/resources/lean-sql/baseline.tsv`) GREW; not
re-pinned.** It is item 20's cost (decision 20: about 15-25 characters a sorted list):
- DuckDB, TypedSort: chars 68,002 -> 68,015; plan JSON 1,414,466 -> 1,415,191.
- DuckDB, collection sort: chars 2,314 -> 2,351; plan 56,482 -> 56,744.
- DuckDB, toOne: chars 1,636 -> 1,807; plan 23,818 -> 24,914; repeated chars 378 -> 492 (a `#TDS` extend/filter/map
  ->toOne: the written TDS's ordinal, `SideOrdinal.defined`, now carried -- larger than the ruled 15-25; look at it).
- H2, collection sort: chars 130 -> 167; plan 5,914 -> 6,181.
- SQLite, collection sort: chars 21,961 -> 21,994; plan 75,790 -> 76,049.
(The failure message prints only these; the generator, `bazel run //core:update_lean_sql_baseline`, writes the whole
file -- diff it to see every row.)

**Passed on c5b49b3b:** `//core:core_tests` (all 23 packages), `//test-runner:runner_tests`, `//pct:pct_duckdb_lite`
(5), `//spec:lean_sql_corpus_duckdb`, `//spec:lean_sql_corpus_h2`; channel B lite's five ledgers match (each suite fails
only its judge-characters pin). `//pct:update_ratchets_test` fails (the file is stale, by design until re-pinned).

**Earlier, on the order-rule spike (7cc2eca2, before this build):** the corpus at both doors (`//spec:corpus_duckdb`,
`//spec:corpus_h2`) regenerated byte-identical rosters (fail-roster, unordered-register) and `//pct:pct_duckdb` passed:
no change to legend-pure's or legend-engine's editions from 19's rule. NOT re-run after items 20 to 22, which change
product SQL (20) and lowering (22): the next round must run the corpus again.

### Left, in order

1. Item 18: run `//core:update_ladder_tests`; check channel B lite's judge chars on main 808d54e6 (checkout its
   `core/src/main` and `pct/src/test` into the tree, run two suites, restore); re-pin per the brief.
2. Item 20: re-pin `lean-sql/baseline.tsv` (`bazel run //core:update_lean_sql_baseline`) and the channel B chars/plan
   (the part that is item 20's) with a dated note naming 20; report every pin old -> new. Decide F3.
3. Item 21: pin the unorderedRowNumbers values (`bazel run //pct:update_ratchets`, which rewrites the whole file -- the
   chars/plan lines move with it, each needing its own ruling's note in PctRatchets' javadoc).
4. Item 19(d): the scratch-commit measurement.
5. The final round: every per-push target of `gates/BUILD.bazel` (`lanes`), Postgres-backed ones through
   `tools/postgres/as_unprivileged.sh`, at `--jobs=3 --local_test_jobs=2`.

### The exact commands of this session's round

```
export PATH=/root/.local/bin:$PATH
tools/cloud-distdir.sh //core:core_tests //pct:pct_duckdb_lite //spec:corpus_duckdb //spec:corpus_h2   # once per container
bazel test //core:core_tests //test-runner:runner_tests //pct:pct_duckdb_lite \
  //pct:pct_channel_b_lite_essential //pct:pct_channel_b_lite_grammar //pct:pct_channel_b_lite_relation \
  //pct:pct_channel_b_lite_standard //pct:pct_channel_b_lite_unclassified \
  //core:lean_sql_baseline_test //spec:lean_sql_corpus_duckdb //spec:lean_sql_corpus_h2 \
  //core:update_ladder_tests //pct:update_ratchets_test \
  --keep_going --jobs=3 --local_test_jobs=2 --cache_test_results=no --test_timeout=3600
# the other editions (corpus rosters regenerate inside these; diff bazel-bin/spec/judge_host_<db>/<db>-fail-roster.txt
# and <db>-unordered-register.txt against spec/src/test/resources/rcorpus/):
bazel test //spec:corpus_duckdb //spec:corpus_h2 //pct:pct_duckdb --keep_going --jobs=3 --local_test_jobs=2 --cache_test_results=no
# the new ratchet values: bazel-bin/pct/generated/ratchets.tsv after //pct:update_ratchets_test builds //pct:ratchets
```

### Found, and written nowhere else

- Channel B lite's four "judge characters grew" failures predate this build (the determinism spike, see above); they
  were red on the order-rule spike's base 66f677ed.
- `//core:update_ladder_test` does not exist; the ladder suite is `//core:update_ladder_tests`.
- A refusal's text in a refused test is matched by substring in `RootComparisonTest` ("hasSameElements" for the order
  rule, "the database's choice" for the choice rule).
- The order rule's refusals run in the planner for every edition; they stay lite-only because legend-engine's door
  rewrites its unordered `assertEquals` to `assertSameElements` first (which 19's rule does not refuse), and because
  the other editions' `==` is `equalAsWritten`, which `RootComparison` never refuses.
- `OrderedAsserts.refuseChosen` is self-contained (one static walk beside `refusePositionReads`), so the g2-deletes
  build's change to `OrderedAsserts.AtAssert` should merge cleanly.

## Measurements and pins

(Filled in as each item lands.)
