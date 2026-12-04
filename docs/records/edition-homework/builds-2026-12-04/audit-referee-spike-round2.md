# Independent audit: the referee-rebuild spike, ROUND 2 (`claude/spike-referee-f4703r` at `db030f2`, 2026-12-04)

Read-only. No file in `/home/user/legend-lite` was edited and no bazel was run. The working tree's remote ref was stale
(`5ce47f7`, round 1), so the branch was cloned into the scratchpad (`audit/repo`, head `db030f2`) and read there.
Numbers were recomputed by running the committed `round2/count.py` over the committed `spike-{duckdb,h2}.txt` with
`python3 -I`, and by small read-only scripts over the same files (`audit/check.py`, `trace.py`, `move.py`, `ord.py`,
`ord2.py`). Upstream was read in the pinned legend-engine sources under the bazel output base.

## Bottom line

- **The arithmetic is now real.** Every headline number reproduces exactly from committed files. The groups sum, the
  per-assert join is sound in this data, and the baseline mix of round 1 is gone (one run, the referee on 2.1.214).
- **Three conclusions drawn from the numbers are wrong:**
  1. The "27 order-only losses to ties" are an artifact: the measurement sorts ascending and ignores `desc`.
  2. "The product's own cast" is not a database conversion. Lite's `cast` of a late-bound column plans no SQL cast;
     the conversion happens in exec's Java decoder. Pure's `cast` never converts.
  3. Product finding (c) is already a ruled register row, S187.
- **Smaller errors:**
  - one decline group is mislabelled;
  - half of another decline group is avoidable;
  - the "smallest honest improvement" is not as small or as well defined as written.
- **The verdict "not viable as a replacement at today's cost" holds, but on the plumbing evidence, not the
  percentages.** Strict survival is about 57% (not 55.7%). The cast's 60% rests on a cast semantics the project should
  not build on. The 85% "ceiling" is an arithmetic bound over 392 unmeasured asserts, not an estimate.

---

## Q1. Do the numbers reproduce and add up?

**They reproduce.** `count.py` gives, DuckDB / H2:

| Group | DuckDB | H2 |
|---|---:|---:|
| judged | 1,684 | 1,642 |
| matches | 1,610 | 1,571 |
| declines (74 / 12 / 45 / 44 / 392 or 374 / 20 or 21 / 2) | as claimed | as claimed |
| measured | 1,021 | 999 |
| strict | 897 | 877 |
| product cast | 973 | 951 |
| Java stand-in | 979 | 957 |

**They sum.**
- DuckDB: 74 + 12 + 45 + 44 + 392 + 20 + 2 + 1,021 = 1,610.
- H2: 74 + 12 + 45 + 44 + 374 + 21 + 2 + 999 = 1,571.

**Divergence causes against measured minus strict.**
- DuckDB: 1,021 - 897 = 124 = 52 (Decimal vs Float: 30 + 12 + 9 + 1) + 40 (Decimal vs Number 39, Integer vs Number 1)
  + 2 (Decimal vs Integer) + 1 (String vs Boolean) + 2 (row count) + 27 (blank label).
- H2: 122, the same without the two Decimal vs Integer.
- Caveat: `count.py` counts labels per `new2` line, not per assert. There is exactly one `new2` per sequence, so this
  makes no difference here.

**The join is sound in this data.** Checked (`check.py`):
- the 1,684 / 1,642 sequences are unique and contiguous 1..N;
- every `new2` line has an `outcome2`;
- every `new2`'s test, assert name, feature list and referee verdict equal its `outcome2`'s, with 0 mismatches;
- there is exactly one `new2` per sequence, and there are no `UNMEASURED` lines.

The mechanism is also sound: a global `AtomicLong`, with the context in a `ThreadLocal` set before `verify` and
removed after (`SqlTextRuns.java` round-2 hunk, `ProductGolden.defer`).

Two latent weaknesses, neither triggered:
- `count.py` silently overwrites a duplicate sequence;
- a defer on another thread would print a `null` context.

**Two framing points the arithmetic hides:**
- The two headline numbers are different comparison forms. "Strict" uses `engSorted` for ordered asserts and
  `engUnordered` otherwise. "With cast" is unordered for all. The README's "973 with the product's own per-column cast"
  does not say that it drops the order check; only 4.2's table does.
- The 392 / 374 are "a match with no flat-path read line", not a recognised graph-fetch feature. 386 / 368 carry
  `extent-subset` (an instance frame), so the label is roughly right, but it is inferred.

## MUST-KNOW

**R1. The ordered measurement is broken. The "27 order-only losses to ties" do not exist.**
- `ProductGolden.sorted` (`:193-218`) sorts the golden ASCENDING by key name. `ReplayFacts.sortKeys` carries names
  only, with no direction (`SqlReplayReferee.java:83-85`). It then compares strictly in order.
- Example: `meta::relational::tests::groupBy::testMax` sorts `->sort(desc('prodName'))`. This is in the pinned
  `core_relational/relational/functions/tests/testModelGroupBy.pure:167-180`. It is one of the 28.
- Measured (`ord2.py`): all 27 of the measured "order-only" asserts MATCH in order when the golden keeps the order
  legend-engine's H2 returned (`engAsNow` = MATCH, both lanes). That is to be expected. Java's `List.sort` is stable,
  so re-sorting an already key-sorted golden can only move rows if the comparator disagrees with the database's (its
  direction, its nulls, its collation). Ties never move.
- **Consequences:**
  - 4.3's "loses about a quarter of the ordered asserts to ties alone" is unsupported;
  - the README's "27 the order of tied rows" is wrong;
  - the strict figure with the order kept is 924 (57.4%) on DuckDB and 904 (57.5%) on H2, not 897 / 877.
- **Still unmeasured:** the form that plans (cast, then the database's `->sort` in the right direction, then
  `assertEquals`). The probe shows only that it plans on a 2-row toy.
- **What does not follow from round 2:** the user's question 3 (ties free vs unordered). No tie loss was measured.

**R2. "The product's own cast" is a relabel plus exec's Java decode, a cast Pure would refuse.**
- A raw grid's column is `Any` (the probe's `toFloat` refusal says so). `CastPolicy.written` emits a SQL `Cast` only
  when source and target are both SQL primitives (`CastPolicy.java:75`, `isSqlPrimitive` `:237-241`). `Any` is not
  one, so the cast returns the value unchanged.
- `crossKindRaise` returns null for `Any` ("Any/class casts flow", `:205-213`). The conversion that "recovers" the 52
  then happens in exec, in Java:
  - `JdbcDecode.floating` does `BigDecimal.doubleValue()` and `Double.valueOf(String)`;
  - `integral` parses a String or an integral BigDecimal;
  - `bool` accepts no text, which is finding (b).
  (`core/.../exec/JdbcDecode.java:388-450, 594-628`.)
- CastPolicy's own comment says "pure's cast never converts".
- **So:**
  1. **M4 is only half answered.** The construct is a real Pure program, planned by the test planner and run by exec
     (`ProductGolden.read`, `castChain`). That part is real. But it is a declared-kind decode in Java, not a database
     cast. The 973 is "the product's raw read plus exec's decoder", and the real design would inherit that. Building
     the referee on it entrenches a raw-grid `cast` that converts where Pure raises. I found no register row for that.
  2. **The cast is not value-preserving.** Five flat matches that are equal with NO cast at all diverge once the
     product's cast is written: `test1`, `test2`, two join-isolation tests, and `testSQLQueryMergingForInnerJoins2`
     (`move.py`: label blank, so the uncast unordered compare matched). The record says the relabel matched there.
     It does not say that no cast matched either, nor that the cast therefore changes values. Cause unread.
  3. **Finding (b) is the visible tip of this, not a separate defect.** Every late-bound cast is a relabel. Boolean is
     merely the kind whose decoder takes no text.
- A candidate the spike did not try is `cast(@Number)->toFloat()` or a typed conversion function, which would convert
  in SQL.

**R3. The "smallest honest improvement" is not well defined as written.**

**(i) Step 2 needs the verdict moved after the body.** The spike's product read ran only AFTER the body's run
(`MinimalCorpus.bodyFinished` -> `judgeDeferred`), beside the referee, which still decided.
- `ProductGolden`'s own javadoc and 3.2 say why: a run starts no run (RunScope rules 1 and 4).
- So "its golden read by the product ... done here for every flat golden" was done as a shadow, not as the verdict.
- To make it decide, the SQL-text assert's verdict must move from the verdict step inside the run to after the body.
  That is a change to when and where the referee hook is called. It must be measured by `OneSeamLedgerTest`, and its
  interaction with the body is undesigned: later asserts, `assertError`, the listener's order, a failing assert
  mid-body.
- No new hook TYPE is needed. `SessionSource.given` and `TestSessions.over` are D68's existing facility, and the
  referee is already a hook implementation. A new CALL SITE is needed, and the record does not mention it.

**(ii) Step 1 cannot replace "RefereeVerify's 1,417 lines".** The 392 / 374 instance-frame matches still go through
RefereeVerify's graph path: page membership, fan-out collapse, `orderedVerdict` with ties grouped, the 2-ULP residue.
Only the flat comparison (`goldenRowsCompareOld` and its helpers) is replaced.

**(iii) "What the referee's own comparison let pass" is overstated for the 49 that move with the cast.** Each was
read against `RefereeVerify` (`norm`, `:1400-1450`; `goldenRowsCompareOld`, `:760-930`):

| Count | What moves | Assessment |
|---:|---|---|
| 40 | a golden Decimal / Integer against our `Number` carried as a Double | Mostly ~30 `calendarAggregations::test*Value` and the percentile tests: two typing questions, not 40. Pure's answer for them was not read. "Diverge and record" (question 4) cannot be ruled until it is (the upstream-fidelity tenet: both answers read, never guessed). They may be lite typing defects, not wrong passes. |
| 2 | `testChainedUnionsWithMapAggregation` (both), row count | A real loss. This is the referee's golden-side single-column NULL-row drop for value frames, which cites legend-engine's own assert as its receipt (`RefereeVerify.java:765-775, 831`). It is legend-engine's `.values` boundary, not a wrong pass. The record calls one of them "a fan-out collapsed". Both are the NULL-row drop: fan-out collapse is on the instance path, not here. |
| 5 | the asserts the product's cast breaks (R2) | A real loss caused by the cast. |
| 2 | String against Boolean | The product cast's gap, finding (b). |

So, at most 40 of the 49 could be passes the equality rule calls wrong, and that is not yet established.

**(iv) The improvement inherits R2.** Its "1,128 with the product's cast" is exec's Java decode.

## SHOULD-KNOW

**S1. Product finding (c) is a ruled register row, not a new finding.**
- `PlanMaker.runtimeOf` (`:1208-1243`) does return `given` first, silently, so the behaviour is real.
- Callers that pass a given runtime:
  - `Execution.run*` (`Execution.java:46-138`) and `runOnProjectDatabases` (`edge/EdgeServer.java:41`,
    `server/ConnectionResolver.java:41,49`);
  - legend-engine's door: the request's runtime via `edge/ExecuteInputs.runtimeOf` -> `TypedQuery.runtime`, used by
    `PureV1Routes` (`:281, :323, :412`) and `HostAnswers` (`:479`);
  - the test road: `testplan/TestPlanner.java:49`, the lane's runtime;
  - internally: `OutputPlan` and `SnapCopy` (their runtime parameter).
- **Upstream** (pinned `core/pure/router/store/routing.pure:589-605`): a `from(T, runtime)` expression is routed with
  `getRoutingStrategyFromRuntime($fromRuntime)`, which replaces the outer strategy. So legend-engine runs the
  `from()`'s runtime.
- **The register already records exactly this:** S187 ("legend-engine routes each `from()`'s expression on its own
  runtime ... given one, every statement runs there"), RULED 2026-11-10 ("Agree with all 3"), tested by
  `QueryRuntimeTest`.
- Round 2's "legend-engine's answer ... was not read" and question 6 ("refuse it?") re-ask a ruled question. At most,
  they should cite S187 and ask whether the single-`from()` given≠named case deserves a re-ruling.
- A refusal would also hit the test road, which passes the lane's runtime as given. How many corpus / PCT bodies name
  another runtime in a `from()` is unmeasured.

**S2. Product finding (a), the delimited raw-grid column, is all dialects, changes answers, and is test-road only.**
- The fix is in `lowering/Fold` (`:1180-1182`), so every dialect gets `PHYSICAL_QUOTED`.
- Effects by dialect:
  - no change where identifiers are case-insensitive or always case-sensitive: DuckDB, MySQL, MariaDB, SQLite, BigQuery,
    Databricks, ClickHouse;
  - a flip on H2 (bare folds to upper; `H2.columnName` `:442-460`), Postgres (bare `PHYSICAL` was spelled folded to lower
    by `physicalName`; `Postgres.java:1421-1459`) and Snowflake (base `ident`, folds to upper).
- **What the flip means.** A read whose case equals the reported label now works (`select 1 as "fullName"`, then
  `$r.fullName`). A read of an UNQUOTED label written in another case now fails where it used to work:
  `select 1 as fullName`, then `$r.fullName`, on H2, Postgres and Snowflake. The H2 probe tested only
  `"fullName"`->`fullName` and `fullName`->`FULLNAME`, never the case that breaks.
- **Evidence offered:** core and test-runner targets, whose raw-grid tests are DuckDB (`ExecuteInDbDuckDbTest`), which
  is case-insensitive.
- **Not reported:** the corpus lanes' overall pass counts with the fix, and the PCT on Postgres and H2.
- **"A finding for the product ... a user's `executeInDb(...)`" is wrong.** Raw SQL is refused on every product door
  (`QueryDoor.TestOnly.RAW_SQL`, `:52-58`; register S307). It is a test-road finding.
- Whether a late-bound column name matches its label case-exactly is a semantics choice for the user (and possibly a
  register row), not a one-line fix.

**S3. The decline table mislabels one row and over-declines another.**
- "Refused by the product (a multi-node plan's `TDSVAR`) 2" is wrong. The two asserts that reach that rule are
  `testMilestoningColumnProjectionWithNonMilestonedTable` and `testNoopFunctions`. They are refused because a raw
  grid's column of database type NULL has no Pure type ("no Pure type is named for it (WireTypes)"): a third product
  limitation, unreported. The five `TDSVAR` refusals fall earlier, under the plan-text decline (`trace.py`).
- "Enum decode changed a cell" (20 on DuckDB): 10 of the 20 match WITHOUT the decode (`engNoDecode` = MATCH). So the
  decline is avoidable for 10 and they belong in the measured set.
- Combined with R1, a fair strict figure on DuckDB is about 934 (58%).

**S4. The ceiling is a bound, not an estimate.** 85% = (973 + 392) / 1,610, which assumes every graph fetch survives,
under the unordered, decoded cast form. Nothing about the 392 is measured. On round 1's flat data, strict survival was
88% of a subset. A flat projection of a graph fetch judges a different query. It also excludes the declines, some of
which are avoidable (S3), and the computed goldens, some of which may fold. Call it "the most the graph bucket could add".

**S5. The declines against the record's own design.**
- **Consistent with the design:**
  - the 74 computed goldens (M3: no literal at the door; but 60 of the 65 on the flat path match, so this is a real
    cost of the program form);
  - the 12 plan texts (hole filling is referee emulation; all 12 match);
  - the 45 paged chains (page membership is test-only judging; 30 of 31 measured match unordered);
  - the 44 in-list temps. The design could write legend-engine's pre-step statements as setup, but that is emulation
    in another form.
- **Avoidable:** the 10 enum asserts (S3).
- **Not valid declines for the improvement path:** none of these declines applies to the improvement, because the
  harness holds the computed text at verdict time. The record does not say so.

**S6. M1 and M6 are honestly re-stated, not resolved.**
- The comparison is now under legend-engine's equality: `HostRules(AS_WRITTEN_IN_PLACE)`, an Integer and a Decimal
  NOT equal, which is right for an engine-edition body (`HostEquality.java`). It differs from lite's by 2 asserts on
  DuckDB, both `testUsingSameAggFunctionTwice*`.
- It is still harness Java calling `Equality.rowMultiset` / `ordered` directly, not a planned assert, so no planner
  refusal is seen.
- "The corpus's equality" for a row comparison is a framing: legend-engine's corpus compares SQL text, never rows.
  Which edition the door's rewritten assert is typed in is a design choice.
- The data is still the referee's ledger, replayed by raw JDBC (`ReplayReferee.replay`), so branch B with its crutch.

## NOTE

- Status of round 1's must-knows:

| Must-know | Status in round 2 |
|---|---|
| M3, M5 | answered by declining by name |
| M6 | acknowledged |
| M1 | the number rule is answered; the planning is not |
| M2 | measured by a broken Java stand-in (R1) |
| M4 | real program, non-converting cast (R2) |

- `ProductGolden`'s class javadoc (`:20-29`) still describes round 1: lite's H2, lite's rules, "in order where our chain
  is ordered". The round-2 method javadoc is correct.
- The README's improvement 1 is headed "its comparison replaced by the product's". That is round 1's M1 overclaim again.
  4.6 says correctly that it is the host judge's.
- The timings are unverifiable from committed material; they are labelled as not the program form's cost, which is
  fair.
- "1,000+ goldens refused on H2" (the Fold finding) has no committed log; it is unverifiable.

## How far round 2 can be trusted, and what I would decide

**Trust:**
- the counts, the sums, the join, the 2.1.214 baseline;
- the decline sizes (one mislabelled, one over-broad);
- the M6 and plumbing analysis.

**Do not trust:**
- the ordered-form result and the "ties" story (R1);
- "the product's cast" as a conversion the design can rest on (R2);
- the improvement's "done here" (R3(i));
- the improvement's deletion claim (R3(ii));
- finding (c) as new (S1);
- finding (a) as a safe one-line product fix (S2).

**Decide on this evidence:**
1. Do not rebuild the referee as an ordinary two-target program now. The reasons are those on the record: two-target
   exec and host rules needing rulings, declared types unreachable at the door, 392 graph asserts unmeasured. They are
   not the 56% / 60% figures.
2. Before taking the improvement, fix its definition:
   - when the verdict is settled;
   - which parts of `RefereeVerify` stay;
   - keep the NULL-row drop, as legend-engine's own boundary;
   - replace the raw-grid `cast` with a converting construct, or rule on its semantics first;
   - answer the 40 `Number` columns from Pure's own definitions before asking "diverge and record".
3. Do not land the Fold change as written. Measure the H2, Postgres and Snowflake raw-grid cases, and put the case rule
   to the user.
4. Drop question 6, or reframe it as a re-ruling of S187.
