# The PCT ratchet drift: `//pct:pct_channel_b_lite_essential`, "judge characters grew: 667997 > 667950"

Measure only. The pin is `channel_b.essential.judge.chars 667950` in
`pct/src/test/resources/org/finos/legend/lite/pct/channelb/ratchets.tsv`, last set at `d94a88e` (2026-12-03 09:21,
"reference lane re-blessed at 87624afbf"). It is the same at every commit below.

## The answer

The +47 characters are **not batch A's**. They come from `0784e1c` ("C10/C11: a list prints [a, b] in every edition; a
written DateTime's text is a function of the edition"), the head of `claude/one-edition-l4-z7trsb` and batch A's own
base. The base `6e8cd3b0` inherits them unchanged.

| Commit | `pct_channel_b_lite_essential` | judge chars (pin 667950) |
|---|---|---|
| `4b82c42` (parent of 0784e1c) | PASS | 667950 (probe sum) |
| `0784e1c79` | **FAIL**: `Essential judge characters grew: 667997 > 667950 (ratchets.tsv)` | 667997 |
| `6e8cd3b0` (base) | **FAIL**, the same message | 667997 |

The other pins of the same test (judge statements 475, plan JSON, discovered 345) hold at both commits; the statement
count is 475 at both. The bisect (`git bisect run` over the 27 commits `d94a88e..0784e1c79`, Essential alone):
538bc86, d7a7106, c92dd00, cff0d8a and 4b82c42 within the pin, and 0784e1c the first bad commit (`pct-ratchet-drift/bisect.txt`).

## Which test grew

The test sums one number per suite and writes no per-test breakdown. To get one, a TEMPORARY print of each judge
statement with its test was added to `ChannelB.addJudge`. It was applied only in the build tree, reverted after each
run and never committed. It ran at `4b82c42` and `0784e1c`. Totals: 667950 to 667997, 475 statements at both.
**Exactly one test changed:**

- `meta::pure::functions::string::tests::toString::testPairCollectionToString`: 1070 to 1117 characters (+47), one
  statement. In the actual side, a Pair's list-valued `second` was printed with
  `CAST(to_json(CAST(p.second AS JSON)) AS VARCHAR)` and is now printed with
  `concat('[', coalesce(list_aggregate(CAST(p.second AS VARCHAR[]), 'string_agg', ', '), ''), ']')`. That is C10's
  stated change ("a list prints [a, b] in every edition"). Both statements in full are in
  `pct-ratchet-drift/judge-sql-diff-4b82c42-to-0784e1c.txt`; every statement per test, gzipped, is in
  `essential-judge-statements-<commit>.tsv.gz`.

So the pin needs a re-pin, justified by C10, or the SQL needs to shrink. That is the program's decision under the guard-file
rule; nothing was re-pinned here.

## The siblings: lite's own door in //pct, at both commits

| Target | 0784e1c79 | 6e8cd3b0 |
|---|---|---|
| `//pct:pct_channel_b_lite_essential` (pins discovered, judge statements, chars, plan JSON; ledger rows) | FAIL (chars 667997 > 667950) | FAIL (the same) |
| `//pct:pct_channel_b_lite_grammar` | PASS | PASS |
| `//pct:pct_channel_b_lite_relation` | PASS | PASS |
| `//pct:pct_channel_b_lite_standard` | PASS | PASS |
| `//pct:pct_channel_b_lite_unclassified` | PASS | PASS |
| `//pct:pct_duckdb_lite_essential` (channel A, lite's ledger; 345 cases) | PASS | PASS |
| `//pct:pct_duckdb_lite_grammar` (137) | PASS | PASS |
| `//pct:pct_duckdb_lite_relation` (469) | PASS | PASS |
| `//pct:pct_duckdb_lite_standard` (205) | PASS | PASS |
| `//pct:pct_duckdb_lite_unclassified` (93) | PASS | PASS |

A passing channel B lane holds all four of its pins in both directions: growth fails, and so does a shrink of more
than 1%. No second drift exists on lite's door at either commit. These are all the `//pct` targets run with
`-Dlegend.harness.door=lite`. Each was run with `--cache_test_results=no`.

## Why the plan-JSON pin grew by 846 when the SQL grew by 47 (2026-12-04)

`channel_b.essential.judge.plan` also moves, 13233727 to 13234573 (+846), and also from that one test alone. The test's
verdict-step plan JSON goes 20332 to 21178. A temporary print in `ChannelB.judgeSql` dumped the test's
`TestPlanJson.writeStep` at `4b82c42` and `0784e1c` (reverted, never committed). Both dumps are in
`pct-ratchet-drift/testPairCollectionToString-verdict-plan-<commit>.json`. All 846 characters are in the step's fused
`sql`:
- `fused.sql.statement`: **+47**, the statement text, carried once (`WITH __e_0` occurs once in each plan).
- `fused.sql.tree`: **+799**, the same query as a typed expression tree, all of it in the actual side's CTE
  (`tree.ctes[1].query`). The old print was `cast(call TO_VARIANT … JSON)`. The new one is
  `concat(concat('[', coalesce(reduceCollection(STRING_AGG, cast(… AS VARCHAR[]), extras [', ']), '')), ']')`, which
  adds 2 `call` nodes (15 to 17), 4 `stringLit` nodes (16 to 20) and 1 `reduceCollection` (2 to 3). Every node carries
  its full typed `"type"` object (about 90 characters, e.g. `{"_type":"typed","sqlType":{"_type":"scalar","name":"VARCHAR"},"nullable":false}`).
- Nothing else in the step moved (`verdicts`, `roots` and `layout` are the same size). There is no second copy of the
  text and no escaping growth.
