# The core's public API for the test runner: a proposal (draft, 2026-11-30)

**The question (the user):** "i dont really understand why test would call 136 different assert constructors or methods
for example? shouldnt the planner call 1 public method call instead of 136 or maybe like 3 (plan, inject message, get
answer) or SOMETHING like that? same question on test data - shouldnt it be one call like "generate test data" and that
is it?"

**The answer:** yes. Today the test runner reaches about 1,290 members of the core directly (count 9, with
compatibility counted), because the test code grew up inside the core and called whatever was nearby. A test runner
over this core needs about a dozen *entries*, one per feature it uses, plus the data types those entries hand back.

**The rule this proposal sets:** every feature the test runner uses comes through **one named entry** of the core (two or
three at most), listed by name in the core's contract. Everything else the test runner touches today is either moved
behind that entry, moved to the test runner, or deleted. The guard (`CoreContractLedgerTest`) then counts only what is
off the list, and that number goes to zero.

Sources: the count 9 research (`count9-report.md`: every member classified) and the count 5 research
(`count5-report.md`: every test-only unit classified), both of 2026-11-30.

---

## The entries, feature by feature

| # | Feature | Today (direct reaches) | The entry | Shape |
|---|---|---|---|---|
| 1 | Compile a model; type a test body | ~39 | `Compiler.compileModel`, `Compiler.query`/`queryResolved`, `TypedQuery` | Already the product's doors; stays as is |
| 2 | What an assert means | ~68 (41 builders, 27 piecemeal reads) | `AssertConditions.meaning(assertCall)` | One record back: the condition (a typed query), the sides, the message parts, the kind. The builders go private |
| 3 | Plan an assert's verdict | ~195 (the test runner writes the verdict SQL itself) | `SidePlanner.verdict(meaning, planContext)` | The core plans the verdict like any query (the tenet's words): one plan node back, a Boolean and the side values. The test runner stops writing SQL |
| 4 | Plan one side or a value | ~84 (planner internals) | `SidePlanner.side(spec, planContext)` | One plan node back, with its typed columns |
| 5 | The planner's context | (in 4) | `PlanContext.of(model, runtime, style, features, options)` | Today's 14-field `PlanEnv` record, made opaque |
| 6 | Generate test data | ~33 | `TestDataPlanner.forBody(body, planContext)` | One call: the seed steps, the body with the data spliced in, the expectations |
| 7 | Database effects and inline seeds in a test body | ~79 | `EffectPlans.plan(effect, program)`, `SeedPlans.plan(statement, program)` | If they are product functions (decision C). Else they stay in the test runner with two narrow entries |
| 8 | What a body does (effects, stores, writes) | ~16 | `StatementEffects.facts(statement)` | One record back |
| 9 | Run a plan; read typed rows | ~58 | `ProgramRunner` and its callback; `PlanRunner.stream` into a writer | Mostly there already (the collector left the core today) |
| 10 | Raise a recorded failure | ~20 (each exception's constructor) | `LegendError.of(record, phase)` | One factory |
| 11 | The plan as data | ~70 | `executionplan.*`, `PlanJson` read and write | Data, stays public |
| 12 | Shared words | ~300 | errors as records, values, the typed tree (read), the function catalogue, the model's facts | Data the entries hand back; narrower views where they help |

**Gone, not moved:** the let frames (47, the ruled follow-up: the eager let becomes a product feature), `probe/Shadow`
(21), the census's test words (4), the compatibility-serving classes still in `test-runner/` (21: they move to
`compatibility/`).

**The estimate:** about 1,290 reaches become about 360, nearly all of them data (the plan, the typed tree, errors), and
the *behaviour* the core offers the test runner becomes the dozen entries above.

## The decisions (each with a recommendation)

- **A. Who writes the verdict statement?** Recommended: **the core plans it** (entry 3), as the tenet says ("planned
  and computed like any query"). The alternative keeps the test runner writing SQL and makes the core's internal SQL
  tree (144 records and 48 helpers) public, so every change to it becomes a contract change. This is the biggest
  lever (~195).
- **B. Batching** (many verdicts in one `UNION ALL`; one assert's sides in one statement). Recommended: **a general
  planner feature**, "read N typed reads in one statement", which the lean-SQL work can use too; not test code.
- **C. Database effects and inline seeds** (`executeInDb`, `createTempTable`, `loadCsvToDbTable`, a `from()`'s
  CSV). Recommended: **product functions planned by the core** (entry 7): they are Pure platform functions; the query
  door refuses them today by a door rule, which stays.
- **D. The assert's meaning as one entry** (entry 2): already ruled (D7); build it and make the builders private.
- **E. The generator in a test body** (entry 6): recommended **one entry**; the generator is ruled product (D10).
- **F. The edge's printers** (169 test-only units: `PrintTail`, `PrintedRelations`, `PureRelationText`). They are
  product presenters waiting on one door: their design lifts a final print at legend-engine's and legend-pure's doors,
  but the server's `pure/v1` refuses any query whose answer is a single value or a list (`HostAnswers.unprobed`:
  legend-engine's JSON for one is unread), and a query ending in `toString()` or `toCSV()` answers a String -- so
  today only PCT's route and compatibility's test-body door reach them. Recommended: **keep them at the edge**, and
  let step 8's part B give `pure/v1` its single-value answer and call the same `PrintedRelations.lift`
  (WHAT-IS-LEFT item 8, BURNDOWN B11); then they are product-reached and leave count 5.
- **G. `ScanOrder` and `JsonKeyOrder`** (the assert boundary imposes an order the query did not define, and sorts JSON
  keys): recommended: **check whether the strict equality rule still needs them**; delete if not, else name them.
- **H. The contract as a named list:** count 5's and count 9's finish reads "every remaining reach is on the named
  list". Recommended: **yes**, with the entries above as the list.

## The order of work (a follow-up step after step 9 lands)

1. Entries 2 and 3 together (the assert's meaning, the core planning the verdict): the biggest shrink.
2. Entries 4 and 5 (a side planned to a plan node; the opaque context).
3. Entries 6, 7, 8 and 10.
4. The deletions (frames, probe, census words) and the moves (printers, compatibility-serving classes).
5. After each: the probe re-run, the pins moved down, the full round and the lanes.

What step 9 lands now: the pins (count 9 and count 5's directly-called entries, shrink-only), so none of this can grow
while it waits.
