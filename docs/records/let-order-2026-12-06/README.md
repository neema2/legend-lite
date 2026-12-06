# The let-order fix (2026-12-06)

Branch `claude/fix-let-order-f4703r`, from `main` 837c14a5. Assigned by the orchestrator: "It's a wrong answer: Pure
evaluates a let where it is written." Lands after rule 3 (private seeds), with the S129 amendment for the user's word.

## The defect

`let before = x::count(); executeInDb('insert ...'); assertEquals(1, $before)` answered 2 on DuckDB and H2; legend-pure
answers 1. A read let is spliced into its readers (S129, the user's ruling of 2026-11-02), and S129 promises that where
an effect stands between the let and a reader its rows are staged at the let's turn -- but only a raw `executeInDb`
grid was (`LetPlanner.Kind.STAGED_GRID`). Every other let that reads the database was spliced past the effect.

- **Test road only.** The product's doors refuse every database effect (`QueryDoor.TestOnly.EFFECT`, all of
  `NativeFn.Effect.isDbEffect`), and PR #67 refuses by name a product store write that changes a let's tables
  (`StagedRows.refuseLetsTheWritesChange`).
- **Reach on main** (a print-only probe in `refuseLetsTheWritesChange`, commit a102575a, shown to fire on exactly the
  two failing shapes): corpus DuckDB 0 of 5618 rows, corpus H2 0 of 5337, PCT channels A and B on DuckDB 0 (20
  suites).

## The fix

- `LetPlanner.Kind.STAGED_VALUE`: a let whose value is ONE value a cell holds (a primitive, to one or zero-or-one),
  reads the database, and is read after a later database effect. `PlanMaker.stagedValueLet` computes it at the let's
  turn (`CREATE TEMPORARY TABLE legend_stage_<let>_value<place> AS` its statement, on the product's statement road, as
  `stagedLet`); the let is bound to that table's one cell (`StagedRows.valueBoundTo`: a `TypedPlannedValue` of
  `SELECT *` of the table, lowered as a scalar subquery -- GeneratorSplice's leaf, no new node, no new MIR). The three
  assert planners (`DatabaseAsserts` twice, `HostAsserts`) bind it by the same name (`StagedRows.valueTable`), as they
  bind `STAGED_GRID`; `BodyClass.admittedLet` admits it. A value of the process's catalog stays a splice (no effect
  changes it), as `STAGED`'s catalog rows do.
- Any other let that reads the database, read after a database effect (rows, a list, an object), is refused by name in
  `StagedRows.refuseLetsTheWritesChange` (frames excepted: the test road's eager run), naming the fix: read it before
  the effect, or `->stage()` the rows.
- No SQL grows where nothing writes: a let with no later effect stays a splice (pinned by `LetOrderTest`).
- A LAMBDA let is not refused: it is a function, and its body reads the database where it is applied, in Pure too
  (`let query = {|Person.all()->project(...)}; <setup effects>; execute($query, ...)`). The round's first pass refused
  it -- m2m2r's `executeProjectWithNestedDerivedProperty`, and the four tests after it that read the `Person` table it
  makes -- and the exemption put them back (`StagedRows.heldAtItsTurn`; `LetOrderTest`'s lambda case).
- Held within the guards, no pin up: one render call site (a held value is made by `stagedLet` itself, beside staged
  rows: the one-seam count of `SqlDialect` call sites unchanged); the asserts' planners bind both held kinds through
  one core entry, `PlanMaker.heldLet` (replacing the grid's three reaches: the core contract SHRINKS by one, pinned
  down); `LetPlanner` at its ledger pin (191).
- The probe is gone.

### A known limit (the same as PR #67's)

A let whose value reads the database only through another let's lambda (`let r = $q->eval()`) is not seen as reading
the database (the scan does not follow a variable to its lambda), so neither held nor refused. Reach: 0 (the probe saw
no database-reading let read across an effect at all).

## Tests

`test-runner/.../test/LetOrderTest`: the shape on DuckDB and H2 (a), a let read around an effect (b), a let read
through another let (d), a lambda let applied after an effect (e: it reads the new rows, as Pure), a let with no
effect after it (c); the splice kept where the read precedes the effect (no
`legend_stage_n_value` table in the plan) and the table made where it follows; rows read across an effect refused by
name.

## Follow-up (named; the orchestrator, 2026-12-06: option (2) under the freeze)

**Relations computed at the let's turn too.** Not pure reuse, measured: an explicit
`let s = rows->stage(); executeInDb(insert); assertEquals(1, $s->size())` is refused on the test road today ("no
class admits the body [assert,effect,let-staged]"). It needs (a) `PlanMaker.stagedLet` over the let's own value when it
is not a `stage()` call; (b) `BodyClass.admittedLet` admitting `STAGED`; (c) the three assert planners binding it
(`StagedRows.boundTo`, its store by `storeOf` over the let's value and the runtime); and (d) the consequence: an
explicit `stage()` in a test body with asserts becomes admitted -- a widening of the test road that needs its own
ruling. Reach of the relation case today: 0 everywhere (the probe counted every database-reading let).

## The S129 amendment (draft, for the user's word; sent to the orchestrator)

> A READ let is evaluated where it is read: spliced into each reader, so once per reader; a reader that never runs
> never evaluates it. Where a database effect stands between the let and a reader (the test road's: an
> `executeInDb`, a temporary table, a load; a store write is PR #67's rule) and the let's value reads the database,
> it is computed AT THE LET'S TURN into a temporary table of the session, as Pure binds it: a raw grid's rows
> (`LetPlanner.Kind.STAGED_GRID`, D75) and one value a cell holds, a primitive to one or zero-or-one
> (`LetPlanner.Kind.STAGED_VALUE`, read as that cell); any other such let -- rows, a list, an object -- is refused by
> name, naming the fix (read it before the effect; `->stage()` the rows). Visible only (1) where a read let raises:
> at its first reader's turn, not the let's; (2) where a non-deterministic value (`now()`, a random) is read twice:
> two evaluations.

## The round

On b1b425e2 (the final commit): `//core:core_tests`, `//test-runner/...`, `//pct:pct_duckdb`, `//pct:pct_channel_b`
-- 72 of 72 pass; the guards (`//core:guardrails`, `//core:census`, `//compatibility/test-runner:guardrails`,
`//test-runner:guardrails`) pass; both corpora against the probe run on main (main plus a print-only probe, a102575a):
DuckDB 5618 rows, 0 moves; H2 5337 rows, 0 moves.

Pins: two SHRINKS pinned down in the change, none up -- the core's contract with the test runner (count 9) 1,368 ->
1,367 (`CoreContractLedgerTest`), count 5's doors unchanged at 253; `SqlDialect` call sites 110 -> 107
(`OneSeamLedgerTest`); `LetPlanner` at its `JavaEvalLedgerTest` pin, 191.

The first round (d7f55fc6) moved five corpus tests a lane -- the lambda let refused, above -- and tripped four guards
(the ledger, the contract, a database named in a test, a new render call site); each was fixed in the code, no pin up.
