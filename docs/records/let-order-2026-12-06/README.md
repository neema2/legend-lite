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
  reads the database, and is read after a later database effect. `PlanMaker.stagedLet` computes it at the let's
  turn (`CREATE TEMPORARY TABLE legend_stage_<let>_value<place> AS` its statement, on the product's statement road, as
  staged rows); the let is bound to that table's one cell (`StagedRows.valueBoundTo`: a `TypedPlannedValue` of
  `SELECT *` of the table, lowered as a scalar subquery -- GeneratorSplice's leaf, no new node, no new MIR). The three
  assert planners (`DatabaseAsserts` twice, `HostAsserts`) bind it by the same name (`StagedRows.valueTable`), as they
  bind `STAGED_GRID` (both through `PlanMaker.heldLet`); `BodyClass.admittedLet` admits it. A value read from the
  process's catalog is spliced, not stored (no effect changes it), as `STAGED`'s catalog rows are -- see follow-up 1.
  On a database whose dialect has no temporary-table spelling (MariaDB, MySQL, Trino, Snowflake, Databricks, BigQuery)
  the held value is refused by name, as staged rows and a staged grid are.
- Any other let that reads the database, read after a database effect (rows, a list, an object), is refused by name in
  `StagedRows.refuseLetsTheWritesChange`, naming the fix: read it before the effect, or `->stage()` the rows. Two kinds
  are exempt (`StagedRows.heldAtItsTurn`): a lambda (below, as Pure) and a FRAME (`let r = execute(...)`). A frame is
  NOT held at the let's turn -- its readers splice its chain again (`LetPlanner`'s FRAME; the test kinds' frame splice):
  under the database judge it never runs at its let, under the host judge it runs there once as a check, its rows
  dropped -- so `let r = execute(...); executeInDb(insert); assert($r...)` still reads after the insert, as on main. It
  is exempt only because refusing frames needs a corpus measurement first (alias lets reach frames indirectly): a
  follow-up, below.
- No SQL grows where nothing writes: a let with no later effect stays a splice (pinned by `LetOrderTest`).
- A LAMBDA let is not refused: it is a function, and its body reads the database where it is applied, in Pure too
  (`let query = {|Person.all()->project(...)}; <setup effects>; execute($query, ...)`). The round's first pass refused
  it -- m2m2r's `executeProjectWithNestedDerivedProperty`, and the four tests after it that read the `Person` table it
  makes -- and the exemption put them back (`StagedRows.heldAtItsTurn`; `LetOrderTest`'s lambda case).
- Held within the guards, no pin up: no new render call site (a held value is made by `stagedLet` itself, beside
  staged rows); the asserts' planners bind both held kinds through one core entry, `PlanMaker.heldLet` (replacing the
  grid's three reaches: the core contract shrinks by one, pinned down); `LetPlanner` at its ledger pin (191). The
  one-seam count is 107 MEASURED, HONEST 110 (the round, below).
- The probe is gone.

### Known limits (silent wrong answers left, both reach 0; follow-ups below)

- A let whose value reads the database only through another let's lambda (`let r = $q->eval()`) is not seen as
  reading the database (the scan does not follow a variable to its lambda), so neither held nor refused -- the same gap
  as PR #67's rule.
- A database read NESTED inside a let's value (`let n = executeInDb('select ...', $c)->...->size()`) is not caught:
  `StagedRows.touched` does not count a `TypedRawSqlRelation`, and `STAGED_GRID` covers only a let whose whole value is
  the raw read.

Reach of both: 0 (the probe saw no database-reading let read across an effect at all).

## Tests

`test-runner/.../test/LetOrderTest`: the shape on DuckDB and H2 (a), a let read around an effect (b), a let read
through another let (d), a lambda let applied after an effect (e: it reads the new rows, as Pure), a let with no
effect after it (c); the splice kept where the read precedes the effect (no
`legend_stage_n_value` table in the plan) and the table made where it follows; rows read across an effect refused by
name.

## Follow-ups (named; the orchestrator, 2026-12-06: option (2) under the freeze; the audit of 3914221b)

One line each, then the relations follow-up in full:

1. A catalog-only value: `PlanMaker` (planLet's `STAGED_VALUE` arm, :564) splices it with no table, but `heldLet` still
   points the asserts' planners at `legend_stage_<let>_value<i>` -- "table not found" where main answered (inferred, 0
   measured reach); decide the catalog case in one place both planners read.
2. A catalog-only let that is not a single value is refused after an effect, though no effect can change the catalog.
3. H2's `ON COMMIT DROP`: a DDL `executeInDb` between the let and its reader drops the held table -- a loud failure, as
   for `STAGED_GRID`.
4. A Number value that lowers to a tagged root has several columns: the scalar read-back (`SELECT *`) fails loudly.
5. Name collisions: a let literally named `n_value0` beside a held `n`; Postgres truncating names past 63 characters.
6. Wording: the refusal says "to one" where zero-or-one is held too (the code's message; a stale `stagedValueLet` in
   `BodyClass` and this record is corrected).
7. `GeneratorSplice.touchesTheDatabase` already has a broader "reads the database" test (it counts raw reads and
   frames) that could replace `StagedRows.readsTheDatabase`.
8. Refuse frames read after an effect (or hold them), after a corpus measurement of how many bodies it reaches.
9. `let r = $q->eval()`: follow a variable to its lambda when deciding whether a let reads the database.
10. A database read nested in a let's value: count `TypedRawSqlRelation` in `StagedRows.touched`.
11. **Relations computed at the let's turn too** (below).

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
> (`LetPlanner.Kind.STAGED_VALUE`, read as that cell). On MariaDB, MySQL, Trino, Snowflake, Databricks and BigQuery
> (no temporary-table spelling) that case is refused by name. A value read from the process's catalog is spliced, not
> stored (no effect changes it). Any other such let -- rows, a list, an object -- is refused by name, naming the fix
> (read it before the effect; `->stage()` the rows), with two exemptions: (a) a lambda let, whose body reads the
> database where it is applied, as in Pure; (b) a frame (`let r = execute(...)`), which is spliced and read AFTER the
> effect -- a difference from Pure (Pure runs it at the let), recorded here by this amendment, refused once a corpus
> measurement allows. Two cases are still silent wrong answers: (c) a let that reads the database only through
> another let's lambda (`let r = $q->eval()`); (d) a database read nested inside a let's value
> (`let n = executeInDb('select ...', $c)->...->size()`: the scan does not count a raw read inside a value). Visible
> otherwise only (1) where a read let raises: at its first reader's turn, not the let's; (2) where a
> non-deterministic value (`now()`, a random) is read twice: two evaluations.

Reach on main of the defect fixed: PCT channels A and B on DuckDB 0, corpus DuckDB 0 (of 5618 rows), corpus H2 0 (of
5337). Reach of (b), (c), (d): 0 by the same probe (no database-reading let read across an effect).

## The round

On b1b425e2 (the final commit): `//core:core_tests`, `//test-runner/...`, `//pct:pct_duckdb`, `//pct:pct_channel_b`
-- 72 of 72 pass; the guards (`//core:guardrails`, `//core:census`, `//compatibility/test-runner:guardrails`,
`//test-runner:guardrails`) pass; both corpora against the probe run on main (main plus a print-only probe, a102575a):
DuckDB 5618 rows, 0 moves; H2 5337 rows, 0 moves.

Pins, none up:
- The core's contract with the test runner (count 9): 1,368 -> 1,367 (`CoreContractLedgerTest`), a real shrink, pinned
  down; count 5's doors unchanged at 253.
- `SqlDialect` call sites (`OneSeamLedgerTest`): **107 measured, honest 110** -- NOT a shrink (the audit's B1). The
  asserts' three calls of `SqlDialect.render` (`DatabaseAsserts`:146 and :479, `HostAsserts`:158, a staged grid's read)
  moved behind a second wrapper, `PlanMaker.heldLet` -> `gridRead` -> `dialect.render`, which the guard does not follow
  (it follows one). The pin stays at the measured 107 (the guard asserts equality), with a comment saying so, as the
  PlanStyle note does ("THE HONEST NUMBER IS 7").
- `LetPlanner` at its `JavaEvalLedgerTest` pin, 191.

Not covered by this round: stress and PCT on databases other than DuckDB (CI holds those).

The first round (d7f55fc6) moved five corpus tests a lane -- the lambda let refused, above -- and tripped four guards
(the ledger, the contract, a database named in a test, a new render call site); each was fixed in the code, no pin up.
