# Pricing design tenets

Each tenet binds code that exists in this commit, says what checks it, and says where it does not yet hold.
They sit under the repository's own rules (`AGENTS.md`): *Java orchestrates, the database executes*, no fallbacks,
total knowledge and demand-driven work.

## PT1 One valuation road

Every value is computed by one set of Pure functions in `projects/pricing`, compiled by legend-lite to SQL. There is no
second pricer to keep in step with it.

*Checked by:* `PricingIntegrationTest`, which runs the Pure on DuckDB, H2 and SQLite.

## PT2 The database computes; the host orchestrates

A value that can differ from row to row is computed by the database.

## PT3 Contract rows carry no model

A cashflow row holds adjusted dates, year fractions, currency, collateral (`CSA`) and index. It holds no valuation date,
curve name or model. Models are bound by `MODEL_ID` in binding tables, so several models price the same trades over the
same scenarios in one query, and a trade's rows survive a move of the valuation date or a change of curves.

*Checked by:* the multi-model, multi-CSA case in
`testExactCurvesAntiDuplicationParSwapsMultiModelSharedScenariosAndCsa`.

## PT4 Named refusals, never fallbacks

Missing or invalid data raises `fail('CODE: the row')` in the database, the code first. It never becomes a zero, a NULL that a `SUM` drops, a
default curve or a dropped row. See [error handling](architecture/error_handling.md).

*Checked by:* `testNamedRefusalsWithPositiveBaselineAcrossAllLanes`: each refusal is asserted beside a passing baseline.

## PT5 Keys are unique, and the query says so

A duplicated key would double a value silently, so Pure counts key rows and raises `DUPLICATE_KEY`, whether or not the
database declares a primary key. A cashflow is keyed by `(tradeId, legId, cfIdx)` alone: the same key under another
currency or CSA is still a duplicate.
