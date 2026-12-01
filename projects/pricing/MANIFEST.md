# `pricing` — Linear Rates Core

Pure relational linear-rates pricing core; it needs no compiler change. Depends on no other project (`PROJECT_DEPS["pricing"] = []`).

## Exports

| element | kind | note |
| --- | --- | --- |
| `pricing::Store` | store | tables `PR_SCENARIO`, `PR_CURVE_KNOT`, `PR_DISCOUNT_BINDING`, `PR_INDEX_BINDING`, `PR_CASHFLOW` |
| `pricing::Mapping` | mapping | maps `PrScenario`, `PrCurveKnot`, `PrDiscountBinding`, `PrIndexBinding`, `PrCashflow`, `PrInterpMethodCode`, `PrCouponTypeCode` |
| `pricing::PrInterpMethod` | enum | `LOG_LINEAR_DF`, `LINEAR_ZERO`, `LINEAR_DF` |
| `pricing::PrCouponType` | enum | `FIXED`, `TERM_INDEX` |
| `pricing::PrScenario` | class | `scenarioId`, `valuationDate` (`StrictDate`) |
| `pricing::PrCurveKnot` | class | curve knots keyed by `(modelId, scenarioId, curveId, knotIdx)` |
| `pricing::PrDiscountBinding` | class | `(modelId, currency, csa) -> discountCurveId` |
| `pricing::PrIndexBinding` | class | `(modelId, rateIndex) -> projCurveId` |
| `pricing::PrCashflow` | class | immutable contractual cashflow rows keyed by `(tradeId, legId, cfIdx)` |
| `pricing::discountFactorFacts` | function | the one discount-factor lookup: for distinct keys `(modelId, scenarioId, curveId, d)`, each key's `df` or its named `refusal` as data; it never fails, the caller raises. Curves are read by `MARKET_ID`, in integrated-rate space `I(t) = -ln P(0, t)` |
| `pricing::requiredDiscountFactors` | function | the lookup with each refusal raised as worded, for a caller with nothing of its own to name |
| `pricing::curveDiscountFactors` | function | the same for any targets, duplicates allowed |
| `pricing::flowRef` | function | a cashflow's key as text (`trade/leg/index`), named in refusals |
| `pricing::cashflowPvs` | function | trade NPVs at grain `(modelId, scenarioId, tradeId, ccy, csa)`; every discount factor its flows need is one lookup row, each distinct date interpolated once; a duplicate cashflow key is counted and refused before any lookup, the distinct keys are asked of `discountFactorFacts` once, and a key's refusal is raised naming the cashflow |

## Design Motivation: `MODEL_ID`, `CSA`, and `PR_SCENARIO`

1. **Contract rows, rolled at the start of the day (`PR_CASHFLOW`)**: Trades store adjusted `StrictDate`s, ISDA year fractions (`DCF`, `OBS_DCF`), `CCY`, `CSA`, and `RATE_INDEX`, with **zero** valuation dates, float times, or curve IDs. Rolled trade rows need no regeneration as valuation dates roll or curves change.
2. **Collateral discounting (`CSA` + `PR_DISCOUNT_BINDING`)**: Collateral agreement ID is part of the cashflow and discount-binding key from day one, keeping `(modelId, scenarioId, tradeId, ccy, csa)` as the invariant valuation grain so dual-CSA and cross-currency discounting attach without breaking curve-naming or trade-table schemas.
3. **Model comparison over shared shocks (`MODEL_ID`)**: Every market table (`PR_CURVE_KNOT`, `PR_DISCOUNT_BINDING`, `PR_INDEX_BINDING`) carries `MODEL_ID` while `PR_SCENARIO` owns `SCENARIO_ID -> VALUATION_DATE`, allowing multiple curve models (e.g. `LOG_LINEAR_DF` vs `LINEAR_ZERO` vs challenger curves) to be evaluated side-by-side over shared market scenarios (risk bumps, stress shocks, historical replay dates) in a single query.

## Conventions

- **Currencies & CSAs**: ISO 4217 uppercase 3-letter codes (`USD`, `EUR`, `GBP`, `JPY`); single-CSA discounting uses `CSA = CCY` (e.g. `USD/USD`); cross-CSA uses the collateral currency/agreement code (e.g. `USD/EUR`).
- **Rate indices**: Canonical names `<CCY>-<BENCHMARK>` (e.g. `USD-SOFR`, `USD-TERM-3M`, `EUR-ESTR`, `EUR-EURIBOR-3M`).
- **Curve IDs**: `<CCY>_OIS` for own-currency CSA discounting (`USD_OIS`), `<CCY>_DISC_<CSA>` for cross-CSA collateral discounting (`USD_DISC_EUR`), `<CCY>_<TENOR>` for projection (`USD_3M`).
- **Calendars & Dates**: All dates in `PR_CASHFLOW` are business-day-adjusted `StrictDate`s; `DCF` / `OBS_DCF` are pre-computed ISDA year fractions; curve times use `ACT/365F` (`dateDiff(valuationDate, d, DAYS) / 365.0`). Calendar IDs follow `core-calendar`'s `CC_CALENDAR` (`USNY`, `US_GOVT`, `TARGET`, `GBLO`, `JPTO`, `CATO`, `AUSY`, `CHZU`).
