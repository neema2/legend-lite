# Discount factors: one lookup, refusals as data

Every discount factor the model reads comes from one function, `pricing::discountFactorFacts`. This page says what it
answers, why a refusal is a value there and not a failure, and how the valuation query uses it.

## The lookup

`pricing::discountFactorFacts(keys)` takes distinct keys `(modelId, scenarioId, curveId, d)` and answers one row per
key, never more and never fewer:

| Column | Holds |
| --- | --- |
| `df` | `P(valuationDate, d)`; empty when the key is refused |
| `refusal` | the named refusal as text; empty when the key has a discount factor |

Exactly one of the two is set: `df` is written as "empty where `refusal` is set", so the two cannot drift apart. The
function never fails. Asked a good key, an unknown scenario and an unknown curve in one call, it answers all three.

| Refusal | When |
| --- | --- |
| `MISSING_SCENARIO: scenario S` | no `PR_SCENARIO` row for the key's scenario |
| `MISSING_CURVE_KNOTS: model M, scenario S, curve C` | the scenario's market holds no knots for the curve under the model |
| `DUPLICATE_KEY: PR_SCENARIO S` | the scenario is loaded twice (its two rows could name different dates or markets) |
| `CURVE_KNOT_INVALID: model M, scenario S, curve C` | the knots are out of order, not after the valuation date, non-finite or of mixed methods |

The keys must be distinct: the caller groups them first, as `pricing::curveDiscountFactors` does for any targets.

## Keyed by market

A scenario names its market (`PR_SCENARIO.MARKET_ID`), and curve knots are keyed by `(MODEL_ID, MARKET_ID, CURVE_ID,
KNOT_IDX)`. The lookup reads the key's scenario for its valuation date and its market, then reads that market's
knots directly. A curve's segments are therefore built once per market, however many scenarios (as-of times) name it,
and the statement reads `PR_SCENARIO` once less than when the knots were reached through their join to the scenario
(five scans to four).

## Why a refusal is data

- **The lookup knows the key; the caller knows who asked.** A lookup that fails can only name the curve. Handed the
  refusal as a value, the valuation query raises it with the cashflow:
  `MISSING_CURVE_KNOTS: model M1, scenario UP_10BP, curve USD_OIS, for T1/FIXED/0`.
- **One call answers every key.** A caller that wants to know which keys cannot be priced reads the `refusal` column;
  it does not have to run the query once per failure.
- **Nothing is priced on a refusal** (PT4 holds). No caller in the model reads `df` without reading `refusal`:
  `pricing::cashflowPvs` raises every refusal it is handed, and `pricing::requiredDiscountFactors` is the lookup with
  each refusal raised as worded, for a caller with nothing of its own to name (`pricing::curveDiscountFactors`).

## How the valuation query uses it

1. **Count the keys.** Each cashflow's key `(trade, leg, index)` is counted over `PR_CASHFLOW` before anything is
   looked up. A key that appears twice is refused, `DUPLICATE_KEY: PR_CASHFLOW T1/FIXED/0`, also when the two rows
   differ in currency or CSA.
2. **One lookup row per discount factor a flow needs**: `PAY` on its discount curve, and `START` and `END` on its
   projection curve for a coupon still to fix.
3. **Ask once.** The distinct `(model, scenario, curve, date)` keys of those rows go to `discountFactorFacts` in one call.
4. **Join back and raise.** Each answer returns to the flows that asked. A refusal is raised there, with `, for ` and
   the cashflow appended.
5. **Count the rows.** A flow's key is unique after step 1, so more than one priced row for a flow can only be a
   scenario, binding or market row loaded twice. It is counted in the group that sums the flow and refused,
   `DUPLICATE_KEY: a scenario, binding or market row repeats, for T1/FIXED/0`; it is never summed twice.

Until this change one window after all the joins did the work of steps 1 and 5, over a row per flow, model and
scenario. Step 1's window is over the cashflow table alone, and step 5 is a count in a group the query already makes.

## What checks it

- `PricingIntegrationTest` asks the lookup a good key, an unknown scenario and an unknown curve in one call and reads
  the three answers; it asserts the valuation query's refusal word for word, cashflow included.
- The same test pins how many times the statement reads each table: the table's name directly after `FROM` or `JOIN`
  is one scan (a refusal's text that names the table is not), each under a ceiling per database, and a database with
  no ceiling fails the test. Measured on DuckDB, SQLite and H2 alike: three scans of `PR_CASHFLOW`, four of
  `PR_CURVE_KNOT`, four of `PR_SCENARIO`.

## Cost

The SQL grows: on DuckDB 24,286 to 25,349 bytes. The refusal travels as a text
column to where it is raised, and the key count is a window in a relation the statement writes more than once. Run time
is not established: timed on DuckDB (100,000 to 400,000 cashflows, 1 to 20 scenarios) the same code varied between
runs by more than the old and new differed.
