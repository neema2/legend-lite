# Named refusals

A query that meets data it cannot price fails with a code (PT4), then the row it failed on, so a refusal in a large
book can be traced: `MISSING_DISCOUNT_BINDING: model M1, USD under CSA EUR, for T1/FIXED/0` (a cashflow is named
`trade/leg/index`, `pricing::flowRef`). One bad row fails the whole query; there is no partial result and no diagnostic
pass.

The discount-factor lookup itself never fails: it answers a key it cannot price with the refusal as text, and the
query that asked raises it, naming the cashflow (see [discount factors](discount_factors.md)).

| Code | Raised when |
| --- | --- |
| `MISSING_SCENARIO` | a requested scenario has no valuation date |
| `MISSING_DISCOUNT_BINDING` | no discount curve for a model, currency and CSA |
| `MISSING_INDEX_BINDING` | no projection curve for an index |
| `MISSING_CURVE_KNOTS` | a bound curve has no knots |
| `CURVE_KNOT_INVALID` | knots out of order, not after the valuation date, or non-finite |
| `INVALID_CASHFLOW` | the row's terms are impossible, or a started coupon cannot be projected |
| `MISSING_FIXING` | a coupon needs an observed rate that is absent |
| `DUPLICATE_KEY` | a key appears twice, or a scenario, binding or market row is loaded twice |
