# Honest verdicts: the user's answers (2026-12-05)

Asked after the spike's audit (`audit-SPIKE.md`), three decisions. The user's words, then what follows from them.

## 1. A String property mapped to an integer column

The user: "why can't we do what each upstream does in each edition? Lite can follow pure?"

What follows: each edition answers as its upstream does. Lite's and legend-pure's editions follow Pure: the property is
declared String, so it holds the text, by a cast in the SQL (one cast a value: proportionate). legend-engine's edition
(the corpus's door, `Harness.CORPUS`'s default ENGINE) keeps legend-engine's answer, the integer. One row of the edition
rows, read by the type-checker alone (the mapping's Pure is typed in its edition). Round 2 of the spike measures where
it applies and what moves before anything is built.

## 2. The 37 tests whose empty-on-both-sides pass witnesses nothing

The user: "I don't think it's crazy to test the 37 if easy to seed and actual useful to test - if it doesn't actually
test anything real or hard to seed we should not"

What follows: each of the 37 is classified (easy to seed? would rows test something real in our SQL?). Those that are
both get a few rows of referee data, seen by legend-engine's replayed SQL and ours alike. The rest are reported as
"unwitnessed", apart from passes, in the harness's own score (never in the test runner's status).

## 3. The date trim in PCT channel A (S118)

The user: "why aren't we running in pure mode that should give the right pure serialization answer?"

What was found: channel A already runs in legend-pure's edition (`Harness.PCT_CASES`'s default door PURE). The gap is
the data, not the mode: a Pure DateTime carries its precision (to the second, or `.500`), a database TIMESTAMP does not.
Where the plan knows the written precision (`ExecutionPlan.Precision.WRITTEN`) nothing is trimmed; the trim applies
where the database computed the date-time. Under research: whether the type-checker can state the exact precision from
the written literals and Pure's rules for each date function, so the plan carries it and the trim is deleted.
