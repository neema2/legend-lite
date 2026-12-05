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

## Rulings of 2026-12-05, evening (the user's words: "Yes on the new function", "Yes on the 7", "Yes on fold", "Yes on Sql pins")

Each answers a question put to the user that afternoon, with the recommendation beside it.

1. **"Yes on the new function."** The catalog's count of lite's own natives goes up by one for the String overload
   `meta::legend::lite::castAsDeclared(value:Any[0..1], type:String[1]):String[0..1]`. The normalizer writes it for a
   String target. In lite's and legend-pure's editions it becomes a real cast; legend-engine's edition keeps the wire
   cast (cast where the value is consumed, the raw cell at a projection's root). Built on
   `claude/honest-verdicts-build-f4703r`.
2. **"Yes on the 7."** The seven legend-engine departures (`round3/m4-casesheet.md` on
   `claude/honest-verdicts-spike-f4703r`) become register rows. Lite answers Pure. legend-engine's answer comes from
   its own bug or its test setup: two SQL-generation bugs, one test whose expected rows come from another test's
   seed, three from its test client's result path, and one upstream marks to-fix. They stay accepted failures. Nothing
   imitates them.
3. **"Yes on fold."** On Snowflake a name a store declares bare is case-insensitive, as legend-engine sends it and as
   Snowflake folds it. It is spelled upper case, in D8's exact shape (the user's ruling for Postgres, 2026-10-13: "fold,
   as legend-engine does"): store-declared bare names only; a quoted declaration, an alias, a CTE name and a label keep
   the case they are written in. It is measured on Snowflake's PCT lanes before it lands. ClickHouse has no fold of
   its own, so its case mismatches are recorded as that lane's gap.
4. **"Yes on Sql pins."** The five lean-SQL families that grow because an answer is now correct are re-pinned up, on
   DuckDB and H2 (10 rows): aggregationAware objectGroupBy (the missing date window), tdsContains (the test's own
   `toOne()` now checked), resultSourcing, mapping::union and projection::functionvariables (two empty sides now equal,
   the ruled rule). On `claude/product-fixes-f4703r`.
