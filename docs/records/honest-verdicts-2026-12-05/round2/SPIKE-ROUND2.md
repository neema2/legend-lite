# The honest-verdicts spike, round 2 (2026-12-05)

This round answers the audit (`audit-SPIKE.md` on `claude/c07-wip-z7trsb`, 3707e337). It is a measurement only, on the
scratch branch `claude/honest-verdicts-spike-f4703r`:
- the switches: c21c4fea;
- the research: 5af6ca55.

With every switch off, the corpus at c21c4fea is unchanged: 2282 pass / 276 fail, through the real build action.

## The numbers

| Item | Lane | Result |
|---|---|---|
| Honest T1, tabular (ours against OUR declared type) | corpus | **5 movers, all M1** (a String column holding a Long). 0 Integer/Decimal mix-ups. |
| Honest T1, graph path (declared property types beside `Appeal.Enums`) | corpus | **0 movers** (the 36 are now measured). Types were carried for every graph side but 2 that have no root class. |
| Open types, settled per column | corpus | Number columns (56) all hold Double; Date columns hold one kind each (25 DateWithSubsecond, 17 StrictDate). |
| T1 grid check (`TdsCompare`) | channel B | **0** cells off their declared type |
| T5 numeric (ValueBridge :406, :432, :439) | channel A | **0** conversions across a declared type, so none crossed a type |
| T2: door rewrites | corpus | rowsOrderFree in 254 tests, joinsOrderFree 60, UpstreamPrints (:717/:768) 148, Ties 1 test (testConcatenateWithJoin) |
| T2: passes that hold only as a multiset | corpus | **297 tests**: 39 rewritten by the door, 258 where upstream wrote `assertSameElements` itself (sample 8/8 confirmed in source) |
| T2 counters | channel B | 7 door rewrites; **0** passes only as a multiset; 0 `[ord]` |
| M3: our side of the golden-half witnesses | corpus | 39 rows. **39/39 are the failure their category names.** |
| M3: PCT identity pins by value | channel B | **8/8 pass**: channel B compares instances by their properties (`Equality.java:150-153`) |
| M4: six unregistered categories | corpus | 7 tests. **7/7 legend-engine departs from Pure; 0 lite defects.** None has a register row. |

## M1: a String column holding an integer (the one real type hole)

Five corpus tests have a String property mapped to an INT column; the probe lists all 1,099 columns and found no
other kind of mismatch:
- `contractmoneyscenario::test1` and `test2`: `Contract.id`;
- the two `tree::testJoinIsolationDeeper*`: `Account.number`;
- `union::sqlQueryMerging::testSQLQueryMergingForInnerJoins2`: `A.p3`.

The evidence, with file and line, is in `m1.md`.
- **Lite casts, then strips the cast.** The normalizer wraps the column in a cast to the declared type
  (`DeclaredCoercions.java:163-167`). The lowering then strips that cast at a projected cell on purpose, to return
  legend-engine's integers (`CastPolicy.cellRootUnwrapWire`, `Lowerer.java:2440`).
- **The plan disagrees with itself.** It says the column is a `String`, but exec decodes by the SQL type, so the cell is
  a Long.
- **The real writers** (run through jshell, `scripts/m1.jsh`): CSV gives `11`, the same text a String gives. JSON gives
  `11`, a bare number, where a String gives `"11"`. So the JSON answer contradicts its own declared type.
- **legend-engine's asserts expect the integer:** `tree.pure:203-224` (`[11, ...]`) and `testUnionForSQLQueryMerging.pure:161`
  (`2222`). The contract tests assert SQL text only.
- **Pure's declared type is String.**
- **A cast at the mapping would move about 5 verdicts:**
  - 3 value asserts (the two tree tests and InnerJoins2) would compare `'11'` with `11`, which strict equality never
    holds;
  - the referee would likely flip the 2 contract tests;
  - `validateComplexValidation3`, whose CSV prints `12` either way, would not change.

  A cast is the user's ruling to make, not a free fix.

## M4: the six categories (`m4.tsv`)

In all 7 tests lite gives Pure's answer, read from the sources:
- unfiltered-root-projection, testBusinessDateInjection...: golden `1`, ours `null`. `thru_z` is exclusive, so order 1
  has no product on that date.
- h2-literal-coercion, testDateTimeInclusiveRangeQuery: 2 rows against our 1. `.123 <= .123456789` is false under
  legend-pure's compare. The roster's explanation does not fit H2 2.1, so how H2 produces 2 rows is open.
- filter-lambda-binds-outer-row: upstream binds the outer row.
- empty-string-as-null (2 tests): legend-engine turns `''` into null through a CSV round-trip
  (`execution_relational_execute.pure:55-79`), which loses data.
- adjust-strictdate-render: Pure's `adjust` keeps the granularity of its input, so the answer stays a StrictDate.
- isDistinct-in-checked-constraint: upstream marks its own answer to-fix (`:1336`).

The businessdate and inclusive-range answers were measured against the legend-pure 5.99 interpreter on 2026-09-12, and
the user then said "keep Pure" (GATES.md:576), but no register row was written. The others are read from the sources
only.

## M3: what the accepted failures witness (`m3corpus.tsv`)

The 39 rows whose stored witness matches only the golden's half show our side as follows:
- TDG fetch text: lite's own `WITH tdg_0` SQL (S193), 19 rows;
- decfloat: our 17-digit doubles, equal to the golden's 12-digit DECFLOAT where it stops, 9 rows;
- digest: our MD5s of lite's join, 2 rows;
- literal-collection: lite's list text, 2 rows;
- the six M4 rows above;
- refusals: 10 rows (alloy 7, reload 2, engine texts 1), where the message is our own.

None is a different failure. The weakness stands as the audit says: a fragment of the golden's half would accept any
other wrong answer, so a pin of our side is still needed.

## Notes

- **How T2 is attributed.** A counter prints while its test runs, before that test's `body-router moved` line; the
  per-test sheet is `t2s_by_test.tsv`. The door counters count calls, not distinct asserts.
- **Graph types are scratch data, not plan data.** `com.legend.compat.HonestScratch` is a static map by root class,
  filled at `SqlTextAtTheDoor` beside `Appeal.Enums`. The test plan is unchanged.
- **Honest T1 keeps the golden compare loose.** It runs without `honest.t1`, so the 2-ULP rule is intact. On the
  graph path, a Float must be a fraction token; a Decimal can be told from a whole number only by its token.
- **Channel B's logs are kept this time:** `logs/chb_r2/`. The channel A numeric run is in `logs/pcta_r2_numeric/`.
- **Re-run:** `scripts/round2.sh`, after the builds it lists.
