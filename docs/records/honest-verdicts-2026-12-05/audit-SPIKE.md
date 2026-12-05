# Independent audit: the honest-verdicts spike (branch claude/honest-verdicts-spike-f4703r, head 99981ef1)

Read-only. I read the Java diff first, then re-derived the movers from the logs and JUnit XML with my own scripts
(`/tmp/claude-0/s/840299938062/scratchpad/myscripts/`), then read SPIKE.md. No Bazel run. Line numbers are on the
spike branch. "Proven by reading", "my count" (from the logs) or "unverified" marks how each claim is settled.

## Verdict on the headline

**"No tightening found a product defect" is not proven, and is overstated.**
- The counts are right (my count, all match): T1 123, T2 1, T3 75, T4 corpus 50, PCT channel A T4 22, T5 null 28,
  T5 trim 23, T5 decimal 0.
- But the spike's own T1 probe output shows our typed answer carrying an integer in a column we declare String.
  T1 cannot see this, because H2 also returns an integer. The spike's proposed honest T1 would flag it. (M1)
- The 36 object-graph "harness artifacts" were never measured: on that path T1 is blind. (M2)
- "Same failure as pinned" (T4) is unproven for 36 of the 50 corpus rows and for 8 PCT identity pins. (M3)
- Several things called "ruled" have no ruling: 6 accepted-roster categories have no register row, and S118 is a
  program decision. (M4)
- The honest summary: no mover is a product defect, but the switches as built could not have seen several kinds of
  defect, and one candidate is in the logs.

## Re-derived counts (my count)

| Run | Spike | Mine | How |
|---|---|---|---|
| corpus base | 2282 pass / 276 fail | same; 50 accepted (2613-5-2282-276) | `[corpus2] pass=` line |
| T1 | 123 movers | 123 new FAILs, 0 gone; 7 of them were accepted at base (accepted 50 to 43) | FAIL-set diff |
| T2 | 1 mover; 106 unordered counted | 1; 106 unique tests (115 lines) | FAIL diff; `t2count` lines |
| T3 | 75 | 75 | FAIL diff |
| T4 corpus | 50 | 50 `[honest] t4 accepted` lines, 0 status changes | log |
| PCT A T4 | 21 drift + 1 exact | 22 new failures, all pinned ones | JUnit XML diff vs `pcta_base` |
| T5 null / trim / decimal | 28 / 23 / 0 | 28 / 23 / 0 | JUnit XML diff |
| Channel B T2 (0 `[ord]`), T4 (4) | stated | **unverified: no channel B logs are in the record** | none |

## MUST-KNOW

**M1. A candidate product defect is in the spike's own logs: a String column carrying an integer.** (my count + reading)
- I checked every `[honest] t1 mine-classes` probe line (1,099 lines) for our cell's Java class against our declared
  Pure type. Float holds Double (120), Integer holds Long (365), Number holds Double (51), Boolean holds Boolean (39).
  The one mismatch: **a String column holding a Long**, on 5 lines (`corpus_t1` log lines 17, 18, 432, 433, 486).
- Identified in the pinned legend-engine sources:
  - `tree::testJoinIsolationDeeperTwoIsolations_*` and its sibling: `Account.number : String[1]` is mapped to the INT
    column `accountTable.id` (tree.pure:260, :456).
  - `union::sqlQueryMerging::testSQLQueryMergingForInnerJoins2`: `p3 : String[1]` is mapped to `dTable1.pk`
    (testUnionForSQLQueryMerging.pure:172, :252).
  - A third test with `cols=[id:String, amount:Float, ...]` (lines 17-18), not identified.
- legend-engine's own asserts expect integers (tree.pure:221 `[11, 'Alex', ...]`; testUnionForSQLQueryMerging.pure:161
  `2222`). So lite matches legend-engine's answer, but its typed answer contradicts its own declared type.
- This is outside G3 ("typed values matched by type and value"). It is a defect or an unruled difference. T1 missed it
  because both sides are integers; the proposed honest T1 (ours against the declared type) would catch it.

**M2. On the object-graph path T1 measured nothing.** (reading)
- Our graph side is product JSON read by `com.legend.sql.Json.parse` (RefereeVerify.java:1104). It yields only Long,
  BigInteger or BigDecimal (core/.../sql/Json.java:18, :235-254), so it is always `exact`, never `float`.
- Temporal cells on that path are decoded by the GOLDEN's JDBC type (RefereeVerify.java:1136-1145). So the date family
  is copied from H2, not measured.
- The cited evidence ("Quantity:Float row0=Double") is a probe of the TABULAR path, which is a different code path.
- So the 36 graph movers (e.g. testLessThan, testViewAll, testFilterUsingRoundFunction: golden `float:25`, ours
  `exact:25`) are not shown to be right. They are unmeasured, and so is the reverse case (an Integer where Pure
  declares Float). The JSON text cannot carry the type; only the declared property types can.

**M3. "Every accepted failure is the same failure as pinned" is not proven.** (my count + reading)
- **Corpus:** the roster matches by `r.reason().contains(witness)` (MinimalCorpusTest.java:252). In **36 of 50**
  rows, the witness occurs only in the EXPECTED or golden half of the message: the 19 `expected: "select top 20`,
  the 7 h2-decfloat `golden-only [...]`, testExtendDigest_Relational, testHashFunctions,
  testSimpleMappingQueryWithFilterInProject (`Oliver,Fabrice` is the golden's row; ours is `Fabrice,Oliver`), and the
  two testUnionTwoRelationMappings rows (`Anand,null`).
  - Such a witness proves only that the assert failed against its golden. Any other wrong answer of ours would still
    be "accepted".
  - The spike's "0 is a different failure" is a reading by roster category, not a check of our side.
- **PCT channel A:** legend-pure matches by `contains` (PureTestBuilderInterpreted.java:132).
  - 8 pins are `instanceOf ...CO_Person`, `M_Address` or `M_Location`: testFindInstance, testFindUsingVarForFunction,
    testHeadComplex, testFirstComplex, testFilterInstance, and the three testMapRelationship tests.
  - Their full messages show only `<@_id instanceOf X>` on both sides. So neither today's pin nor the proposed
    normalized message can tell "identity lost on the wire" from "the wrong instance returned".

**M4. "Ruled" is used for things nobody ruled.** (reading)
- The T1 "RULED" set and the T4 categories lean on `duckdb-accepted-roster.txt`.
- Six of its categories have **no row** in SEMANTICS_REGISTER.md (grep count 0): `unfiltered-root-projection`,
  `filter-lambda-binds-outer-row`, `h2-literal-coercion`, `empty-string-as-null`, `adjust-strictdate-render`,
  `isDistinct-in-checked-constraint`.
- They cover real value differences:
  - testBusinessDateInjectionFromVarReference...: golden `1`, ours `<null>` (labelled "RULED" in movers.tsv);
  - testDateTimeInclusiveRangeQuery: 2 rows expected, 1 returned;
  - testSimpleMappingQueryWithFilterInProject.
- AGENTS.md: "a divergence that is not a row is a defect; a row the user did not rule is a defect too."
- Only S386 (joinStrings, digest) and S141 (H2 version, DECFLOAT) back their rows.
- **S118** (the T5 trim) is not a user ruling: its "ruled by" field is "the result boundary program; the user may rule
  otherwise" (REG.md:153). It does name ValueBridge's trim, so "covered by S118" is fair; "RULED" is not.
- **S131** is the user's ruling (2026-11-03) and says what the spike says about NO-sort chains.

## SHOULD-KNOW

**S1. T1's switch tests the Java class family, not the type, and over-reaches in two places.** (reading; my count)
- `exact` lumps Integer, Long, BigInteger and BigDecimal (RefereeVerify.java:1386-1393). So an Integer-for-Decimal
  mix-up is invisible.
- The prefix breaks the referee's 2-ULP float tolerance: `cellEquals2Ulp` parses `float:...` and fails
  (RefereeVerify.java:981-990). I found 0 movers caused by it (no float-against-float value pair among the 123).
- The prefix also breaks the graph enum decode, `dec.getOrDefault(cell, cell)` (:601). No graph mover shows it.
- The tabular sample is sound. I checked 9 tabular movers against the engine sources and Pure's declared types:
  - groupBy::testSimple and testGroupByWithUnion: a sum of `Trade.quantity : Float`;
  - round::testFilterUsingRoundFunctionWithScale: `round(Float/3, 2)` is a Float;
  - divide::testDivideFunctionPrecision: `divide` is a Float;
  - testCwValue: `fteFactor : Float[1]` over a DOUBLE column; the engine expects `1.65`;
  - testGroupByPercentile: Number, DOUBLE;
  - testInWithDynaFunction: `active` is a Boolean, and the engine asserts `false`;
  - testMultiLevelIsolatedToSubSelectHasCorrectExtraColumns: Boolean;
  - testP12WaValue: Number, Float values.
  - In each, ours is the right Pure type and H2's DECIMAL, DECFLOAT or text Boolean is H2's.
  - Together with the 5 graph movers I read in the log, that makes 14 samples across both groups. The graph ones are
    undecidable (M2).
- For the 24 "declared Number" movers, `t1final.py` asserts "the column is DOUBLE" without reading the column. I
  confirmed it only for testCwValue.

**S2. The "0 movers" are often "0 because not covered".** (reading)
- **Channel B:** no switch at all. Its T2 and T4 numbers have no logs in the record.
- **T2 (order):** only the referee was switched. The corpus's own row asserts are relaxed at the door, and none of
  these was switched:
  - the rewrites to `assertSameElements` (UpstreamTestBodies.java:103 `rowsOrderFree`, `joinsOrderFree`;
    UpstreamPrints.java:717, :768 for printed lines);
  - the tie rule, `compat/PrintedSides.Ties` (PrintedSides.java:42);
  - the judges' multiset `assertSameElements`.
  - The spike counts none of them. It names only the channel B door count as open.
- **T1 (type):** the host and database judges' comparisons were not switched. Neither were channel A's numeric
  conversions:
  - a BigDecimal under a FLOAT type silently becomes a Float (ValueBridge.java:432). This hides a DECIMAL answer
    where Pure says Float;
  - a Long becomes an Integer whatever is declared (:406);
  - a Double becomes a Float even where Decimal is declared (:439).
- **T5 decimal:** only `engineTDS` was switched (ValueBridge.java ~583-608), not the value path. The spike calls this
  vacuous, which is correct.
- **T3:** "none of the 75 asserts rows" is true **by construction**, not found. The switch fires only when `!other`,
  that is, no non-referee verdict (MinimalCorpus.java:701). Tests where an empty match sits beside a row assert were
  excluded.

**S3. T3's evidence holds, but "none wrong" is weaker than it sounds.** (reading)
- I spot-checked 3 reasons against the engine sources, and all were correct:
  - testReplaceTablePostProcessor: `differentPersonTable` is only created (relationalSetUp.pure:1394);
  - testPushFiltersDown...SimpleObjectFilterEqual: `ID = 100` against ids 1-11;
  - the testQualifier...Deep pair: lowercase `'smith'`.
- In the 27 not-seeded, 7 date-relative and 3 other tests, the referee compares nothing: any SQL of ours that runs
  gives empty, whether right or wrong.
- Only the 38 filter-selects-nothing tests carry a weak witness: a dropped filter would show rows.
- One is luck of order: the testSliceTakeLimitDrop `top 1` with no sort (SPIKE.md calls it
  testLimitFilterInSequence).
- So "no empty hides a wrong answer" cannot be known for 37 tests. They witness only that our SQL ran.

**S4. The proposed honest forms: mostly right, all harness-only, no new hook needed.** (reading, AGENTS.md one-seam
section)
- **T1, compare ours against the declared Pure type: right, and it catches M1.** Limits:
  - It checks our values against OUR typer's type, not Pure's. A wrong declared type in our typer passes.
  - It needs the "type only a column gives" case (Number, Date, Any) settled per column. The referee does not have
    the column's held kind today.
  - It should tell Integer from Decimal.
  - The graph half needs property types at the referee. `TypedSide` is the test runner's plan data
    (test-runner/.../testexecutionplan/TypedSide.java:94). Carry them as compatibility data beside `Appeal.Enums`
    (ReplayReferee.java:719-760), not as a new field of the test plan, or the test runner's product half grows for
    the referee.
  - It needs no hook: it is data plus the harness's comparison.
- **T2, keep as ruled (S131): fine for no-sort chains.**
  - The referee's `ordFallback` is a multiset for a SORTED chain whose keys cannot be mapped
    (RefereeVerify.java:691, :853). It goes beyond S131, which says a sorted side compares in order and leaves only
    ties free.
  - It is used 0 times (my count: no `ordered-keys-unmappable` line), so making it a decline or a failure costs
    nothing.
- **T3, an UNWITNESSED verdict: right.** Keep it in the harness's own score (`MinimalCorpus.Status`, the rosters).
  Putting it in `PureTestRunner.Status` would add a flag to the test runner's product half.
- **T4, the full message with run ids and locations normalized: right for the corpus (fixes M3's 36). Two limits:**
  - On PCT, matching is legend-pure's `contains`, so lite's pct test code must wrap it.
  - The 8 identity pins need a witness by value (the instance's properties). Normalizing `@_` ids makes them
    vacuous.
- **T5, trim as is and null as is:**
  - Null is Pure's meaning. All 28 are a `[0..1]` or `[0..0]` type with lower bound 0 (my count of the messages), and
    no NULL list element was dropped.
  - The trim needs the user's word (M4).

## NOTE

- N1. The T1 run was at 37e8ba36 and the others at earlier commits. The later commits changed only T1-guarded code,
  so baseline behaviour is the same (reading the diff).
- N2. T2's page switch compared an unsorted page in sequence (RefereeVerify.java:1159). The one mover is the switch's
  own over-reach, as the spike says.
- N3. The T1 RULED and SWITCH ARTIFACT classes check out: 7 were accepted at baseline (accepted count 50 to 43), and
  the 3 pass at baseline. The "second decode path" for the 3 was not located; the tabular decode in
  `ReplayReferee.verifyArmed` is the one 44c1e9ec fixed.
- N4. `pageMembership` with a sort is never exercised by this corpus. T1 shows a page case
  (simpleGroupByAggFuncAsLambdaWithTake) where only the type differs.
- N5. The PCT switches were set through `--test_env=JAVA_TOOL_OPTIONS`. That replaces any proxy options; harmless on
  DuckDB, but not reusable for cloud lanes as written.
- N6. `EMPTY_MATCHES` is a static counter read around each test (MinimalCorpus.java:686-694). It is correct only
  while the corpus runs tests one at a time.

## What the user should be told (decisions that need their ruling)

1. **A String property mapped to an integer column.** Lite, like legend-engine, returns the integer, typed as a
   String (e.g. `Account.number`). Should lite cast it to text (Pure's declared type), refuse the mapping when it is
   compiled, or keep the column's value as a recorded difference?
2. **Six accepted-failure categories have no register row.** They cover real value differences (e.g. legend-engine
   answers 1 where lite answers empty). Rule each as a register row, or treat it as a lite defect to fix.
3. **A third corpus verdict, "passed but unwitnessed".** 75 tests pass only because both sides are empty, and 37 of
   them would pass with any SQL that runs. Report them apart from passes? And may the harness add seed data so they
   witness something (a harness change; the tests stay upstream's)?
4. **Accepted failures matched on the whole message.** Today 36 of the 50 accepted corpus failures match a fragment of
   the expected side, so a different wrong answer would still be accepted. Pin the full message with run ids
   normalized? And for the 8 PCT tests that compare object identity, accept a check by value instead?
5. **The date trim in PCT channel A (S118)** was a program decision, posted but never ruled. Keep it?
6. **(Low cost)** Make the referee's sorted-but-keys-unmapped fallback strict. It is used 0 times today.
