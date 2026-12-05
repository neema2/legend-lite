# The relational corpus on DuckDB: where the run differs from the product (2026-12-05)

**Method.** An independent read of the corpus's path, read-only, at 648c4341, with the DuckDB lane's own log as the
lead. Two of its claims were checked against the code: `RefereeVerify.norm`, and the empty-against-empty count in
`ReplayReferee`. Strict rule: anything that is not one of AGENTS.md's ruled seams is a DEVIATION.

**Counts.**

| Mark | Sites |
|---|---|
| Ruled seam | 7 |
| The product's own test runner, not a deviation | 2 |
| DEVIATION | 33, one of them the system-metamodel preload the user ruled stays as it is |

**Path abbreviations:**
- `MC`: `spec/src/test/java/com/legend/rcorpus/MinimalCorpus.java`;
- `MCT`: `MinimalCorpusTest.java`;
- `RV` and `RR`: `spec/src/test/java/com/legend/harness/RefereeVerify.java` and `ReplayReferee.java`;
- `PTR`: `test-runner/src/main/java/com/legend/test/PureTestRunner.java`;
- `compat/`: `compatibility/test-harness/src/main/java/com/legend/compat/`.

## The five most likely to hide a product defect

1. **The referee's `norm` drops the type** (`RV:1333-1360`). Every number becomes a stripped plain decimal (`3` =
   `3.0` = `3.00D`), dates are canonicalised, and Booleans and enums become strings. A wrong type or number family
   would still MATCH, against the strict-equality rule. Nothing counts these cases.
2. **The oracle is legend-engine's golden SQL run on H2 2.1.214, not Pure** (`compat/SqlTextRuns.java:42-63`).
   - verify8: 1,596 MATCH, 13 DIVERGED, 28 DECLINED.
   - 255 passes have no other witness (DIFFERENTIAL-only). Where lite and H2 share a quirk (null ordering under
     `MODE=LEGACY`, DECFLOAT arithmetic, implicit casts), an answer that is not Pure's passes.
3. **Order is ignored.** The rows of a chain with no sort are compared as a multiset in 1,342 tests (`RV:683, 836`),
   and a page passes by membership 45 times (`RV:1115-1130`). A dropped `ORDER BY` or a misplaced limit cannot fail.
4. **75 tests pass on empty against empty alone** (114 have such a match; `RR:452-458`, `MC:686-698`). A wrong filter
   or join that returns nothing passes when the golden's replay is empty too. The H2 mirror seeding (89,000 statements
   over 276 tests) makes that easier to hit by accident.
5. **The accepted roster matches failure text by substring** (`MCT:245-254`, 50 tests). A different defect whose
   message holds the same words stays ACCEPTED.

A close sixth is three deviations together: one undeclared connection for every database (`MC:309-316`), every shared
fixture run before every package (`MC:320-341`), and H2 SQL translated by regular expressions (`compat/HarnessText`,
`RawSqlBoundary`). A mapping that reads the wrong table can still find data.

## Every site

### A. Which tests run
1. **`PureTests.java:55, 84-87`:** `ToFix` and `ExcludeAlloy` tests are dropped (census excluded=148), as upstream's
   runner does. DEVIATION.
2. **`MC:133, 230-235`:** `lineage/scanRelations/scanRelations.pure` is skipped by name. DEVIATION.
3. **`MC:262-279, 376-381`:** a library or shape file that does not parse is dropped (`simpleObject.pure`). DEVIATION.
4. **`MC:302, 388-420`:** from the shape files only classes and enums enter the model; their functions are thrown
   away. DEVIATION.
5. **`MC:238`:** a file whose text duplicates one already loaded is skipped. DEVIATION (minor).
6. **`PTR:420-425`:** a body with no reachable assert is SKIPPED (5 tests). DEVIATION.
7. **`PureTests`:** no `AfterPackage` handling, so the one upstream teardown never runs. DEVIATION.
8. **`MCT:421, 438-440`:** the fail and skipped rosters are pinned as exact sets, so the lane is green with 276 known
   failures. DEVIATION (gate policy).

### B. The model, setups and data
9. **`MC:266, 284`:** the corpus is parsed at `GrammarLevel.LEGEND_PLATFORM`, not the `LEGEND_ENGINE` grammar the
   user's door reads. DEVIATION.
10. **`MC:309-316`:** a runtime overlay binds every `Database` to one in-memory connection of the lane (`rcorpus::Conn`),
    not the connection the test declares. DEVIATION.
11. **`MC:320-341, 411-415`, `PTR:197-207`:** every zero-argument function with effects in the four shared setup files
    runs before every package, even packages that never call it. DEVIATION.
12. **`PTR:241-262`:** setups run once per package session, and state carries from test to test within a package.
    Close to `BeforePackage`. DEVIATION (light).
13. **`MC:346`:** the system catalog is preloaded once. DEVIATION, ruled by the user to stay as designed.
14. **`compat/HarnessDoor.java:291-295`, `EnginePlanTexts.java:30-41`:** seed SQL in legend-engine's text comes
    through an `UpstreamPlans` hook in the planner's options (ruled as item 35, but a planner hook outside the seam
    table). DEVIATION.
15. **`compat/HarnessText.java:63-80`, `compat/RawSqlBoundary.java:110-141`:** H2 setup and `executeInDb` SQL is
    rewritten with regular expressions for DuckDB:
    - column names quoted, `FLOAT` turned into `DOUBLE`;
    - `IF NOT EXISTS` added to `CREATE SCHEMA`, the `DROP SCHEMA` word order changed;
    - an alias added to `count(*)`, H2's version function replaced by a literal.

    The product refuses raw text. DEVIATION.
16. **`compat/CompatEdge.java:34-147`:** the referee's ledger (`EffectTexts`, `RefereeLoad`) is planned into the test
    plan through an `Edge` hook in the test planner. DEVIATION.
17. **`MC:564-576`, `RR:220-290`:** each session opens a mirror on H2 2.1.214 and replays every statement that is not
    a query there (mirror_seed: 89,000 statements). DEVIATION.
18. **`MC:620-650`, `RR:104-152`:** a body with effects runs inside a transaction on the product's own session
    (autocommit off) and is rolled back if it fails. DEVIATION.
19. **`PTR:312-314`:** a body that loads inline CSV gets a private session. The test runner's own behaviour, a product
    feature: not a deviation.

### C. The door and the body
20. **`compat/HarnessDoor.java:63-66`, `Harness.java:39-41`:** `EngineProjectAudience::read`, `UpstreamPrints.marked`,
    `UpstreamDdlTexts.answered`. RULED SEAM (the door's input).
21. **`compat/SqlTextAtTheDoor.java:127-180`:** SQL-text asserts are recognised and replaced by row nodes. RULED SEAM
    (the door's input).
22. **`compat/SqlTextAtTheDoor.java:155-163`:** an unclaimed dual golden becomes `assertEquals(upgraded, actual)`,
    which picks one of the two goldens. RULED SEAM (the door's input).
23. **`TestPlanner.java:140-160`:** bodies are routed to the system store. The test runner, not a deviation. Note that
    the log's "body-router moved" (2,466) counts every body planned whole, not bodies moved.
24. **`compat/HarnessDoor.java` (`judge`, `judges`):** the host judge alone (tenet 5). RULED SEAM (the harness's door
    table).
25. **`core/.../edge/PureText.java:122-139`:** legend-engine's H2 settings (`MODE=LEGACY`,
    `DEFAULT_NULL_ORDERING=HIGH`) and its test connection JSON. Connection data, ruled. The corpus sets no
    `PlanOption`.

### D. How asserts are judged
26. **`compat/Appeals.java:49-56`, `AppealRun`:** the SQL-text assert is judged at its verdict. RULED SEAM
    (`EdgeHearing`).
27. **`compat/Appeals.printed`, `PrintedSides`:** RULED SEAM (the presenter and the print rule).
28. **`compat/SqlTextRuns.java:42-63`:** the oracle is H2's run of legend-engine's SQL. DEVIATION.
29. **`RV:683, 836` (`unordered-chain`):** the rows of a chain with no sort are compared as a multiset in 1,342 tests.
    DEVIATION.
30. **`RV:~1000-1015`:** an ordered query whose sort keys cannot be mapped is compared in sequence (8 tests).
    DEVIATION.
31. **`RV:877-930` (`float-2ulp`):** leftover rows are paired within 2 ULP in 17 tests (ceiling 23). DEVIATION.
32. **`RV:1385-1398` (`micro-floor`):** timestamps are floored to the microsecond in 7 tests. DEVIATION.
33. **`RV:1333-1360` (`norm`):** the type is lost before comparing. DEVIATION.
34. **`RV:426-435, 548-557`:** golden columns `pk_N`, `u_type` and `k_*` are dropped, and `businessDate` and
    `processingDate` are removed from our side. DEVIATION.
35. **`RV:560-571` (`golden-stitch-keys-dropped`):** columns only the golden has are dropped, in 8 tests. DEVIATION.
36. **`RV:640-700` (`golden-fanout-collapsed`):** duplicate golden rows are collapsed, in 1 test. DEVIATION.
37. **`RV:1115-1130` (`page-membership`):** a page passes by membership and size, 45 firings. DEVIATION.
38. **`RV:361, 380-400`:** a page with no typed result, and a projected datediff-to-now, are declined. A decline now
    fails the test. DEVIATION.
39. **`RR:452-458`, `MC:686-698`:** an empty replay against an empty answer is a MATCH: 114 tests, 75 with no other
    verdict. DEVIATION.
40. **`compat/SqlTextAtTheDoor.java:1088-1105`:** foreign-dialect (21), rows-underivable (7) and oracle-declined (33)
    asserts fail. They fail, so they are neutral. DEVIATION.

### E. The accepted roster and the ceilings
41. **`MCT:245-254`:** a failure whose message contains a roster entry's substring becomes ACCEPTED: 50 tests. The
    largest buckets are test-data-generator-fetch-text (19), h2-decfloat-divide (7) and alloy-shell-body-class (7).
    DEVIATION.
42. **`MCT:773-817`:** ceilings for text-decided verdicts and leniencies, on the reference lanes only. DEVIATION
    (gate).
