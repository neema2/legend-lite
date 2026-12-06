# Step 1 (honest verdicts, PR #151): the follow-ups, in one list

Kept by the orchestrator, 2026-12-06. Step 1's own record (`docs/records/honest-verdicts-2026-12-05/BUILD.md` on the PR branch) holds each item with its detail. This page gathers them in one place, and adds what today's lanes found on main. An item leaves only when it is done or by the user's word.

## Step 1's own follow-ups

1. **Whole-message pins for the 9 lanes on `NotPinnedYet`.** PCT failures there are still matched by a fragment of their message. Each lane's session has kept its test.logs. Its pins are captured when all databases run, and the lane then leaves the list.
2. **Referee data for the unwitnessed tests** (75 a lane). This is rule 3, built and queued after the product fixes. Seeding inside the test body was parked, because no test body may end with a write after its last assert, so the rows leaked into later tests. It needs either a test-runner cleanup step or seeds in each package's setup.
3. **The graph plan's class fix, with the metamodel's identity, as one PR.**
   - The class fix (9579db6a) was taken out of PR #151: it turned the metamodel sides' database judge into a decline.
   - It lands together with two changes. SetImplementation's document gains its owner mapping, and Table's its schema and database. Then the database judge reads graph sides of keyless metamodel objects by their documents, through a typed marker.
   - The narrow fix built and set aside is saved in the orchestrator's scratchpad, `followups/system-documents-81b80ea3.md`.
   - Today both judges compare these documents without the owner. So two set implementations with one id in unrelated mappings, or two tables of one name in two schemas, compare equal where Pure says they differ. That is a pre-existing difference of the host's; it becomes a register row in that PR.
4. **Widen the documents canon to a user's keyless graph sides**, as the host compares them. Measure the moves first, because main declines these today.
5. **Teach door parity that an edition's meaning difference is expected.** The 16 bodies of ruling 1's split are re-pinned as UNEXPLAINED (ruling 21), which is not what they are.
6. **The object graph's type check**, kept off. Part 1 measured it: 0 movers once the core's graph plan fix landed, and keeping it costs three pins. Revisit if a graph-typed defect appears. With the class fix taken out, it would see the three `map` tests' Firm-typed sides again.
7. **The final audit's notes:**
   - (a) Outside a store query, `EditionRules.puresOwn` turns a generic typeAsDeclared into the String overload while the node keeps its numeric type. Only a test and a comment hold it.
   - (b) TypedCast's record equality now includes its function, so a structural merge of `cast` with `to` may stop merging.
   - (c) WholeFailures' stale-pin check works per suite. It misses a pin naming a test that moved to another suite.
8. **Older audit notes still open:**
   - the transcript replay (1c);
   - a strength label on each verdict (1f);
   - a tie order the sorted chain's fallback can refuse when the keys cannot be mapped (0 cases measured).
9. **Lite's and legend-pure's editions vs Pure on a join path's String read.** Closed by the fold (S4): lite and legend-pure now cast to the text, as Pure does.

## Found on main by today's lanes (not step 1's; each fails the same on main 837c14a5)

10. **BigQuery, PCT channel B:** 19 tests (dates, parseDate, coalesce of empties) fail with "UNION ALL has incompatible types: INT64, STRING" and have no ledger rows. They are red since 2026-12-04 at least.
11. **MariaDB, PCT channel B:** the row order on that path is unstable. Which tests fail changes from run to run, and all 50 distinct failures are the same elements in another order.
12. **`//spec:update_reference_lane_test`:** the committed reference-lane golden (`core_relational.txt`) is stale against the generated file.
13. **`//spec:corpus_warehouse_verdict`:** the warehouse roster has 41 LOST rows (graphFetch XStore, aggregationAware testRewrite, resultSourcing, four others).

## From the audit of the CI fix batch (71331562..bf5ef0d5, 2026-12-06; verdict LAND, no MUST-FIX)

14. **S484 and DIFFERENCES entry 40's wording.** `CastChecker.declaredText` refuses any column kind that has no cast to
    text, not only a binary one; binary is the only such kind today. Say "a kind with no cast to text, such as binary".
    Entry 40's title says "number column" while its body also covers BIT and binary.
15. **The register row for the metamodel documents' missing owner** (BUILD.md's note): to be written with item 3's PR,
    when the class fix lands.

The audit (an independent subagent, read-only, given the diff and the rulings): the edge goldens are message-only (5
rows, every one FAIL before and after); the pin moved is ValueBridge's alone, 417 -> 425, dated, quoting the user;
db60bb8d restores main's answer class and keeps the multiplicity half; the deleted test asserted only the class half;
what it reopens (a `map` to another class declares the extent's class) is main's, recorded as item 3; no hook, flag,
call site or fallback added.
