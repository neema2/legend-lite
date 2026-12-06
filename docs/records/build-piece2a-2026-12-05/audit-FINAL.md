# Piece 2A: the final audit of the whole diff (main e7270625..457bec22, 2026-12-06)

The auditor was an independent subagent at the highest effort, read-only, with no Bazel. It was given the diff, AGENTS.md and the user's rulings, never the author's conclusions. Its verdict was **LAND AFTER FIXES**, and it found nothing in the code that makes an answer wrong on the lanes measured (DuckDB and H2).

## MUST-FIX

1. **S131 misstates the build and the ruling.**
   - "Refused today: two corpus tests (`mapping::tree::testJoinIsolationDeeper_*`)" is stale: both pass since 8f9f2f90.
   - The amendment lists exemptions that ruling 5 does not contain: activities, a raw SQL text's rows, the generator's texts, a plan's envelope, and a list a function computes.
   - The raw-grid exemption contradicts the ruling's letter: `executeInDb(...)` rows with no ORDER BY are unsorted rows read by position.
   - The ruling's "measured first ... goes to the user" was skipped for these exemptions. They were added on the orchestrator's word so that `TaggedListProgramTest` and `PlanHandleAtACompatibilityDoorTest` keep main's inputs.
   - **Disposition.**
     - The stale sentence is deleted.
     - The list is split into (i) values whose order the program defines (the orchestrator's reading, for the user's confirmation) and (ii) a raw SQL text's rows, which go to the user now. A lane session is measuring which tests the raw-grid exemption carries.
     - Both are in a held commit with the Postgres ledger edits.
2. **No database-lane round was recorded.** The auditor could not see that the lanes were already running on 457bec22.
   - **Disposition:** covered.
     - Back so far: SQLite and MongoDB, Postgres and Trino, and MariaDB, MySQL and ClickHouse. No regression in any.
     - MariaDB's channel B order failures, red on main too, went from 10-50 a run to 3.
     - Channel B Postgres has two ledger mismatches. Four tests go from ERROR to PASS, and `testEmptyChar`'s message changes. The cause was probed: 2A now plans the '\0' side as the product does, and channel A has pinned the same DataError since 2026-10-02. Both are re-pinned in the held commit.
     - The auditor's scenario A (UNION ALL order on MariaDB and Trino) and scenario B (a hash join's order on Postgres) did not appear on those lanes. The cloud lane is still running.

## Notes (non-blocking; added to BUILD.md's follow-ups where new)

- **F2's catch is sound.** A failure cannot become a pass.
- **The door's rewrite stays at the door,** typed through the product's parse door.
- **Places the exact forms are not exact (none found in the corpus):**
  - `valueKey` grouping (follow-up 11);
  - `first()` or `head()` of empty rows under a condition true of an empty value;
  - legend-engine's edition taking the database's equality inside the store filter, so a case-insensitive collation could matter;
  - OrderView not seeing a sort inside `executionPlan(...)`, which makes the read weaker but not wrong.
- **Gaps in the refusal (not regressions):**
  - a helper call with no arguments reads as DEFINED;
  - value helpers are not followed;
  - `readsActivities` matches by name (follow-up 4);
  - `joinStrings` and `makeString` of unsorted rows (follow-up 7). `ScanOrder` stabilised only JOIN-rooted tabular sides.
- **H2 matrix:** 6 places go from refused to DataError (follow-up 15).
- **Other items:** `EdgeOnlyDataTest`'s loosening is dated and has bite tests; `TestDoor.java:208`'s `instanceof HostAsserts` (follow-up 5); dead code (follow-up 1).

## Verified

- **The written road, traced end to end.** No assert is dropped or judged twice (`everyWrittenAssertJudged`).
- **The planner pieces** are equivalent to main's.
- **The order rule's exemptions** were checked, and so were the door's forms, against legend-engine's corpus sources.
- **Every pin that moved** is a dated shrink, except two that each have the user's word: `CoreContractLedgerTest` 253 → 254 (item 16) and the parser floor 3,435 → 3,438.
- **The equality matrix:** no place became wrong.
- **The corpus ledgers:** exactly one verdict change, H2 `testGenerateNecessaryTableColumnsForSingleTable` refused → pass.

## Not verified by the audit

- Test runs and flakiness.
- The server and cloud lanes (covered since by the lane sessions).
- The lean-SQL `query::qualifier` change against main's own count (follow-up 6).
- Whether every rewrite across the whole corpus is exact.
