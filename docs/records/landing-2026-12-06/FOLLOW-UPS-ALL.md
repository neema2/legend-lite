# Every follow-up from step 1, 2A and 2B, in one ranked list (2026-12-06)

The user asked for this list on 2026-12-06: "Do we have a full consolidated list of all follow-ups from 1,2a,2b across everything ranked? Do we have a plan for every important follow up". The orchestrator keeps it. It gathers:
- `FOLLOW-UPS-STEP1.md`, `FOLLOW-UPS-2A.md` and `FOLLOW-UPS-2B.md` in this folder;
- 2A's BUILD.md follow-ups 1-19 (`docs/records/build-piece2a-2026-12-05/BUILD.md` on main);
- 2B's final audit (`docs/records/build-setup-sql-2026-12-05/audit-FINAL.md`).

Each item carries its source in brackets. Those files keep the detail. This page is the order of work.

An item leaves only by being done or by the user's word. Nothing here starts before the landing queue is through (the freeze of 2026-12-06), except what is marked "in the queue".

**The ranking:**
- **Tier 1:** can give a wrong answer or a wrong verdict silently.
- **Tier 2:** loud but real: an error or a refusal where an answer is owed, a red or unpinned lane, a gap in a written rule.
- **Tier 3:** over-refusals no test hits, SQL size, tidying, records.

**Plan:**
- **YES:** a written plan exists (where it is named).
- **NO:** named only, not yet planned. The orchestrator is drafting plans for every tier 1 and tier 2 item marked NO; they are written into this page as they come in.

## Tier 1: can give a wrong answer or verdict silently (5)

| # | What | Source | Plan |
|---|---|---|---|
| 1 | **Metamodel objects are compared without their owner** (pre-existing on main). Two set implementations with one id in unrelated mappings, or two tables of one name in two schemas, compare equal; Pure says they differ. | step 1 #3, #15 | YES: the graph plan's class fix together with the documents' owner, one PR, with its register row. The narrow fix is saved (`followups/system-documents-81b80ea3.md` in the orchestrator's scratchpad). |
| 2 | **legend-engine's edition on MariaDB and MySQL:** an assert's comparison moved into the store's filter uses the database's case-insensitive collation, so `'a'` against `'A'` passes. | 2A #17 | NO |
| 3 | **Order-dependent reads other than by place**, such as `joinStrings` or `makeString` over unsorted rows. They are neither refused nor made order-free, so the verdict follows the database's order. `ScanOrder` steadied it until 2A deleted it. No test moved. | 2A #7 | NO |
| 4 | **Holes in the order rule.** Each lets a read by place pass on whatever order the database gives; none is measured in the corpus. | 2A #8, #9, #10, #12, #14, #19, #4 | NO (one plan: one walk for the refusal and the rewrite) |
| | - the refusal and the door's rewrite share a predicate, not one walk; | | |
| | - a let inside a lambda is not followed; | | |
| | - a navigation from a picked object is left to the judge's road; | | |
| | - `assertedOne` misses a re-binding or an effect between the size assert and the read; | | |
| | - a helper with no arguments reads as ordered; | | |
| | - `readsActivities` matches the property by name. | | |
| 5 | **The product's temporary table on H2** is written `Create Temporary Table`, which H2 makes GLOBAL, so it is visible to other sessions. That can be a wrong answer under concurrency. Predates 2B. | 2B §3 | NO |

## Tier 2: loud but real (15)

| # | What | Source | Plan |
|---|---|---|---|
| 6 | **H2: an object keyed by a date-time inside a Pair raises a DataError** in the product's places. Since 2A it does so in the host judge's assert too. | 2A #15 | NO |
| 7 | **The door's exact forms:** a `first()` or `head()` of empty rows, under a condition true of an empty value, fails after the rewrite. None in the corpus. | 2A #16 | NO |
| 8 | **SQLite: exec binds a date-time parameter as `java.time`.** sqlite-jdbc stores it as `2024-01-02T10:00`, which the ISO check now refuses. | 2B §3 | partial: the binding writes the product's text |
| 9 | **legend-engine's edition refuses a date-time literal or parameter of 7 to 9 digits:** 5 Postgres corpus tests, the same on main, and raw setup text likewise. To be checked against the date-precision branch (S479, S480). | 2B §3 | NO |
| 10 | **Lite refuses a read by place of raw SQL rows; the upstream editions run it as upstream does** (RULINGS item 22). S131 (ii) is reworded, and the unquoted mixed-case column of the door's rewrite is fixed with it. | 2A landing #1, #2 | YES: about half a day (`FOLLOW-UPS-2A.md`) |
| 11 | **`TestDoor` chooses how to write a body by `instanceof` on the judge each door picks.** That is a decision by who is asking outside the four seams, and `OneSeamLedgerTest` does not count it. | 2A #5 | NO (belongs with piece 5's guard) |
| 12 | **Nine lanes match PCT failures by a fragment of the message** (`NotPinnedYet`). | step 1 #1 | YES: capture the whole messages from the kept logs when all databases run |
| 13 | **BigQuery, channel B:** 3 `coalesce*_AllEmpty` tests fail with no ledger rows. 2A fixed the other 16 of 19. | step 1 #10, 2A lanes | NO |
| 14 | **MariaDB, channel B:** the row order is unstable, so which tests fail changes from run to run. | step 1 #11 | NO |
| 15 | **`//spec:update_reference_lane_test`:** the committed golden is stale. | step 1 #12 | YES: regenerate it |
| 16 | **`//spec:corpus_warehouse_verdict`:** 41 LOST rows, the same on main. | step 1 #13 | NO |
| 17 | **Postgres: two `debugPrint` tests overflow,** on main too. | 2B §3 | NO |
| 18 | **Referee data for the 75 unwitnessed tests a lane.** | step 1 #2 | YES: rule 3, built, **in the queue** |
| 19 | **Outside a store query, `EditionRules.puresOwn` turns a generic `typeAsDeclared` into the String overload** while the node keeps its numeric type. Only a test and a comment hold it. | step 1 #7a | NO |
| 20 | **`WholeFailures`' stale-pin check works per suite,** so it misses a pin whose test moved to another suite. | step 1 #7c | NO |

## Tier 3: over-refusals no test hits, size, tidying, records (15)

| # | What | Source | Plan |
|---|---|---|---|
| 21 | Delete `PlanStyle` whole: settings to the connection, the object reference's connection to the presenter. | 2B §1 (the user asked) | YES: the shape is written; a spike first |
| 22 | Trim the setup text's explicit `NULL` column writes, bringing the re-pinned lean growth back under main. | 2B §4 (RULINGS 26) | YES: small |
| 23 | The marked-tables form: a refused statement marks only the tables it writes. Lite's and legend-pure's raw setup text only. | 2B §3 | NO |
| 24 | `ForeignSql`'s drop forgets `T2`'s declaration when `T` is dropped. Over-refusal. | 2B final audit | NO |
| 25 | `SetupTextReader.dateTimeAhead` refuses `TIMESTAMP(09)`. | 2B final audit | NO |
| 26 | Snowflake's fold upper-cases hostile names declared bare (`a"b`, `first name`) in a golden. | 2B §3 | NO |
| 27 | The fraction digits are counted in three places (`ForeignSql`, `SetupTextReader`, `RowLoad`). | 2B §3 | NO |
| 28 | Widen the documents canon to a user's keyless graph sides. Main declines these today; measure first. | step 1 #4 | NO |
| 29 | Door parity shows an edition's meaning difference as UNEXPLAINED (16 bodies). | step 1 #5 | NO |
| 30 | `TypedCast`'s equality includes its function, so a merge of `cast` with `to` may stop. That costs SQL size, not answers. | step 1 #7b | NO |
| 31 | `OrderView` does not see a sort inside `executionPlan(...)`. Weaker, not wrong. | 2A #18 | NO |
| 32 | The door's exact forms group written values by `valueKey`; to measure. | 2A #11 | NO |
| 33 | 2A's tidying: dead code, stale text, unit tests of the order rule's parts, one lean figure explained against an intermediate head. | 2A #1, #2, #3, #6 | NO |
| 34 | S484's and DIFFERENCES entry 40's wording. | step 1 #14 | NO |
| 35 | Parked until a defect appears: the object graph's type check, the transcript replay, a strength label per verdict, the tie order's fallback (0 cases). | step 1 #6, #8 | parked |

## Waiting on the user's word (4)

| # | Question | Source |
|---|---|---|
| D1 | Does lite create a store's `TIMESTAMP_NS` at microseconds on Postgres, MariaDB and MySQL, refusing only the values that need more? | 2B §3 |
| D2 | Raw SQL as a product feature. The orchestrator's recommendation is not now, and if ever, as one SQL front end. | 2B §2 |
| D3 | SQLite's ISO CHECK refuses date-only and no-seconds cells. That was the orchestrator's ruling, not the user's. | 2B final audit |
| D4 | 2A's option (c): a pick from a navigation of an object held to one row. | 2A #9 |

## Closed

- **Step 1 #9:** closed by the fold (S4).
- **2A #13:** a record correction, made.
