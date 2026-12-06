# Test and product: lite's own tests judged by both judges (2026-12-06)

**What this is.** An assert in a test can be judged two ways:
- the **host judge** compares the values in Java;
- the **database judge** plans the assert as SQL and lets the database decide, the way the product computes.

Tenet 5 of the six: in the product, both judges run and must agree; compatibility uses the host judge alone. Today
lite's own tests default to the host judge alone (three defaults in code), so most of them never test the product's
own comparison.

**What was measured.** The worker flipped the three product defaults to both judges, kept compatibility on the host
judge, and ran every lane that uses a default. That took four rounds on `claude/spike-test-product-f4703r` (round 4:
2aeac19e). Each round had an independent audit; the last is `AUDIT-ROUND4.md` here.

## What moves

- **3 of the 183 test bodies that follow a default:**
  - `RelationCellsSortTest`'s two tests on H2 become a refusal by name. Lite's H2 dialect does not write a list filter
    yet, so the database judge cannot plan them. Today they pass on the host judge alone.
  - One DuckDB test that already fails changes the kind of failure. The test that checks it still passes.
- The other 180 do not move. 142 of the 183 were already run under both judges by CI's judge-matrix lanes.
- PCT moves nothing: its lite door already names both judges.
- Lite's channel B on SQLite, H2 and Postgres was measured for the first time, under both judges:
  - SQLite 1,177 pass;
  - H2 406 pass on the relation suite;
  - Postgres 1,155 pass.

## Product defects it found (now follow-ups 5c3-5c5)

- **SQLite:** an integer past 64 bits in a comparison silently loses precision (`testLargePlus`, `testLargeTimes`). The
  database judge passes them only by rounding.
- **Postgres:** lite writes SQL Postgres refuses: `min(jsonb)` in comparing two instances (4 tests), and a `UNION` of
  text with an array in `instanceOf` (2). A product query can probably reach both; not yet reproduced.
- **Lite's H2 dialect** writes no list filter or list get (7 refusals).
- **Postgres:** 13 refusals by name.
- The judges' agreement compares a database error's text exactly, so Postgres's `Position:` offset makes 5 bodies
  disagree when both judges raise the same error. That is the test runner's comparison, not a meaning; it gets fixed.

## Two questions, each with a recommendation

**1. Flip lite's own tests to both judges, with the two H2 tests becoming refusals by name until lite's H2 dialect
writes a list filter?**
- Answering them with the host judge alone would be a fallback, which invariant 4 forbids.
- **Recommend:** yes. The H2 list filter goes on the follow-ups list.

**2. Add lite's channel B on SQLite, H2 and Postgres to CI?**
- Each needs its own list of known failures (above).
- **Recommend:** yes, each with a ledger of its known failures, added once the flip lands.

## Done without asking, as the rules already decide

- Compatibility names the host judge in exactly one more place (`EdgeProgram.java:53`).
- The public three-argument constructor takes both judges; `recording()` (compatibility) names the host judge.
- The lite-door test sites pinned to the host judge for no measured reason lose the pin.
- The harness reads its door through `HarnessDoor` alone (the spike read it a second time, breaking the one-seam rule).

"Yes to both" is enough.

## The user's rulings (2026-12-06, about 15:45Z), verbatim

- **1 (flip lite's own tests to both judges):** "Flip / CI - okay", after "Flip lite to both judges for corpus test? I
  thought we already do a host judge and database judge in the BOTH lane that's not the case?" (answered: lite's own
  183 bodies, not the corpus; the judge matrix lane `//core:core_tests_judges` already covers 142 and is deleted once
  the default is both judges).
- **2 (channel B in CI):** "Channel B okay but we have to be careful not to overload CI in general - GitHub only allows
  50 tests at a time and we already over": H2 and Postgres only (SQLite parked), each with its ledger of known
  failures, as targets inside existing CI jobs, never a new job.
