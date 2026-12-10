# 2026-10-16 — `#Cypher{...}#`: the twentieth landing — `toString` of date-times and times (the eleventh line)

Branch `claude/keen-noether-v5mis0`, after the temporal remainder's second leg; the record is the study's §12.22
(`docs/CYPHER_STUDY_2026_10_15.md`). The translator only.

1. **What lands.** `toString` of a local date-time, a zoned date-time (spelled offset), a local time and a zoned
   time in Neo4j's spelling, every field the database's and zero-padded by text arithmetic, the fraction trimmed;
   the text of a nanosecond value marked as one so its re-parse reads the digits past the microsecond. Refused by
   name: a named zone, a year outside 0..9999.
2. **The ledger.** DuckDB: 4,183 cases; PASS 2,385 (from 2,377); FAIL 0; BUG 0; ERROR 0; REFUSED 722;
   BOTH_ERROR 708; SKIP 368. Postgres: PASS 2,035 (from 2,029); FAIL 0; BUG 0; ERROR 0; REFUSED 1,072;
   BOTH_ERROR 708; SKIP 368. 4 new lite cases in `lite/temporal.yaml`, each judged by Neo4j
   (`tools/neo4j-oracle/snap.sh --check` clean).
3. **The runs.** The two lanes in update mode, the oracle's check, `//core:guardrails`, `//core:core_tests_protocol`,
   `//core:core_tests_integration`. The full CI run on the branch is the user's.
