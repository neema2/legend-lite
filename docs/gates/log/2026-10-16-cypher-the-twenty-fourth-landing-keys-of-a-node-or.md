# 2026-10-16 — `#Cypher{...}#`: the twenty-fourth landing — `keys()` of a node or relationship, a returned node's property as a sort key (the eleventh line)

Branch `claude/keen-noether-v5mis0`, after the shapes leg; the record is the study's §12.26
(`docs/CYPHER_STUDY_2026_10_15.md`). The translator only.

1. **What lands.** `keys(n)` of a pattern node as the names of its properties that hold a value (the names' JSON
   array text read back as strings: UNWIND-able, IN-able, sized); `keys(r)` of a relationship none; of an absent node
   null; `RETURN n ORDER BY n.name` with a SKIP or LIMIT reading the pattern's property.
2. **The ledger.** DuckDB: 4221 cases; PASS 2476 (from 2,456); FAIL 0; BUG 0; ERROR 0; REFUSED 669;
   BOTH_ERROR 708; SKIP 368. Postgres: PASS 2126 (from 2,106); FAIL 0; BUG 0; ERROR 0; REFUSED 1019;
   BOTH_ERROR 708; SKIP 368. 8 lite cases in `lite/keys.yaml`, each judged by Neo4j
   (`tools/neo4j-oracle/snap.sh --check` clean).
3. **The runs.** The two lanes in update mode, the oracle's check, `//core:guardrails`, `//core:core_tests_protocol`,
   `//core:core_tests_integration`. The full CI run on the branch is the user's.
