# 2026-10-16 — `#Cypher{...}#`: the thirtieth landing — an untyped relationship from a bound node (the eleventh line)

Branch `claude/keen-noether-v5mis0`, after the pattern-comprehension leg; the record is the study's §12.32
(`docs/CYPHER_STUDY_2026_10_15.md`). The translator only.

1. **What lands.** `MATCH (a:A) WITH a MATCH (a)-->(b)` and a second MATCH's untyped hop from a bound node: one arm
   per way the model reads the hop from the node's class, each the graph extended by the typed pattern, the arms
   materialized and concatenated; over a label-less pattern's arms, each arm's ways.
2. **The ledger.** DuckDB: 4287 cases; PASS 2566 (from 2,555); FAIL 0; BUG 0; ERROR 0; REFUSED 645;
   BOTH_ERROR 708; SKIP 368. Postgres: PASS 2216 (from 2,205); FAIL 0; BUG 0; ERROR 0; REFUSED 995;
   BOTH_ERROR 708; SKIP 368. 13 lite cases in `lite/continue.yaml`, each judged by Neo4j
   (`tools/neo4j-oracle/snap.sh --check` clean).
3. **The runs.** The two lanes in update mode, the oracle's check, `//core:guardrails`, `//core:core_tests_protocol`,
   `//core:core_tests_integration`. The full CI run on the branch is the user's.
