# 2026-10-16 — `#Cypher{...}#`: the twenty-fifth landing — named paths as values: nodes, relationships, their stored directions; `length`, `nodes`, `relationships` (the eleventh line)

Branch `claude/keen-noether-v5mis0`, after the keys leg; the record is the study's §12.27
(`docs/CYPHER_STUDY_2026_10_15.md`). The translator and the judge (`CypherValues.Path`, structured).

1. **What lands.** `p = (a)-[:T]->(b)` as a value (its nodes and relationships in the written order, each
   relationship's stored direction), over typed, untyped and single-node patterns, through a WITH and through
   materialization; `length(p)` from the pattern, `nodes(p)` and `relationships(p)` as lists; the judge reading
   Neo4j's `<(:A)-[:T]->(:B)>` structurally.
2. **The ledger.** DuckDB: 4233 cases; PASS 2499 (from 2,476); FAIL 0; BUG 0; ERROR 0; REFUSED 658;
   BOTH_ERROR 708; SKIP 368. Postgres: PASS 2149 (from 2,126); FAIL 0; BUG 0; ERROR 0; REFUSED 1008;
   BOTH_ERROR 708; SKIP 368. 12 lite cases in `lite/paths.yaml`, each judged by Neo4j
   (`tools/neo4j-oracle/snap.sh --check` clean).
3. **The runs.** The two lanes in update mode, the oracle's check, `//core:guardrails`, `//core:core_tests_protocol`,
   `//core:core_tests_integration`. The full CI run on the branch is the user's.
