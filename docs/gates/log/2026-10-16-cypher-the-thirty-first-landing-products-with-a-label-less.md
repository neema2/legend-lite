# 2026-10-16 — `#Cypher{...}#`: the thirty-first landing — products with a label-less pattern, `WITH *`, a comprehension's null condition (the eleventh line)

Branch `claude/keen-noether-v5mis0`, after the continuation leg; the record is the study's §12.33
(`docs/CYPHER_STUDY_2026_10_15.md`). The translator only.

1. **What lands.** `MATCH (n), (m)`, `MATCH (a:A), (n)`, `MATCH (a) WITH a MATCH (b)` and `WITH * MATCH (n)` as a
   product of the two patterns' rows, a label-less side its arms' rows; `WITH *` keeping the graph; a list
   comprehension's condition that may be null dropping the element (Neo4j's rule).
2. **The ledger.** DuckDB: 4301 cases; PASS 2585 (from 2,566); FAIL 0; BUG 0; ERROR 0; REFUSED 640;
   BOTH_ERROR 708; SKIP 368. Postgres: PASS 2235 (from 2,216); FAIL 0; BUG 0; ERROR 0; REFUSED 990;
   BOTH_ERROR 708; SKIP 368. 10 lite cases in `lite/products.yaml` and 4 in `lite/comprehensions.yaml`,
   each judged by Neo4j (`tools/neo4j-oracle/snap.sh --check` clean).
3. **The runs.** The two lanes in update mode, the oracle's check, `//core:guardrails`, `//core:core_tests_protocol`,
   `//core:core_tests_integration`. The full CI run on the branch is the user's.
