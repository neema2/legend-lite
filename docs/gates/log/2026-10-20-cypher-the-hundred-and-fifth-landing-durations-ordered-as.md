# 2026-10-20 — `#Cypher{...}#`: the hundred-and-fifth landing — durations ordered as Neo4j measures

Branch `claude/keen-noether-v5mis0`; the record is the study's §12.96.
- **What it fixes:** the hundred-and-third landing read every comparison of two durations as null. The local Neo4j
  2026.09.0 answers `<=` and `>=` of two equal durations true (null when they differ); `<` and `>` are null. The
  translator now spells that rule.
- **The cases:** five lite cases, their answers snapped from that server (`tools/neo4j-oracle/snap.sh --write
  --only ...`), cover:
  - a variable-length map that ends a chain at the hop it excludes, zero length included;
  - a fixed length with a map;
  - the four operators over equal and unequal durations;
  - lists of durations;
  - `+`-signed years in date-time texts.
- **Measured** (each lane in update mode, the Postgres lane writing its own column): 5062 → 5067 cases; DuckDB and
  Postgres PASS 4250 → 4255, REFUSED 38; native PASS 4280 → 4285, REFUSED 8; nothing else moved.
  `//core:guardrails`, `//core:core_tests_protocol` and `//core:census` are green.
