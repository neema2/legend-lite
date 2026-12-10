# 2026-10-22 — writes: PR #67's review, fourteen findings fixed before its first CI run

Branch `claude/keen-noether-v5mis0`; the record is `docs/PR67_REVIEW_2026_10_22.md` (two independent reviews, every
finding probed on DuckDB, H2, Postgres 16 and the local Neo4j before it was fixed).
- **Fixed and pinned:** H2's staged program atomic and session-local (`ON COMMIT DROP TRANSACTIONAL`, no `DROP`);
  Postgres's staged table named as its reads name it, its columns in the relation's order; a let of a write, and a
  let read after a write changes its rows, refused by name on both paths; an undirected MERGE over both orders of a
  pair one relationship; a SET after a DELETE writing nothing back; a relationship created from a deleted node
  raising EntityNotFound (graph B); a domain model's CREATE one insert, its writes running on H2, and a MERGE, DELETE,
  REMOVE or read-back SET over classes sharing ids refused by name; the judge's refusal REFUSED where Neo4j raises;
  the native lane in `//gates:core`.
- **The lanes,** in update mode, of 5075 cases (five new lite cases, `lite/writes.yaml`, judged by Neo4j):
  - DuckDB and Postgres alike: PASS 4262, BOTH_ERROR 766, REFUSED 46, FAIL 1;
  - the native store: PASS 4292, BOTH_ERROR 771, REFUSED 11, FAIL 1;
  - new: three PASS on every lane; the CREATE from a deleted node BOTH_ERROR on the native store (Neo4j's
    EntityNotFound raised) and REFUSED over a domain model (its edge classes join no such pair); the several-rows SET
    FAIL (S98);
  - moved: eight cases from BOTH_ERROR to REFUSED on DuckDB and Postgres (four on the native store), refusals the
    judge had counted as Neo4j's error caught; nothing else.
- **Registered, for the user:** several rows writing one property from itself (S98, the corpus's one FAIL), and nine
  decisions (the review's §4).
