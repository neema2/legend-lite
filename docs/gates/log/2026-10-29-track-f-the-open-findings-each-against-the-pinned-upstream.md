# 2026-10-29 — Track F: the open findings, each against the pinned upstream first; S116 built, the H2 JSON parse (63 corpus tests gained), the tag in the batch

The result boundary program's track F (docs/RESULT_BOUNDARY_START_HERE.md, track F; the decisions log D58; the
homework README §9, every row updated).

1. **Built:** `toVariant` of an empty value is JSON's null (S116 to outcome: the lowering coalesces `TO_VARIANT(x)` with
   `CAST('null' AS JSON)`, the engine's `ifnull(to_json(x), 'null'::json)` by value, read from
   `duckdbExtension.pure:286`; the PCT pins `toVariant([])->toString()` = `'null'`). The engine-parity H2 dialect
   parses a cast to JSON (`H2.jsonParseCast`: `JSON '...'` for a literal, `(x FORMAT JSON)` for text, `CAST(NULL AS
   JSON)` for a typed null; measured on 2.1.214 and 2.2.224, `H2Modern` inherits it): `fromJson` answered a JSON
   string there; the H2 corpus roster moved 63 tests from failing to passing in host mode (`h2-fail-roster.txt` 358
   to 295; the database-gained register's 63 lines for them removed, the unordered register gained 25, the untriaged register lost `testSimpleTypeMappingProjectNulls` (its two judges agree now) -- the expected
   `^TDSNull()` cells and the CSV texts of those rows read through the same parse); the H2 lane's floor shrank by one
   (`CypherNativeEndsTest#theNodesAtAWrittenRelationshipsEndsAreItsStartAndItsEnd` passes on H2 now: a written
   relationship's ends read back as JSON). The tag in the batch
   (`result/TaggedCell`, the decoders hand it, `Batch.tag` beside `Batch.get`, the Arrow union reads its member from
   it; a bare carrier under a tagged column refused by name; no writer's spelling changed). A probe of the absent
   to-many property (`GraphFetchCheckedIntegrationTest.anEmptyToManyPropertySerializesAsAnEmptyList`: `[]`, as Pure).
   The `asOfJoin` test's comment and the two lane floors' reasons corrected (register S126; the probe
   `probes/asof_empty_right.txt`).
2. **Closed by upstream's own rule (no change):** the `concatenate` width mismatch (legend-pure's
   `_RelationType.isCompatibleWith` compiles it too; the database refuses the union), the `[0..1]` collection element
   (legend-pure's `InstanceValueValidator` refuses it too), `RootNumericTypes`' unbounded Decimal (by design).
3. **Posted, not built:** `asOfJoin` against an empty right side (S126, a DuckDB defect pinned by the DuckDB test); the
   multi-key ordered list aggregate for a mixed sort's ties and the rank struct's text order (sized: plan format 20,
   ten dialect arms, the MariaDB lane CI alone runs); the lane twin of the mixed-list gate; a typed kind; the H2
   planner's nesting; a BIT column; Snowflake's far-BC timestamp; `HostRows`' Arrow nested values; the PCT heap;
   D46 and D51.
4. **Measured locally before the commit:** the same chain as track A's entry above (one commit carries both).
5. **Not measured:** CI's lanes (PR #80 runs them on the push); the MariaDB lane (CI alone).
