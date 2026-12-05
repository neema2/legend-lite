# M1 — a mapped property whose column type differs from its declared type, by edition

Paths: LITE = /home/user/legend-lite/core/src/main/java/com/legend ; ENG = the pinned legend-engine
core_relational/relational tree (…/+http_archive+legend_engine_src/legend-engine-xts-relationalStore/…/core_relational/relational).
Read only; nothing edited, nothing run under Bazel. Prior research reused and re-checked: docs/records/honest-verdicts-2026-12-05/round2/m1.md.

## 0. What lite does today (verified)

- Column PM: `DeclaredCoercions.coerceColumnToDeclared` (LITE/normalizer/DeclaredCoercions.java:133-235, called at
  normalizer/MappingNormalizer.java:2037-2040). Declared String or Boolean over a column of another kind ->
  `castAsDeclared(read, @Declared)` (:163-167). Numeric-over-numeric -> `typeAsDeclared` (type only, no SQL, :194-214).
  Numeric over VARCHAR -> parseX (:216-232).
- Join-terminal PM (`@J | T.col`): `DeclaredCoercions.declaredAssertion` (:97-121, called at MappingNormalizer.java:2079)
  ALWAYS writes `typeAsDeclared` -- no cast, String target included. (So InnerJoins2's `A.p3`, a join-terminal mapping,
  never had a cast to strip: its integer comes from typeAsDeclared, not from cellRootUnwrapWire.)
- Expression PM: `coerceToDeclaredNumeric` (:52-67) -- castAsDeclared for non-String kinds only.
- Typer: the `castAsDeclared` call (a plain AppliedFunction in the mapping's synthesized body) is typed in the special arm
  `case TYPE_AS_DECLARED, CAST_AS_DECLARED` (LITE/compiler/spec/Typer.java:1129-1151): castAsDeclared -> `TypedCast(src,
  target, info, wire=true)` (:1139-1143); typeAsDeclared -> `TypedNativeCall` typed as the declared type (:1145-1150).
  Neither goes through `doorsOwn` (Typer.java:395-440), where the edition rows are applied.
- Lowering: `CastPolicy.cellRootUnwrapWire` (LITE/lowering/CastPolicy.java:279-294) strips a STRING-target wire cast at a
  computed column's root; its ONE caller is Lowerer.java:2441, inside `tryComputedColumns`, which serves `project`
  (:2370-2374) and `extend` (:2350). The `boolean unwrapped` at Lowerer.java:2446 is never read (dead). Javadoc reason:
  Scalars.java:3705-3712. A second engine-shaped unwrap: `CastPolicy.comparisonWireOperand` (CastPolicy.java:248-262),
  called from lowering/Equalities.java:398-399 (a wire cast dropped when the other side is a literal of the SOURCE type:
  `$i.id == 4` -> `"root".ID = 4`).
- So every edition answers the integer at a project/extend cell. Elsewhere the wire cast SURVIVES today in every edition
  (graph fetch / serialize of the property, a `map`, sort or group keys, aggregates, a comparison against a non-literal,
  any function applied to the property): there lite already returns '11'.

## 1. Where the decision lives -- one row?

The row mechanism: `EditionRows` (LITE/compiler/spec/edition/EditionRows.java) is data the edge contributes
(`edge/EngineEditionRows.java`, `edge/PureEditionRows.java`); `EditionRules` (edition/EditionRules.java) reads it. A row
maps a called function to the core function it is in that edition: `calledFunctions()` (EditionRows.java:33,
EditionRules.calledFunction :77-82) or, chosen by a typed fact, `typedFunctions()` with `Fact` (EditionRows.java:84-112,
EditionRules.typedFunction :87-131). The Typer applies them in `doorsOwn` (Typer.java:395-440) to a TypedNativeCall, in
the edition of the code being typed (`inEditionOf`, Typer.java:177-195; a mapping's body is its package's edition,
Editions.java:15-43).

Is the coercion visible to the typer? YES. Phase E writes it as an ordinary call `castAsDeclared(read, @String)` in the
mapping's synthesized function (DeclaredCoercions.java:164); phase G types that call (Typer.java:1129). The normalizer
reads no edition, and does not need to.

(a) The VALUE half is one row. Make the CAST_AS_DECLARED arm ask the rows (or type castAsDeclared as a TypedNativeCall
and let doorsOwn swap it): engine's `calledFunctions` gets castAsDeclared -> typeAsDeclared (Pure.Lite.TYPE_AS_DECLARED,
the identity that already lowers as a passthrough, Scalars.java:661). Lite's and pure's keep castAsDeclared -> the real
cast. Then cellRootUnwrapWire has no work. Two caveats:
  - castAsDeclared also carries BOOLEAN targets (DeclaredCoercions.java:64, :163). The engine must keep those cast
    (boolean.pure: the engine converts toward Boolean, Scalars.java:3708-3711). So the row needs either a distinct
    String-target function from the normalizer, which already branches on the declared kind at :163, or a new
    `Fact` ("the call's result is a String"). The Fact list is closed and grows on the user's word.
  - The join-terminal path (declaredAssertion) never casts. Lite's and pure's editions only follow the ruling through
    joins if it writes castAsDeclared for a String target too (today: typeAsDeclared in every edition).
(b) The TYPE half ("the cell typed Integer in engine, plan says Integer") is NOT one row. The plan's column type is
  the QUERY's typed schema: `PlanColumns.of(TypedRows.schema(root) ...)` (plan/PlanColumns.java:55-61; PlanMaker.java:986,
  :1008-1013). The query's `$a.number` is typed String by the class property at G, and the mapping is bound only at
  H (StoreResolver). The resolver keeps G's info (e.g. SyntheticHeads.java:871-874 rebuilds TypedCast with c.info())
  and may not re-type (AGENTS.md layer table). A row in the MAPPING body can make the inlined cell's own node an
  Integer (a bare read instead of typeAsDeclared), but the TypedProject's relation type stays String. Two more points:
  - The NewInstance building the mapped object would then take an Integer into a String property.
  - A new Fact or row cannot reach the query's typing, because the query is typed before any mapping.
  Smallest correct place: the planner's column facts. The planner already reads the resolved cell's typed node: it is
  a fact of the program, not an edition read. Either (i) PlanColumns/ColumnFacts take a column's Pure type from the
  resolved cell when the cell is the edition's column-typed read, or (ii) keep plan type String and let the
  honest check read the slot (ColumnFacts.java:71, `slot(out.type())`, the lowering's SQL type: INTEGER here).
  (i) is a planner change, beside the row. No new hook either way, and the edition stays inside the typer.
  CastPolicy.java:40-46 already names "the PROPERTY-READ PAIRING" as the sound seam for this.

## 2. Census in lite's own tests (method and result)

Method: script /tmp/claude-0/s/698947322181/scratchpad/work/scripts/census5.py, run over core/src/test, test-runner/src/test,
compatibility/, pct/ (.java .pure .txt .json). It joins Java string concatenations, then parses
`Table t(col TYPE,…)`, `Class … { p: T[..] }`, and `Class: Relational { p: [db]T.col | [db]@J>…|T.col }`, file-local
first, then a global class/table index, then `p: T[` anywhere in the file. It pairs the property type with the
column kind and drops same-family, Number and Date pairs. 5,007 property->column pairs were paired, with 89 unresolved
(views, which are expressions, checked by hand as same-type). Raw output: work/census-raw.txt.
- **String property over a non-String column: ZERO.** None in core (integration, server routes, stress corpus),
  test-runner, compatibility or pct.
- Other mismatches, none String-target, so neither the ruling nor cellRootUnwrapWire touches them:
  - Float<-DECIMAL/NUMERIC: 233 (stress 64-combinations etc.; typeAsDeclared).
  - Integer<-DOUBLE: 3 (stress 31/45/59).
  - Float<-INTEGER: 2 (RelationalMappingIntegrationTest.java ~728 `I.price`; stress 31 `Future.contractSize`).
  - Boolean<-INTEGER: 1 (RelationalMappingIntegrationTest.java ~2259 `Person.active`; castAsDeclared @Boolean, kept).
  - Integer<-VARCHAR: 1 (bazel_smoke/trading/impl.pure ~28; parseInteger).
  - Integer<-DATE: 1 (upstream-api/query-app/trading.pure ~147).
  - StrictTime<-VARCHAR, Byte<-TINYINT: 2+2 (stress 8112).
  - Variant<-SEMISTRUCTURED: 5 (CypherIslandIntegrationTest).
- No test source names castAsDeclared, `.wire()` or cellRootUnwrapWire. Only CastNoReWrapTest calls CastPolicy.lower,
  for the variant arm.
- PCT: legend-pure's PCT functions use no mappings. A grep of the pinned legend_pure_src for `<<PCT.test>>` files with
  `###Mapping`/`: Relational` finds none, and pct/ holds none.
- Limits: dynafunction PMs, embedded PMs and JSON-protocol models are not parsed. Expression PMs never get a String-target
  castAsDeclared (DeclaredCoercions.java:56-58), so they are outside this question.

## 3. Verdicts that move

Lite's own tests (lite or pure edition, the cast kept): none, because nothing maps a String onto a non-String column.

Corpus (engine edition, ENG sources; the asserts are those in round2/m1.md §2, re-read):

| test | mapping | asserts | engine (integer kept) | lite / pure (cast) |
|---|---|---|---|---|
| contractmoneyscenario::test1, test2 | Contract.id:String over INT (simpleTestModel.pure:634; testContractMoneyScenario.pure:127,159) | SQL text, :46-50, :70-74; the referee runs both SQLs and matches rows | no move | n/a (corpus is engine); would be Long 1 vs '1' |
| tree::testJoinIsolationDeeper_…, …TwoIsolations_… | Account.number:String over INT (tree.pure:260,456,394-397) | `[11,'OrgName3']`… (tree.pure:203-206, 221-224) | no move | '11' ≠ 11 under strict equality: FAIL |
| union::sqlQueryMerging::…InnerJoins2 | A.p3:String over INTEGER through JOINS (testUnionForSQLQueryMerging.pure:172,252,278) | `[^TDSNull(),2222,…]` (:161) | no move (typeAsDeclared; not the unwrap) | moves only if declaredAssertion casts |

Expected: no corpus verdict moves in the engine edition. They pass today only because of the unwrap. If the row
replaced it with typeAsDeclared, the values would be the same.

**RISK, for the "typed as its column's type" design:** `testIn::testInWithDynaFunction` (testIn.pure:194-206).
`Interaction.id:String` is declared over `ID INT` (relationalSetUp.pure:107), but the table is created as
`id VARCHAR(200)` (:1397), and the assert wants `'4'` (:202). If engine types that cell as the DECLARED column (Integer):
  - the plan says Integer;
  - RowDecode decodes the VARCHAR token under an INTEGER slot as a number, because the Pure type is numeric
    (result/RowDecode.java:120-122);
  - the cell becomes 4, and `[false,'4']` FAILS.
Today it passes because the plan type String keeps the text. The same declared-vs-real DDL split exists for
`Order.quantity` and `Trade.quantity` (round2/m1.md §3, Float over INT-declared, FLOAT-created; numeric typeAsDeclared).
The other users of these mappings are testGroupByWithWindowSubset (reads Amount-Sum only) and validateComplexValidation3
(CSV `12` prints the same either way). Neither moves.

## 4. The honest type check's declared type in the engine edition

- legend-engine's meaning puts the database's integer in the cell, so for the plan to be honest the engine edition's
  column type is Integer, the column's kind. Today ExecutionPlan.Column (executionplan/ExecutionPlan.java:655-662)
  carries `type` = "String" from the query's G schema (PlanColumns.java:55-61 -> ColumnFacts.columns, ColumnFacts.java:71),
  and `slot` = INTEGER from the lowered output's SQL type (ColumnFacts.java:71 `slot(out.type())`). The two disagree.
  That is the type hole the t1d probe sees (round2/r2movers.tsv rows 1-5).
- Where it can come from: not the edition rows alone (§1b). It needs either the planner taking the type from the resolved
  cell, or the check reading `slot` as "the edition's type" for a cell whose node is the engine's column-typed read.
- Caveat: "the column's type" must be the type the DATABASE delivers. When the ###Relational declaration and the created
  table disagree (Interaction.id), the declared kind is wrong. A check against the declared INT, or a plan typed Integer
  from it, breaks testInWithDynaFunction.

## 5. Can cellRootUnwrapWire be deleted?

- Callers: exactly one, Lowerer.java:2441. Its dead companion is `unwrapped`, Lowerer.java:2446.
- Pinning: no test, guard or ledger under core/src/test, test-runner, compatibility or tools names it. Guards are
  shrink-only, so a deletion only lowers numbers.
- Condition: delete it once the engine edition stops writing the String-target castAsDeclared (§1a row). Otherwise the
  engine's project/extend cells become '11' and the two tree tests plus the contract-money referee rows move.
- With the String-target wire cast gone from the engine edition, `comparisonWireOperand` (CastPolicy.java:248-262) has
  nothing left to do for String targets in engine, and in lite such a comparison is a compile error. It still serves
  Boolean-target wire casts.
- The wire flag's other readers stay for lite's and pure's cast and the Boolean case: CastPolicy.java:63, :182, :255;
  Lowerer.java:2120, :2271, :4104; Scalars.java:3669; HeldKinds.java:151; EqSame.java:191; EqForm.java:30;
  MixedEncoding.java:534, :572; resolver/SyntheticHeads.java:874, :1858; resolver/Pipelines.java:1207, :1317;
  compiler/spec/EqualityClasses.java:152; LiteCrossTypeRule.java:216; typed/VariantEquality.java:173;
  edge/PrintedRelations.java:941.
