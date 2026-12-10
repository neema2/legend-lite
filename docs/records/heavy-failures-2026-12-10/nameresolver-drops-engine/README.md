# The embedded key through a view, on legend-engine, legend-pure and lite (2026-12-10)

The user's rulings on #195's verdict move, 2026-12-10:
- "let's run engine first and see what it does then decide";
- then: "Check engine and pure both to make sure both consistent then yes fix lite with a PR first then 195".

The shape: a set whose embedded block has `~primaryKey(T.FID)`, reached on a relation rooted on a view `V` of `T` that
does not carry `FID`. The query is `|v::Q.all()->project(~[id: p|$p.id, name: p|$p.firm.name])` (`v::P` for `direct`)
over the one row `(1, 'Acme', 10)`.

| File | Spelling | legend-engine (run: `//tools/engine-runner:testable`) | legend-pure (compile verdict, read from the pinned source; it has no relational execution) | lite on main (`914ec45bc`) | lite with #195 alone | lite with #198 (and #195 on it) |
|---|---|---|---|---|---|---|
| `plain.pure` | a child `extends` the parent over `T` and is rooted on `V` (`~mainTable`), one mapping | **answers** `[{"id":1,"name":"Acme"}]` | **refused**: "Cannot specify main table explicitly for extended mapping [child]" | refused: "column 'T.FID' is read under view 'V', which declares no column carrying it" | refused (the same) | **answers** (moves: refused on main) |
| `subst.pure` | as plain, the parent through `include v::m1[v::db1->v::db2]`, `db2` standalone | **answers** | **refused**, the same (its validator would also say "v::db2 does not include v::db1", but processing fails first) | answers `[[1, Acme]]` | refused ("is read under view") | answers (as on main) |
| `subst_incl.pure` | as subst, `db2` includes `db1` | **answers** | **refused**, the same | answers `[[1, Acme]]` | refused ("is read under view") | answers (as on main) |
| `direct.pure` | no `extends`: the set itself is rooted on `V`, its embedded key names `[db]T.FID` | **answers** | **compiles**: an embedded key's columns are checked only to exist on the relation they name | refused ("is read under view") | refused (the same) | **answers** (moves: refused on main) |

legend-pure's citations, under the pinned checkout's
`legend-pure-store/legend-pure-store-relational/legend-pure-m2-store-relational-grammar/src/main/java/org/finos/legend/pure/m2/relational/serialization/grammar/v1/`:
- **`extends` with its own `~mainTable` is refused:** `processor/RelationalInstanceSetImplementationProcessor.java:129-141`
  (line 140). The test `TestMainTableForExtendedMapping.testUserDefinedMainTableNotAllowedForExtendedMapping` expects
  it.
- **The embedded `~primaryKey` is checked only for the column existing on the relation it names:**
  - `RelationalPropertyMappingProcessor.java:120` and `RelationalInstanceSetImplementationProcessor.java:226-235`;
  - `DatabaseProcessor.java:488-537`, whose only error is at `:530-536`.

  Nothing compares it with the set's main table or a view, and no legend-pure Pure function reads an embedded set's
  key: `functions.pure:191-216` reads a root set's key only.
- **No view rule** refuses a base-table column that a view does not carry: `ViewProcessing.java:81-111`.
- **Store substitution requires the new store to include the old one**, in the dsl-mapping grammar's
  `validator/MappingValidator.java:357-363`; validation runs after processing.
- **legend-pure has no mapping-to-SQL execution**, only raw-SQL natives (`platform_store_relational/functions.pure:26-48`).
  Its answer is the compile verdict.

**After #198** (the embedded key kept as declared, `ViewRelation.pmThroughFrame`): lite answers all four, as
legend-engine does.
- On `direct`, legend-pure agrees that the model is legal.
- On the three `extends` spellings, legend-pure refuses for a different reason (an extending set may not name its own
  `~mainTable`). Lite accepting that shape (`MappingPrePass.java:212`) predates these PRs, has no register row, and is
  the user's to rule (asked 2026-12-10). Moving `plain` from refused to answers is a move away from legend-pure's
  verdict, toward legend-engine's.
- **The embedded key's one check, added by #198** (the orchestrator, 2026-12-10, under the user's ruling: both upstreams
  refuse it): an embedded `~primaryKey` naming a column that its relation does not have is refused, in legend-pure's
  words, "The column 'C' can't be found in the table 'T'" (legend-pure `DatabaseProcessor.java:530-536`; legend-engine
  `HelperRelationalBuilder.java:163`). It is applied when the set is normalized (`MappingNormalizer
  .requireEmbeddedKeyColumns`, through `compiler.element.StoreColumns`, the same check `ModelIntegrity` applies to a
  database's joins and filters).
  - On a view-rooted set, main refused such a key for the wrong reason ("is read under view"); it is now refused
    for the right one.
  - **On a table-rooted set, main answered; it is now refused (a move, toward both upstreams).**
  - A column that `T` has and the view does not still answers (`direct`).
  - No input reaches the refusal.
- **The key's stores are name-resolved** (the landing audit's B1, 2026-12-10): `NameResolver` resolves an embedded
  block's `~primaryKey` as it resolves the block's sub-mappings. Before, a key spelled `[db]T.C` under an import or in
  the mapping's own package named an unresolved store, which the new check refused ("Can't find database 'db'") where
  both upstreams resolve it. A join navigation's terminal is checked under the join's own database.
- **What moves with #198, in full** (the third landing audit, 2026-12-10):
  - **Toward both upstreams: answered on main, refused now.** An embedded key naming any of these: a missing
    database, schema, table or column; a column that matches only when letter case is ignored (upstream matching
    is exact); and, on a view-rooted set, the view's own undeclared column, a missing column of a table the view
    does not read, or a carried column matched only by case (main's frame matched those ignoring case or passed
    them through).
  - **The user's rulings of 2026-12-10 on #198** ("yes" to both, relayed by the orchestrator):
    - **An embedded key inherits no database, as legend-pure reads it** (parsed with none, `RelationalGraphBuilder
      .java:364`; read with no default, `DatabaseProcessor.java:471-474`). A key written without `[db]` is refused in
      legend-pure's words, "The system can't figure out which database to use." (`DatabaseProcessor.java:495`;
      `CompileKind.NO_DATABASE_FOR_ALIAS`). A join its database lacks is refused, "The join 'J' has not been found in
      the database 'D'" (`RelationalOperationElementProcessor.java:263`; `CompileKind.MISSING_STORE_JOIN`).
      legend-engine refuses both in its own words ("Can't resolve from 'null' path", `PureModel.java:367`; "Can't find
      join 'NOJOIN' in database 'db'", `HelperRelationalBuilder.java:190`), run through //tools/engine-runner.
      - On a view-rooted set, main refused both keys "is read under view": refused now, for the right reason.
      - **On a table-rooted set, main ANSWERED a database-less key: refused now (a move, toward both upstreams).**
      - The two sentences are new upstream text in the catalog: `CompatSpellingGuardTest` lists them and pins each
        at 1 (RULED), and `TerminalRowsFrozenTest` freezes both rows, on the user's word.
    - **A key naming a database the model lacks** is refused as the store legend-engine names, "The store 'X' can't
      be found." (`PureModel.java:1241`, lite's existing `MISSING_STORE`; no new literal). legend-pure says "X has not
      been defined!".
  - Every refusal above is raised while the model is built (phase MODEL), before any edition is read, so every
    edition and every door reaches it, in the same catalog sentence. On main, the view-rooted refusals came at
    query time (a `MappingResolutionException`); now the model's compile fails.
  - **The `extends` shape, per edition** (the user's words, 2026-12-10, on the design put to them: "Let's do the table
    fix"; register `extending-set-own-main-table`): a set that extends another and names its own `~mainTable` is
    written under a neutral marker by the normalizer, which reads no edition (`MappingNormalizer.synthRelational`,
    `Pure.Lite.OWN_MAIN_TABLE_OF_EXTENDING_SET`), and the type-checker gives it each edition's meaning
    (`compiler.spec.edition.ExtendedMainTables`, an admit row beside `PureOnlyTexts` and `PlanHandles`, called from
    `Typer.doorsOwn`):
    - lite's and legend-pure's editions refuse it, "Cannot specify main table explicitly for extended mapping [child]"
      (legend-pure `RelationalInstanceSetImplementationProcessor.java:140`), on the compile check and on a query;
    - legend-engine's edition reads the child's own table and answers `[{"id":1,"name":"Acme"}]`, as legend-engine does
      on all three spellings (`HelperRelationalBuilder.java:2049-2052`).
    - Hooks 22 -> 22, call sites 93 -> 93, flags 6 -> 6: the row is core code no edge class implements.
    - The lite sets that named their parent's own table drop the line (the same table, so the same rows):
      `MappingNormalizerTest`'s three `extends_*` tests, and `scripts/corpus/verified/property-mappings/09-set-ids-extends.pure`
      with its `.md` (documentation: no runner reads it). No lite set named a table other than its parent's, outside
      `EmbeddedKeyUnderViewTest`, whose shape this is.
    - Found on the way, not changed: a set with no `~mainTable` whose columns are written without `[db]` is skipped
      silently (`MappingFromProtocol.relational`, "database inference ... unbuilt -- skip"), where both upstreams infer
      the database; `MappingNormalizerTest`'s children write `[db::DB]` for that reason.
- **Brought to the user, not changed:**
  - An `Otherwise` block's key is dropped when the model is read (`MappingFromProtocol.java:695-708`), and an
    embedded block nested inside an `Otherwise` block is not visited, so neither is checked; both upstreams check them.
  - A substituted include's key and an association-injected embedded block's key are dropped before the check
    (`StoreSubstitutionRewrite.java:137`, `AssociationSynthesis.java:308`); #195 keeps them.
