# The embedded key through a view, on legend-engine, legend-pure and lite (2026-12-10)

The user's rulings on #195's verdict move, 2026-12-10:
- "let's run engine first and see what it does then decide";
- then: "Check engine and pure both to make sure both consistent then yes fix lite with a PR first then 195".

The shape: a set whose embedded block has `~primaryKey(T.FID)`, reached on a relation rooted on a view `V` of `T` that
does not carry `FID`. The query is `|v::Q.all()->project(~[id: p|$p.id, name: p|$p.firm.name])` (`v::P` for `direct`)
over the one row `(1, 'Acme', 10)`.

| File | Spelling | legend-engine (run: `//tools/engine-runner:testable`) | legend-pure (compile verdict, read from the pinned source; it has no relational execution) | lite on main (`914ec45bc`) | lite with #195 alone | lite with #198: lite's and legend-pure's editions / legend-engine's |
|---|---|---|---|---|---|---|
| `plain.pure` | a child `extends` the parent over `T` and is rooted on `V` (`~mainTable`), one mapping | **answers** `[{"id":1,"name":"Acme"}]` | **refused**: "Cannot specify main table explicitly for extended mapping [child]" | refused: "column 'T.FID' is read under view 'V', which declares no column carrying it" | refused (the same) | **refused**, legend-pure's words (the reason moves) / **answers** (moves) |
| `subst.pure` | as plain, the parent through `include v::m1[v::db1->v::db2]`, `db2` standalone | **answers** | **refused**, the same (its validator would also say "v::db2 does not include v::db1", but processing fails first) | answers `[[1, Acme]]` | refused ("is read under view") | **refused**, legend-pure's words (moves: answered on main) / answers (as on main) |
| `subst_incl.pure` | as subst, `db2` includes `db1` | **answers** | **refused**, the same | answers `[[1, Acme]]` | refused ("is read under view") | **refused**, legend-pure's words (moves: answered on main) / answers (as on main) |
| `direct.pure` | no `extends`: the set itself is rooted on `V`, its embedded key names `[db]T.FID` | **answers** | **compiles**: an embedded key's columns are checked only to exist on the relation they name | refused ("is read under view") | refused (the same) | **answers** in every edition (moves: refused on main) |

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

**After #198** (the embedded key kept as declared, `ViewRelation.pmThroughFrame`): `direct` answers in every edition,
as both upstreams have it. The three `extends` spellings follow each edition's upstream (the user's words, 2026-12-10,
"Let's do the table fix"; register `extending-set-own-main-table`; below): refused in lite's and legend-pure's editions
in legend-pure's words, answered in legend-engine's.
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
      - **On a table-rooted set, main ANSWERED a key through a missing join: refused now (a move, toward both
        upstreams).** A key through a join its database has still answers, its terminal read in the join's database; a
        key broken in both its terminal and its join is refused for its column, as legend-pure checks the terminal
        first (`RelationalOperationElementProcessor.java:65-84`; the landing audit's N2).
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
    - A set that names no table of its own but extends, through its chain, one that does reads that table: it is
      refused in lite's and legend-pure's editions naming the set that names the table (legend-pure refuses the model
      for that set), and answers in legend-engine's. The sets as written are the mapping's own and its includes' (the
      landing audit's M1).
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

## Follow-ups from #198's landing audits (2026-12-10), not done here

- **N3:** the extends refusal carries no element or `[line:col]`. In `compileFailures`, a chain (or a one-member
  inheritance) reports it once per set function that reaches the marker; legend-pure reports it once.
- **N4:** sound by reading, untested: the marker under a one-member inheritance (`UnionSynthesis.java:544`) and inside a
  several-member stack (`StackBuilder`); a key in a nested embedded block; a refused extending set that lives in an
  included mapping.
- **N5:** a hand-written fully qualified call of `meta::legend::lite::ownMainTableOfExtendingSet` is erased in
  legend-engine's edition and refused with its own `[id]` in the others. This pattern is shared by every internal desugar
  native, which only bare names block. Listing them in `Pure.COMPILER_OWN` would refuse every hand-written call by name.
- **N6 (speculative):** an aggregation view's lifted sets are not among the sets as written, so they are never wrapped.
- **N7:** `ResolvedMapping` rebuilds its as-written map on each of its constructions (about five per mapping).
- **From the second review:** for a key whose join chain changes database (`[db1]@J1 > [db2]@J2 | T3.C`), lite's parser
  reads the terminal in the last hop's database. legend-pure reads it in the first; legend-engine in the last.
- **Pre-existing:** a set with no `~mainTable` whose columns are written without `[db]` is skipped
  (`MappingFromProtocol.relational`, "database inference ... unbuilt -- skip"), where both upstreams infer the database.
