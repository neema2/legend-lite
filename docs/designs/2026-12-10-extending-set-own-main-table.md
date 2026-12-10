# An extending set that names its own main table answers as each edition's upstream does (2026-12-10)

**Signed off:** Not yet signed off.

## The problem

A relational set that `extends` another and names its own `~mainTable`, such as
`*v::Q[child] extends [parent]: Relational { ~mainTable [v::db]V ... }`, means different things upstream:
- **legend-pure** refuses it at compile, "Cannot specify main table explicitly for extended mapping [child]"
  (`RelationalInstanceSetImplementationProcessor.java:140`; its own test `TestMainTableForExtendedMapping.java:251`).
- **legend-engine** reads the set's own table, inheriting its parent's only where it names none
  (`HelperRelationalBuilder.processRootRelationalClassMapping`, `:2049-2052`). It answers `[{"id":1,"name":"Acme"}]` on
  all three spellings run through `//tools/engine-runner` (`docs/records/heavy-failures-2026-12-10/nameresolver-drops-engine/`).
- **lite** on main merged the child's table in silently (`MappingPrePass.flattenExtends`). So every edition answered,
  except the plain spelling over a view, which was refused by accident ("is read under view"). The pure edition did not
  follow legend-pure, and there was no register row.

## The rulings it rests on

- The user, 2026-12-10, on this design: "Let's do the table fix". Before that: "Yes do it in the type checker like the
  other one make sure we don't create more hooks though - or tell me the design we come up with first".
- The upstream-fidelity tenet (`docs/decisions/upstream-fidelity-tenet.md`): each edition follows its upstream, and a
  difference is a register row.
- The one-edition goal and the edition (`docs/decisions/one-edition-goal.md`, `six-tenets-and-the-edition.md`): only the
  type-checker reads the edition.
- The one-seam goal (`docs/decisions/one-seam-goal.md`): no new hook.

## The approach

1. **The normalizer writes a neutral marker and reads no edition.** For a set that extends another and names its own
   `~mainTable` (as written, before the pre-pass merges the chain), its body is written as
   `meta::legend::lite::ownMainTableOfExtendingSet(body, '<id>')`, where `<id>` is the set's id (`SetId`, legend-pure's
   default id for an unnamed set). The site is `MappingNormalizer.synthRelational`; the fact comes from
   `ResolvedMapping.extendingSetNamingItsOwnMainTable`.
2. **The type-checker gives the marker each edition's meaning,** through an admit row beside `PureOnlyTexts` and
   `PlanHandles`: `compiler.spec.edition.ExtendedMainTables`, an exhaustive switch over LITE, PURE and ENGINE with no
   default, called from `Typer.doorsOwn`.
   - LITE and PURE refuse it with legend-pure's words (the catalog's `EXTENDED_SET_MAIN_TABLE`).
   - ENGINE reads the set's own table.
   - Why not the precedent's calledFunctions row (`castAsDeclared`): that row maps one function to another and cannot
     refuse. The admit row is the existing kind that refuses by name, in the same place.
3. **No hook:** the row is core code no edge class implements. Hooks 22 -> 22, call sites 93 -> 93, flags 6 -> 6; no
   `OneSeamLedgerTest` pin moves.
4. **Guards and register,** each with the user's words:
   - `CompatSpellingGuardTest` lists the sentence, as a RULED row;
   - `TerminalRowsFrozenTest` freezes it;
   - `INTERNAL_DESUGAR` 41 -> 42;
   - `CatalogUpstreamDiffTest.NOT_UPSTREAM_MAX` 186 -> 187;
   - register row `extending-set-own-main-table`;
   - `DIFFERENCES_FROM_LEGEND_ENGINE.md` entry 41.

## Where the build differs from the design put to the user

- **(a) legend-engine's edition erases the marker in the type-checker:** the ENGINE arm returns the typed body itself.
  The design said the marker would be lowered as its first argument, by a lowering rule; no lowering rule was added. So
  nothing after the type-checker sees the marker, and a leak would fail loudly, since no lowering claims it.
- **(b) The marker wraps the set's whole body** (its instances, `T[*]`), in `synthRelational`, not the
  `tableReference` source. One site then covers every source path: a table, a view, a filtered source, a union member.
- **(c) The chain case** (the landing audit's M1): a set that names no table of its own but extends, through its chain,
  a set that does is wrapped too. It reads that table. The marker names the set that names the table, as legend-pure
  refuses the model for that set. The sets as written are the mapping's own and its includes'.

## What it will not do

- It does not refuse at a bare model build (`Compiler.compileModel`, A to F), where legend-pure refuses at model
  compile. The refusal is the type-checker's: on every compile check (`compileFailures`) and on any query reaching the
  set.
- **Scope:** #198's embedded-key part is a fix under the user's rulings (1) and (2) of 2026-12-10, following legend-pure,
  with no new difference from upstream. It is not part of this design.
- **Left as follow-ups:**
  - the refusal's position and element (N3);
  - a hand-written fully qualified call of the marker, a pattern shared by every internal desugar native, which only bare
    names block (N5; `Pure.COMPILER_OWN` would close it for all of them);
  - an aggregation view's lifted sets (N6).

## The proof

- `edge.ExtendedMainTableEditionTest`:
  - the compile check and a query, per edition and door, on the three spellings and the chain;
  - legend-engine's edition reads the child's own table: T holds a second row its view filters out; the parent answers
    both rows, the child and the grandchild one.
- `normalizer.EmbeddedKeyUnderViewTest`: lite's door.
- The engine runner's PASS on the three spellings.
- Gates green; `run-heavy` 48667511297 green.

## Tier and landing

Tier 2 (`core/`, the guards, `docs/register/`). The audits at xhigh, and `run-heavy` once (48667511297, every heavy job
green). Lands in #198, on the user's word: test answers move, and it adds a difference from upstream (the merge flow's
section 2).
