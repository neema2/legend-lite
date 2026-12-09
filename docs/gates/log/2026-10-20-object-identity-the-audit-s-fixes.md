# 2026-10-20 — Object identity: the audit's fixes (no silent identity, typed reads, a map flattens by multiplicity)

The user, 2026-10-20, on the branch's audit ("Yes fix all those"), and the merge gate: channel B green on every lane.

**Landed:**
- **No identity answers from an id the product does not track** (docs/OBJECT_IDENTITY_2026_10_20.md §4, register
  S111). Where the evaluations are not tracked, the plan path mints no id (`Lowerer.objectId`) and reading the object's
  identity raises by name in the database (`CanonicalRenderSql.trackedId`: every identity comparison, `toString`'s
  `@_` name, a key canon's JSON-carried object): an object the resolver builds from a store's rows (one construction
  for every row), one built in a lambda of a fold the database runs (`UserCallInliner.finish`), and a lambda body's let
  read inside a nested lambda or, where its value holds a lambda, read more than once (`SourceSubst.untrackedLetNodes`,
  marked where the typer folds the body). Before, each answered silently from a shared id.
- **A lambda body's let read at one level is one evaluation**: the let is spliced into its uses before typing, so
  each use was its own call (`[1, 2]->map(i | let a = mk(); $a == $a)` answered false; Pure true). A user call keeps
  the source node it was read from (`TypedUserCall.origin`, stamped by `Typer`), and the inliner instantiates a call
  once per source node at a point of its frame (`UserCallInliner.instantiated(call, ...)`).
- **The legacy verdict lane reads map positions** for its ids, as the plan path does (`Lowerer.iterating`).
- **`StructGet` and `ArrayLit` keep a type they are given** where their parts prove none (`SqlExpr`; `withChildren`
  carries it, as `Lambda`'s did), so MariaDB's one-field-struct workaround for a fold accumulator's list field
  (94a55a24) is deleted: the field read is typed as the column it replaces.
- **A map flattens by its mapper body's multiplicity** (`ListEncodings.lowerMap`), not by the SQL type of the body
  (which missed an untyped body and would flatten a `List<T>[1]`, one object that is an array in SQL).
- Register rows **S81** and **S82** removed (both differences are gone: testConcatenateTypeInference and
  testLetChainedWithAnotherFunction pass on every lane measured since 2026-10-20).
- Reviewed and kept, with reasons: Postgres writes an empty list arm of a coalesce as `'{}'` (Postgres types it from
  the other arms; `json[]` and `jsonb[]` are one SQL type here, and a jsonb canon would reorder the keys of every JSON
  object Postgres builds); a class with no properties carries `__type` (the layout's, from before the branch: an empty
  struct is no SQL value); the ledgers' short fragment pins (the expected side holds the reference interpreter's
  per-run ids).
- Found, not changed (a lowering defect of its own, loud): a fold the database runs whose accumulator is a list of
  objects built from other elements does not lower on DuckDB.

**Measured** (this container, 2be571ec less its ClickHouse decode arm, which the run below did not compile):
`ObjectIdentityTest` (the let cases and `anUntrackedObjectsIdentityIsRefusedByName`); `//core:core_tests` (25
targets); `//pct:pct_duckdb` 5 of 5 and `//pct:pct_channel_b` 5 of 5; `//spec:corpus_duckdb` and `//spec:corpus_h2`
exact; `//pct:pct_mariadb_{essential,grammar}` and `//pct:pct_mysql_essential` exact with the typed reads. Channel B
on MariaDB, MySQL, ClickHouse and Trino is red against the merge-base (the lane sessions' test-by-test diffs of
31196a87 against 59b547a5e4, main identical to the merge-base on every lane): the next entry fixes what the branch
broke there.
