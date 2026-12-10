# The embedded key through a view, on legend-engine and on lite (2026-12-10)

The user's ruling on #195's verdict move, 2026-12-10: "let's run engine first and see what it does then decide". These
are the three spellings of one constructed shape. A parent set over table `T` has an embedded block with
`~primaryKey(T.FID)`. A child set `extends` it and is rooted on a view `V` of `T` that does not carry `FID`. The query is
`|v::Q.all()->project(~[id: p|$p.id, name: p|$p.firm.name])` over the one row `(1, 'Acme', 10)`.

| File | Spelling | legend-engine (`//tools/engine-runner:testable`) | lite on main (`914ec45bc`) | lite with #195 |
|---|---|---|---|---|
| `plain.pure` | one mapping, no include | **PASS**: answers `[{"id":1,"name":"Acme"}]` | refused: "column 'T.FID' is read under view 'V', which declares no column carrying it" | refused (the same) |
| `subst.pure` | parent through `include v::m1[v::db1->v::db2]`, `db2` standalone | **PASS** | answers `[[1, Acme]]` | refused (the same text) |
| `subst_incl.pure` | as above, `db2` includes `db1` | **PASS** | answers `[[1, Acme]]` | refused (the same text) |

Reproduce:
- legend-engine: `bazel run //tools/engine-runner:testable -- <file>.pure --testable=v::<Plain|Subst|SubstIncl>`.
- lite: the same models without their `###Data`/`###Service` tail and with a DuckDB connection, through
  `com.legend.testing.Lean.run`.
