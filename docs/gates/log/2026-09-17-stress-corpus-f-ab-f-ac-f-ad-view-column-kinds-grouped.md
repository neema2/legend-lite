# 2026-09-17 — stress corpus F-AB/F-AC/F-AD: view column kinds; grouped-predicate scoping; the routed sub-join's key demand

**Rows.** Stress DuckDB shared 4,672 → 4,679 (48 → 41 fail rows): the four `CURVE_SUMMARY`
services, the two view-backed graph trees, D_PaymentDense. Stress H2 fresh 4,600 → 4,607 (the two view-backed trees pass on H2 too). Corpus
lanes and PCT: the chain below.

**What landed.** (1) A computed VIEW column's kind is its expression's inferred SQL type
(`RelationalTypeInference`, the engine's inferRelationalType, the rule the metamodel store
already stamps): `KnowledgeLayer.columnKind` falls to it past the plain-column-reference
arm, and the declared-type coercion asks `columnKind` (view-through) instead of the
table-only column lookup — `HIGHEST_RATE: max(DECIMAL col)` meets the same Decimal → Float
coercion a table column does. (2) Post-aggregation predicate resolution scopes by VARIABLE:
only the lambda's own row reads are the grouped select's projections; a read of any other
variable is unfoldable there, so the filter isolates the group and correlates from the
wrapper's WHERE (the exists-over-group PCT shape, valid on H2 and DuckDB). The grouped
branch used to ignore the variable and resolve the correlated parent's key against the
view's own projection — `HAVING t3.BOOK_ID = t3.BOOK_ID`. Two attempts on the way are in
the ledger (an enclosing-scope resolution H2 cannot bind; a forced isolation that inlined
aggregates into WHERE). (3) The navigation materializer's sub-join
demands its condition's left-side keys on a ROUTED target pipe before binding (the F-O
seam) — the route slot had replaced the physical key column. CI: gate 10's artifact now carries the stress ledgers (`core/target/stress-suites-*.txt`) — the x86_64 runners fail gate 10 at 4,662 against the 4,672 floor with no row-level evidence in the log (ledger F-AE). Shape: `uniqueValueOnlyAgg`
moved from `Lowerer` (3,490) to `CollectionLanes`. Also carried: the previous entry's chain
times (the wrapper's regex missed the log's spelling).

**Chain.** Green on the first run: G2 27s, G1 92s, G3 17s, G4 131s, G5 49s, G6 168s, G7 55s, G9 46s, G8 193s, G10 67s.

---
