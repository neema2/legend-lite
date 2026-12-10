# 2026-10-18 — The plan path program, step 9, first landing: the DuckDB PCT lane on the plan route, its twelve failures fixed or named

The program: `docs/PLAN_PATH_PROGRAM_2026_10_17.md` §7 step 9 (announced in its §9 and `docs/IN_FLIGHT.md` with the
flip, commit `efaaf3e`: the user's "flip and let's fix everything expertly", after the session's account that steps 1
to 7 had switched no consumer).

**The flip.** `PctBackend.throughThePlan` is true for the DuckDB lane as for MongoDB's: every channel A case is planned
to Pure's TDS text under the PCT's flags and run by the plan runner on the plan's own session (`PctPlanRoute`); the
legacy route (the query service on the lane's JDBC session) is no longer taken there. The adapter's unwrap by the
function's return type (the MongoDB line's) carried the DuckDB lane as it was.

**The first run on the flipped lane: 12 failures of 1,249** (relation 469 and unclassified 93 green as they were;
essential 5, grammar 5, standard 2), in five causes:
1. **A Decimal read as a Float (6: `rem`, `minus`, `plus`, `times`, `min`, `max`).** The adapter read a value typed
   `Number` by its text alone, so a Decimal-typed value's bare text (`0.14` for Pure's `rem(3.14, 1.5d)`, which is
   `0.14D`; `353791.470` losing its scale as a Float) read a Float, and a Number-typed root's Decimal cell
   (`min([1.0d])`) crossed bare under the Number's DOUBLE label. Fixed in two places: the adapter reads such a value
   by the wire header's type (`value:Decimal[1]`: Pure's `parseDecimal`, the header being the typed fact; the
   `ADAPTER_MAX_LINES` ceiling 557 -> 561 with the reason), and an unrefined Number root is labelled by its cell's
   own numeric slot (`Lowerer.scalarRoot`: the engine reads a Number by its result-set type, and the judges refine a
   Number side by its slot), so the value lane's text writer spells that cell's `D` (`Render.tdsTextCell`:
   `min([1.0d])` is `1.0D`) as a Number-LUB mix and a store-read Decimal already did. A Decimal-typed root prints
   bare, as Pure does: the output matrix holds. Two forms tried on the way and withdrawn by the gates: the `D` on
   every Decimal root (the output matrix: Pure prints `2.50`), and the `D` carried by the lowering's value egress as
   `DECIMAL_TEXT` (channel B's database judge, which maps that slot to no kind, left two asserts unjudged).
2. **A type written as a value (1: `letChainedWithAnotherFunction`).** The text carrier's `Class<T>` arm spelled the
   STATIC type argument, which named a collection of types by their common ancestor (`Any`), and a model element
   referenced as a value crosses by its simple name (the value lane's convention). Fixed: the carrier spells the
   path from the static type where it names one class and the cell's name where it names an ancestor
   (`LiteralSpelling.pureValueText`); the one case left -- a user element whose simple name has namesakes (five
   `TestClass`es in the PCT) -- is pinned by name, register S82. Tried and withdrawn: the path in the cell
   (`Lowerer`'s type reference arms), which the corpus's asserts compare against a TDS's cells and the store's
   names, both simple (eight H2 bodies and seven DuckDB bodies moved, and `testClassToString` printed the path).
   The legacy route had passed the namesake test with a String where a Class was due.
3. **The system metamodel store (1: `Class.all()`).** The legacy route seeded the graph's facts into a system
   database of its own (`exec.SystemDatabase`); the plan path had no such tables. Fixed at plan time: the plan maker
   writes each referenced store table as setup steps of the plan's target (its DDL and its rows,
   `PlanMaker.metamodelSteps` through `Ddl.metamodelSeed` and `MetamodelSeeds`), so the model-free runner answers
   on the plan's session (505 classes in the PCT's graph). `MetamodelSeeds` and `OpSeeds` move into the planner
   library (their dependencies were plan-side already).
4. **A Float literal beyond a double (1: `testBigFloatAbs`) and the inverse trigonometric errors (2: `asin`, `acos`
   of 2.0).** Pinned as the legacy route had them, the messages moved to the plan route's with the reasons: the value
   lane converts a Float root to DOUBLE, whose HUGEINT digits are `...784` where Java's text was `...780` (the fix is
   the value lane keeping a DECIMAL slot exact, an item of step 9); a NaN cell is refused by Pure's `parseFloat`
   where Java's BigDecimal said "Infinite or NaN". The engine's relational adapters ledger both.
5. **A heterogeneous class collection (1: `testConcatenateTypeInference`).** Instances meeting at an abstract
   ancestor cross as JSON without their class, which the text carrier has no form for; the legacy route rebuilt the
   instances in Java. Pinned by name; register S81 names the form (each element spelled as its own class's literal
   before the union, or the JSON carrying `__type` and a JSON-to-grammar speller).

**Verdicts (this tree, the corrected design; the first cut, `06444d1`, carried the two withdrawn forms and moved
channel B's standard suite and both corpus lanes).** The five DuckDB suites on the plan route 1,249 of 1,249
(essential 345, grammar 137, relation 469, standard 205, unclassified 93; the essential suite's pins 24 -> 25 entries
and the grammar suite's 9 -> 10, each added by name with its reason, three messages moved), `//gates:pct_channel_b`
5 of 5, `//pct:pct_discipline` (the adapter's ceiling moved with its reason), `//core:core_tests_root` (the output
matrix among it: every Decimal root still Pure's bare text) and `//core:core_tests_lowering` pass. The chain on this tree
(the commit that follows, 22:34 to 23:01 in the cloud container): `//gates:core` under the unprivileged Postgres
wrapper 45 of 45; `//spec:corpus_h2` 6 of 6 and `//spec:corpus_duckdb` 6 of 6 -- all four judges ran (their verdict
files written 22:49 to 23:01), each verdict 0, every measured roster byte-identical to its committed one (the five
roster diff-tests of each lane cached on identical inputs: exact). No roster moved under the corrected design where
the first cut had moved eight H2 and seven DuckDB bodies.

**Not changed, recorded.** The value lane's DOUBLE conversion of a Float root (the `testBigFloatAbs` pin's reason, an
item of step 9); the heterogeneous class collection's form (S81); the namesake's resolution (S82); the other JDBC lanes (H2, Postgres, the rest) stay
on the legacy route until this one is exact on its chain; the shadow plan (`PctShadowPlan`) is deleted with the
legacy route (R8).
