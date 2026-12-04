# Round 2's probes: the constructs the program form needs, run through the product

`test-runner/src/test/java/com/legend/testplan/TwoConnectionProgramSpikeTest.java`, run with
`bazel test //test-runner:runner_tests_testplan --test_filter=TwoConnectionProgramSpikeTest --test_output=all`. Each
line is what the product did, copied from the run's `[spike-probe]` output (one DuckDB session; `Program.run`, the
test door's own road).

| Probe | Body (shortened) | What the product did |
|---|---|---|
| M2, a raw grid sorted | `executeInDb('select 2 as "v" union all select 1', ...)->sort(~v->ascending())`, compared with `assertEquals` | **refused while typing**: "in call to 'sort', argument 2: unknown column 'v' in ()" (a raw grid's columns are late-bound, so nothing can name one) |
| M2, each column cast first, then sorted | `executeInDb(...)->extend(~w:r\|$r.v->toOne()->cast(@Integer))->select(~w)->sort(~w->ascending())`, the same on the other side, `assertEquals` | **ran, pass=true**: the ordered form plans once the door types the golden's columns first |
| M4, a column cast | `executeInDb('select cast(1.5 as decimal(4,2)) as "v"', ...)->extend(~w:r\|$r.v->toOne()->cast(@Float))->select(~w)` against a DOUBLE column, `assertSameElements` | **ran, pass=true** |
| M4, the door's form | `->extend(~[c0:r\|$r.'v'->cast(@Float)])->select(~[c0])`, a NULL row included, no `toOne` | **ran, pass=true**; this is the form the corpus measurement writes (`ProductGolden.castChain`) |
| M4, `toFloat` instead | `$r.v->toOne()->toFloat()` | refused: "expected Number, got Any" (the late-bound column is `Any`; `cast` is the construct) |
| two runtimes, the lane's given | golden `->from(ref::RT)` (H2), ours `->from(lane::RT)` (DuckDB), `assertSameElements`, given `lane::RT` | the golden ran on DuckDB: "Scalar Function with name h2version does not exist!" (D2: the test road never evaluates `executeInDb`'s connection; the session handed in is DuckDB's) |
| two runtimes, none given | the same | refused: "a query naming the runtimes [lane::RT, ref::RT] in its from()s, and given none" |
| Q3, the product's door | `Compiler.query(ctx, "\|test::Item.all()->project(~[id:x\|$x.id])->from(ref::RT)").executionPlan(given)`, `ref::RT` an H2 runtime, `lane::RT` a DuckDB one | given `lane::RT`: **planned for DuckDB** (the plan names DuckDB, not H2); given `ref::RT` or none: planned for H2 |

## The Q3 finding, on its own

On the product's own planning entry (`TypedQuery.executionPlan`, the production seam), a runtime given by the caller
silently wins over a `->from(<another runtime>)` the query names: a store query whose `from()` names an H2 runtime is
planned and would run on the DuckDB runtime it was given, with no refusal. `PlanMaker.runtimeOf`
(`core/src/main/java/com/legend/planner/PlanMaker.java`, "`given`, or -- none given -- the one runtime its `from()`s
name") is written that way on purpose, so it is documented behaviour, not an accident; but nothing refuses the case
where the two DIFFER, which is the shape invariant 4 calls an override. Whether the product should refuse it ("the
query names ref::RT, the caller gave lane::RT") is the user's to rule; legend-engine's answer for the same request was
not read for this note. It is a finding of its own and none of the referee rebuild's: round 1's record called the
probe's DuckDB run a product defect, which it was not (D2, ruled; and DuckDB raised an error, it was not silent).
