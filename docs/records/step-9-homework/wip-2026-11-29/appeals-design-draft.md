### 0d.3 Running a legend-engine project's tests: the design (what was called "splitting `Appeals`")

**The finding: `Appeals` is not split.** Revision 3 said one harness class mixes product and harness work and must
be cut in two. Reading it line by line says otherwise.

- **read** (`core/src/edge_harness/java/com/legend/edge/Appeals.java`, 324 lines): every member but one is the
  SQL-text assert's appeal. `judged` hears an engine-text comparison; `hold` records an appeal; `decide` and
  `afterFailure` settle the held appeals after the run with the referee; `writing` and the inner `Keeping` listener
  keep reports back while an appeal is held. The one other member is three lines: `hostForms()` returns
  `CompiledPureHostForms.INSTANCE`.
- So the product needs 57 lines that are not in `Appeals` at all (`CompiledPureHostForms`), and nothing of
  `Appeals` itself.
- The recorder (`CompatEdge`, 157 lines) and the plan's codec (`EdgeCodec`, 101) are the referee's too. **read**
  (`testexecutionplan/Edge`): the planning hook's whole interface is the referee's ledger (`records`, an effect's
  ledger texts, a seed's "referee's copy", and the two events that say each ran). A run with no referee hands
  `NoEdge.NONE`, as lite's own runs do.

**The seam already exists: `test/Audience`.** **read** (its own comment): "WHO A TEST'S BODY IS RUN FOR ... One
object gives the three together: the run's options, the hook that hears its appeals, and the door its body ...
passes after typing and before planning." Two audiences exist today:

| Audience | Options | Run hook | Door | Where |
|---|---|---|---|---|
| Lite's own (`Audience.PRODUCT`) | Lite's style, no recording | `NoEdgeRun.NONE`: lite's host forms, no appeal | The body as written | `test/Audience` (product) |
| The relational corpus's | `PureText.ENGINE_TESTS`, recording the referee's ledger (`CompatEdge`) | `AppealRun.with(referee)`: the compatibility forms, appeals heard and decided by the referee | `UpstreamTestBodies.admitted` | `spec/.../rcorpus/MinimalCorpus` (test code) |

**The design: a third audience, for a legend-engine project's own tests.** Product code, in
`compatibility/test-runner`:

| Part | What it is | New code |
|---|---|---|
| Options | `PureText.ENGINE_TESTS` as the plan style; `NoEdge.NONE`: nothing is recorded, there is no referee | None |
| Run hook | The compatibility host forms, and no appeal heard. It is `NoEdgeRun` with the forms as its one parameter | About ten lines in `testexec/NoEdgeRun` |
| Door | `UpstreamTestBodies.admitted`, as the corpus uses | None |
| The forms | `CompiledPureHostForms` moves from the harness to the product side | A move of 57 lines |
| The audience itself | One small class giving the three together | About forty lines |

The harness keeps `Appeals`, `AppealRun`, `SqlTextRuns`, `PlannedAppeals`, `AppealJson`, `CompatEdge`,
`EdgeCodec`, `RawLedger`, `RefereeLoad`, `EffectTexts` and `SqlReplayReferee` whole, and its corpus audience builds
on the same door and the same forms.

**A user's assert on SQL text needs no new rule.** A legend-engine test that compares generated SQL with a golden
text cannot pass on lite, which never promises upstream's SQL text. **read** (`testplan/EngineTextGates`,
`database/PlanStyle.judgesEngineText`): a style that does not judge engine text sends such an assert down the
ordinary path, where "its upstream text native is refused by name at lowering". That is the product's answer
today, and after slice S3 it is the answer of the product's legend-engine style too (S3 gives the SQL-text arm to
the harness's styles). So a user sees a refusal that names the rule, not a diff of two SQL texts.

**The service test runner needs nothing from the harness.** **read** (`ServiceTestRunner`, lines 286 to 290): it
already runs a service's tests with `NoEdgeRun.NONE` and `ExecuteOptions.NONE`. Whether a legend-engine service
test should run under lite's rules, as it does, or under the new audience is a question the door's builder will
meet; it is not step 9's.

**What this does to slice S3.** Item 5 (the run hook splits) becomes: `CompiledPureHostForms` moves to the product
side; `NoEdgeRun` takes the forms; the new audience is written. Nothing in `Appeals` changes.
