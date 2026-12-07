# PR #162: narrow audit of 9469f085 (the one main-code commit since the build audit at e9ab062c)

Filed verbatim (2026-12-07 ~04:50Z). An independent audit agent was given the commit and the rules, not the author's
conclusion. It read the code and ran nothing.

## Audit of 9469f085ea (PR #162, branch claude/build-g1-fallbacks-f4703r)

Read-only, no Bazel; the commit's measurements (69/69 green, PCT DuckDB 0/1,199 moved, both corpus rosters unchanged)
are taken as stated. Worktree removed.

### BLOCKERS
None.

### SHOULD-FIX

**1. F11's second site can refuse a body the planner never inlines in that form** (`UpstreamPrints.java:221`,
`:229-232`, `holdsAPrintAsPlanned`). The claim "the planner reads this same form and refuses it in the same words" is
false in general:
- The planner inlines with the splice hook and the stamp (`ProductStatements` uses `ResultEnvelopeSplice.hook(recorder)`
  with `stamp=true`; `BodyPlanner.inlinedSide` uses `stamp=true`); the door uses a plain `UserCallInliner` with no hook.
  The hook rewrites nodes before they are reduced (e.g. `sql($frame)`, `ResultEnvelopeSplice.sqlProducerCall`), so it
  can remove a user call the door's plain inliner would still inline.
- For the corpus, `Harness.java:39` runs `SqlTextAtTheDoor.marked(UpstreamPrints.marked(q))`: the print door runs
  first, then the SQL-text door replaces claimed root asserts (`assertSameSQL`) and rewrites an unclaimed
  `assertEqualsH2Compatible` to `assertEquals(upgraded, actual)` (`SqlTextAtTheDoor.java:152-158`). In both cases the
  planner never inlines the helper's body.
- Scenario: a corpus body ending in `assertEqualsH2Compatible(legacy, upgraded, $r->sql())` (a `TypedUserCall`
  answering Boolean, so `mayHoldAPrint` is true) whose helper body lite's type-checker refuses. On main the door
  answered "no print", the SQL-text door rewrote the statement, and the body was planned; now the body is refused,
  naming a function the plan never runs. Measured unreached today, so latent.
- Consequence: where the planner does inline the same form, main's `return false` hid nothing (the planner refused by
  name anyway); so this change is either a no-op or a false refusal. Either revert this site to main with a comment
  saying why it is not a fallback, or prove parity with a test that plans through the test door, and handle the door
  order.
- `aHelperTheInlinerRefusesAsPlannedIsRefusedByName` compares the door against the door's own call
  (`inlineBody(body, 0)`), not against the planner, so it cannot detect this.

**2. The F11 split leaves a silent fallback, deliberately and recorded.** `throughHelpers` (`:191-198`) catches every
`LegendCompileException`/`NotImplementedException`; when it does, the statement is kept and its final print is not
stripped, so lite's own text is judged against upstream's golden — breaking print-rule item 1. Identical to main and
documented as census F11 "Half", follow-up M; this meets the e9ab062c audit's minimum. The user should be told
plainly that the row is half done.

### NITs
- `UpstreamPrints.java:185`: the comment says "Only those two named refusals", but the catch covers both whole exception
  classes (main's wording).
- `PlanAllocations.java:73`, `:90`: the javadoc still says the call is null when "the chain does not render" — it now
  throws. `:111` says "engine-style render"; it is lite's render.
- `PlanAllocations.java:124`: the `DialectCapability` is wrapped without its cause (stack trace lost;
  `NotImplementedException` has only a String constructor). The class also changes, so readers keyed on
  `DialectCapability` (the F8 splitters in `VerdictBatch` and `HostSideBatching`, the sweep's UNSUPPORTED class) no
  longer see it. Measured unreached.
- `OpSeeds.java:256-267`: `declaredSuperClassFqns` still duplicates `KnowledgeLayer.superClassFqns`
  (`KnowledgeLayer.java:101-110`) loop for loop; the audit's duplication NIT is half fixed.
- `OpSeeds.java:216`: the comment says "a superclass", but the first class visited is the mapped class itself, which
  can also lack a declaration.
- `docs/GATES.md:22431` still names `activityOrNone`.
- The corpus is measured by roster (pass/fail) only; a failing body whose reason moved from a planner refusal to the
  door's would not show.

### VERIFIED FINE
- **Q1 (F10b):** the refusal names its cause in the dialect's own words. Activity rows are lazy (`LazyRows`,
  materialized by id in `ConstructedInstances`), so it fires only when activities are read. The eager reads
  (`ProductStatements.wholeResult:257`, the `relationalActivitySql` splice reads) already failed or fell through to rows
  on null, so only the message or place of failure changes. The silent `$r.activities->size()` = 0 is gone. "Reached
  zero times" is plausible by construction (the activity is the same render the statement itself sends).
- **Q2:** no new default, catch or fallback beyond main; the first-site catch was restored on purpose, and the `OpSeeds`
  skip was already there.
- **Q3:** the split is coherent: the first-site catch is reached only after the planner's form inlined without refusal,
  so it never swallows a refusal the planner would raise. Still a duplicated decision (two inlinings, two `marksAPrint`
  calls that can disagree; where they do, main's behaviour applies silently).
- **Q4:** the throw at `MetamodelSeeds.java:714` is unreachable for any model, valid or tolerant: the extent is
  `model.classes()` plus `Pure.allNativeClasses()`, and `findClassDefinition` looks in the native index first, then the
  same `model` index; `PureModelContext` is the only `ModelContext`. `rawClassName` is identical to the old
  `NameRef`/`Generic` code.
- **Q5:** `CatalogListsUncompiledClassTest` test 1 fails if `classOrNull` is restored (no (B,x)/(B,y) rows; owner
  null). `ActivityRefusalTest` test 1 fails if the null return is restored. `UpstreamPrintsTest` test 1 fails if main's
  `return false` is restored; test 2 fails if e9ab062c's first-site propagation is restored. All four new tests are
  picked up by globs.
- **Q6:** `LL_TMP_DEBUG` 4 -> 3 equals the measure (`StoreResolver`, `Anchors`, `ObservabilityGuardrailTest`'s literal);
  dated 2026-12-07, names F10b. No other pin, ceiling or ledger changed.
- **Q7:** no new hook, flag, call site or "what am I" method; `activityOrRefused` is the renamed helper with the same
  one caller.
- **The keyed-region activity text:** unchanged and not made worse; `sent()` still uses `renderStatement(...).sql()`, a
  keyed region renders its template without throwing, so F10b neither catches nor fixes it.
- **The e9ab062c audit's findings:** SF1 (tests) fixed. SF2 addressed at the minimum (comment, record, census, a test),
  not by wording the refusal as the door's. SF3 (PCT channel B not run) run, by the commit's claim. NITs: the `OpSeeds`
  comment, the unreachable `continue` and the census label fixed; the duplicated helper half fixed.

**Verdict: land after fixes.**
