# Independent audit: product fixes A1 and A2 (branch claude/product-fixes-f4703r)

Base `origin/main` 837c14a5; commits 7869f69f (A2), 74b31596 (A1), 9cd2eee3 (record). Read-only. No Bazel run was made
by this audit: every "proven" below is by reading code or the pinned upstream sources; claims about test results are
the worker's runs, not re-run here.

## Verdict

**Land after fixes and after the user's word on the held pins.** Both root causes are real, both fixes are in the
right layer, and the answers they give are Pure's (and, for A2 and the date window, legend-engine's goldens too). Code
correctness: no blocking defect found. What blocks landing is process: two targets are red on purpose (the 10 held pin
rows) and need the user's word. Four SHOULD-KNOWs should be settled first, the most important being whether the A2
root cause (a navigated read typed `[1]`) is still present on the embedded route that A1's own test uses.

## MUST-KNOW

M1. **`//spec:lean_sql_corpus_duckdb` and `_h2` are red on the branch by design** (FIXES.md "Up: 10 corpus rows
HELD"). AGENTS.md: SQL-size pins only go down; up only on the user's word. The branch cannot land until the user rules
on the 10 rows. My read of each row is below (all 10 are caused by a now-correct answer; none is avoidable without
losing correctness, one could be made cheaper).

## SHOULD-KNOW

S1. **The A2 root cause may survive on other substitution routes, including A1's own test.**
`Substitution.mayHoldNoValueAsTyped` is applied only to the two `pathOf` routes (`Substitution.java` ~1992-1996:
`rewritePath`, `rewriteMultiHop`). `rewriteHeadProp`, the legacy-local-property arm and `hoistedRewriteArms` are
unchanged. Evidence it matters (by reading, not run): A1's corpus test writes
`$x.product.productDescription($date).description->toOne()`, and the record's SQL after the fix grows by +69 chars,
exactly the date window, with no `toOne()` check; yet in `tdsContains` the same kind of navigated `[0..1]` read now
draws a `CASE WHEN ... IS NULL THEN error(...)`. If the embedded read is still typed `[1]` after resolution, then
`!($x.product.productDescription(d).description->startsWith('W'))` would still drop rows. Ask: add an embedded-route
case under `!` and a `toOne()` case to `EmptySideOrderingTest` / `DatedEmbeddedPropertyTest` and run them.

S2. **A1's seeded test does not "now give Pure's answer".** In the seeds (`round3/item7.seeds`) product 2238011724 has
no `ProductDescription` row. Pure's `toOne()` raises on `[]` (legend-pure
`grammar/functions/lang/cast/toOne.pure:23-37`: "both `[]->toOne()` and ... raise"). So Pure's answer for that test
is an error; legend-engine's golden gives `2238011724|:abc|40`. The spike's DIAGNOSIS §1(d) ("Pure gives the golden's
3 rows") and FIXES.md's "The two seeded tests (A1, A2) now give Pure's answer" are wrong on this point. The version
filter part is right. Lite, per S1, likely gives legend-engine's row. Either this is S1's defect, or it is a
departure from Pure that the upstream-fidelity tenet says must be posted and ledgered.

S3. **A known wrong answer is left behind (pre-existing), recorded only in FIXES.md.** For
`$o.product(%d1).productDescription(%d2)` (or a hop carrying a propagated root date), lite stamps the embedded join by
the hop's date (`NavMaterializer.java:296-300`: the new step runs only when `slotCtx.isEmpty()`;
`filterMilestonedJoinTargets` ignores chain specs). Pure uses the explicit `%d2`: the generated qualified property is
`prop(td:Date[1]){$this.propAllVersions->filter(v| $v.businessDate->eq($td))}` (legend-pure
`MilestoningStereotypeEnum.java:223`), independent of the source's date. Not a regression, but a wrong answer: it
belongs on a standing list (step 8's BURNDOWN or the corpus themes), not only in a dated record.

S4. **The ordering's empty-side form is a second copy, outside the equality ledger, beside a surviving old form.**
`NullSemantics.orderedAsPure` (`NullSemantics.java:83-95`) repeats the last branch of `Equalities.emptySidesAsPure`
(`Equalities.java:52-69`: positive -> as written; one side may be empty -> `COALESCE(cmp, FALSE)`), in a file
`OneEqualityLedgerTest` does not count (its `COMPARISON_CODE` lists `Equalities.java` but not `NullSemantics.java`).
The ledger's number is unchanged only because `Equalities.java` changed by a modifier (0 lines). It does reuse the one
place for positions (`Lowerer.written`, `positiveConditions`) and `Equalities.mayHoldNoValue`, so it is not a third
comparison code in the AGENTS.md sense. But the same Pure body (`$x->isNotEmpty() && ...`) now has two SQL forms:
`orderedAsPure` for `< <= > >= startsWith endsWith`, and the old `optionalOperandGuards` (in every position, operand
written twice) for `string::contains` of `[0..1]` (`EqMember.java:128`, whose comment still says "same guard as
startsWith/endsWith"), `between` (`Scalars.java:823-835`), the `###Relational` shims and verbatim positions. Suggest:
one helper in `Equalities` ("false where one side may be empty") called by both, and either move `contains`/`between`
onto it or record why not.

S5. **The binding case in theme N needs a register row put to the user, not "if".** I agree with the analysis
(read: `relation/tests.pure:179-198`, stereotype `test.AlloyOnly`; data `relationMappingSetup.pure:1211-1217`;
`personFunctionWithProject` filters `age > 25`, `:1020-1031`). Pure gives `Fabrice,Oliver`; legend-engine expects
`Fabrice,TDSNull` and `Oliver,Fabrice`, which only outer-row binding of `$e.age` explains. AGENTS.md: "A divergence
that is not a row is a defect; a row the user did not rule is a defect too."

S6. **"0 verdicts moved" covers less than it sounds.** Sound for what was run (core, corpus DuckDB and H2, PCT DuckDB,
PCT channel B on DuckDB, both guard targets), per the worker's runs. But: (a) the corpus cannot see either fix (the
two tests are empty-to-empty there); the core tests carry the proof. (b) Not run: PCT channel A on H2 and Postgres (CI
lanes), the database lanes (the change rewrites every dialect's ordering in value positions and drops the guard in
filters; MongoDB's dialect test text changed, and its plan test is a manual lane), and the stress corpus. AGENTS.md
asks for every database lane on a major change.

S7. **Register row S40 is now stale.** It says a filter renders `x IS NOT NULL AND x > 30` and a value gives the
guard's false. Filters now write the bare `x > 30` and values `COALESCE(x > 30, FALSE)`; the answers are unchanged.

## A2: root cause and fix

- **Root cause: confirmed by reading.** `Substitution.rewrite` replaced a navigated path by the target's mapped read,
  typed by the target class's own property (`[1]`), dropping the typer's `[0..1]`. Both the old guard
  (`optionalOperandGuards`, reads the operand's multiplicity) and the equality's rule (`Equalities.mayHoldNoValue`)
  then saw `[1]`. The spike's golden (`not ("intermediate_0".link is not null and ... > 0)`) agrees with Pure.
- **Right layer: yes.** `mayHoldNoValueAsTyped` (`Substitution.java` ~2483-2492) copies the original node's
  multiplicity; it derives nothing. It only lowers a bound from 1 to 0 when the typer said exactly `[0..1]` and the read
  says exactly `[1]`. Invariant 1 (the typer is the one source of types) favours it. Nit: the new javadoc was pasted
  below `rewritePath`'s one-line javadoc, so `rewritePath` lost its doc (two javadocs in a row).
- **Side effects of keeping `[0..1]`:** every lowering that reads the multiplicity now sees the truth.
  - `toOne()` now checks (tdsContains growth). Pure raises on `[]`; legend-pure `TDSRow.getString` is declared
    `String[1]` (legend-engine `core/pure/tds/tds.pure:81`), so an empty cell is no value in Pure either. Correct.
  - `==` of two navigated `[0..1]` sides becomes null-safe. In the corpus (legend-engine's door, in a store query) this
    comes from `Equalities.nullArms` (`Equalities.java:963-969`, legend-engine's `nullSafeEqualsOperation`), not from
    `emptySidesAsPure` as FIXES.md says. Either way it is right: legend-engine's own goldens write `is not distinct
    from` for these tests (read: `testUnion.pure:236-241`; functionvariables'
    `testVariableReferenceWithNestedFilterMultiple`). NOTE: on Postgres, `IS NOT DISTINCT FROM` in a join cannot use a
    hash join; a performance point only.
  - Aggregates take `[*]` inputs from the typer; not affected. User joins: as `==` above.
- **Moved SQL texts: correct by reading.** Core and corpus rows only go down (filters drop the guard; positive
  conditions are where "no value" equals false). Postgres test: `WHERE "t0".qty > 10`, right in a filter. MongoDB test:
  the `$match` keeps D7's `$let` guard, which yields null for a missing value, so the row is still dropped.

## NullSemantics.orderedAsPure

- **Pure, read in the pinned sources:** every `[0..1]` overload of `greaterThan`, `greaterThanEqual`, `lessThan`,
  `lessThanEqual` (Number, Date, String, Boolean) is `$x->isNotEmpty() && ...` (legend-pure
  `grammar/functions/boolean/inequality/*.pure`, e.g. `greaterThan.pure:65-177`; 24 such bodies in lessThan and
  lessThanEqual). legend-engine's `startsWith`/`endsWith(String[0..1], String[1])` are the same
  (`core/pure/corefunctions/stringExtension.pure:26-34`); legend-pure has only the `[1]` natives. So an empty side is
  false in all four orderings and both string functions, and `COALESCE(cmp, FALSE)` is right, including when both
  sides are empty (false, unlike `==`).
- **Positions: the same as the equality's.** `countPositive` now marks orderings too (`Lowerer.java:358-366`), through
  `&&`/`||` only; `!`, `forAll` and list `filter` lambdas are not positive; `exists`/`find` are. A node shared with a
  non-positive place is guarded (`countPlaces`). A positive condition can only be wrapped if it is lowered outside
  `asCondition` (harmless: same answer, more SQL). A negated one cannot be left bare unless its side is typed `[1]`,
  which is S1's question. `Scalars.lower` has one caller, `Lowerer.written` (`Lowerer.java:399`), so no path skips it.
- **Verbatim positions:** `verbatimEquality` is set for filters stamped `CORRELATION` (`Lowerer.java:2515-2516`) and
  resolver-synthesized join conditions (`Lowerer.java:3268-3270`), i.e. the mapping's own definitions. Keeping
  `optionalOperandGuards` there is semantically right in every position (it is the overload body) and unchanged from
  `main`; only costlier. The `###Relational` dynaFunction shims (`AT_LEGEND_LITE_LESS_THAN` etc.) are not in
  `ORDERINGS` and keep it too (`Scalars.java:126-143`).
- **Doors:** legend-pure's and legend-engine's orderings share one `...AsWritten` function per ordering
  (`Comparisons.java:100-107`), in `ORDERINGS`, whose rule is lite's (`AsWritten.java:60-63`). Both doors get the new
  form; legend-engine's golden writes the same meaning, so no new difference.
- NOTE: `orderedAsPure` returns its input unchanged when the SQL is not a two-argument call. Today every ordering rule
  returns one, but a silent pass-through is the shape invariant 4 warns about; a throw would be safer.

## A1: root cause and fix

- **Root cause: confirmed by reading.** At the root, `applyJoinTemporalFilters` returned early when the root has no
  context and no class navigation, before reading a dated embedded head's mid slot. One hop deep,
  `stampSlotTargets` with an empty hop context returned the pipeline untouched (`NavMaterializer.java:559-566`).
- **Fix: correct and contained.** The early return now continues when a mid chain has a spec; with root `NONE`,
  `stampByOwnBlocks` stamps nothing else. `stampDatedEmbeddedHeads` reruns the root's own rule over the target with the
  chain's specs re-keyed; the replaced call did nothing in that branch, so it is a pure addition.
- **Window:** `from_z <= d AND thru_z > d`, in the LEFT JOIN's ON (keeps the left row). legend-engine's golden for the
  same test writes `from_z <= '2021-01-01' and thru_z > '2021-01-01'` (read: `aggregationAware/test/rewrite/
  objectGroupBy.pure`, the test's `assertEqualsH2Compatible`). Matches.
- **Gap:** see S3. NOTE: a range or sweep spec on a dated embedded head under a non-temporal root used to return every
  version silently; it now reaches the existing `NotImplementedException` (`TemporalFrame.java`, the mid-chain branch).
  Better, and possibly a refusal where there was an answer.
- NOTE: only the root and one hop are tested; two hops deep is untested.

## The tests

- Expected values checked against the seeds and Pure, by hand: `EmptySideOrderingTest` (OT rows 1/2/3, PT 3, MT 1->3
  and 3->999) gives `[2,3]` under every `!`, `[1]` in every positive filter, `true/false/false` as values, and
  `false/true/true` for `!(... > 0)` as a value. All match Pure's bodies above. One case leans on data that breaks the
  model (`Q.id: Integer[1]` with no value for row 3, via `@MP`); its expectation is still the only sensible one.
  `DatedEmbeddedPropertyTest`: 2021-01-01 -> `Widget v2, Gadget, null`; 2016-06-01 -> `Widget v1, Gadget, null`;
  groupBy counts 1 each. Correct.
- "Fail on main": by reading the mechanism, every navigated A2 case and every A1 case fails on `main` (the plain
  optional-column cases pass there; each test is one `assertEquals` over all cases, so it fails). Not re-run.
- Gap: neither test pins `toOne()`, an embedded-route ordering under `!`, or a `contains`/`between` under `!` (S1, S4).

## The 10 held pin rows (each caused by a now-correct answer)

| Family | Cause | Avoidable? |
|---|---|---|
| objectGroupBy +69/+73 | A1's date window itself; legend-engine's golden carries it | No |
| tdsContains +420/+490 | `toOne()` now checked on a `[0..1]` read | Not without dropping Pure's raise; could be cheaper (the same expression is checked twice, once per `toOne()` written) |
| resultSourcing +21 | null-safe `==` of two `[0..1]` sides | No; legend-engine's golden family writes `is not distinct from` |
| mapping::union +21 | same | No; golden `testUnion.pure:240` writes it |
| functionvariables +63 | same | No; golden writes it |

## Theme N spot-checks

- `testProjectThroughAsso` (`testUnion.pure:85-95`) and `testChainedUnions` (`:361-371`): each has a bare
  `assert($result2->meta::relational::mapping::sql()->contains('union_gen_source_pk_0'))` after row asserts that
  compare values. Confirmed: SQL-text asserts, not answers.
- `testMixedMappingWithFilterInProject`: see S5. Agree it is legend-engine's departure.

## NOTEs (small)

- Stale comments: `Scalars.java:220-223` (the `not` rule says null tolerance lives in `optionalOperandGuards`),
  `EqMember.java:121-126`, `Lowerer.countPositive`'s and `asCondition`'s javadoc ("the equalities").
- The record says the null-safe equality in rows 3 to 5 comes from `emptySidesAsPure`; in the corpus it is
  `nullArms` (legend-engine's rule). Same answer.
