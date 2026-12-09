# 2026-10-06 — Build rebuild Phase 3: one table decides, by function id; overloads ranked as legend-pure ranks them

**Landed 2026-10-09 as 1e4a2bd40** (branch `build/phase3`, the five commits of 2026-10-06/07 rebased onto main at 1c05e2946 plus
two rebase fix-ups; run 38000346579, full gate.yml on all platforms: green on every job on the first attempt of the re-pinned tip (50 jobs run, the dispatch's summary job skipped as always)). The rebase (231 commits behind main
when it started, over the erased TDS row, W1.5, W0.8, D24, the protocol program's legs 2 and 3, the dialect writer and the
execution plan's landings) conflicted only in the generated claims, the parser ratchet, the ledger and its anchor test,
GATES and the compiler plan; the code auto-merged. Fix-ups: the claims re-made by `//core:update_generated`;
parser-equivalence's `own_corpus.matched` re-measured 2,746 -> 2,751 (the branch's tests carry Pure text that joined the
own corpus); the anchor test merged by hand (PARK-5 to PARK-14 beside main's PARK-15 to PARK-18, 21 rows, 21 anchors);
the identity guard's NAME_CUTTING pin follows the count, 105 -> 106 (the protocol program's `PersistenceReader.kindOf`
splits a wire-type key at ':', not a function name). Judged again on that main: core's 24 test targets, the guardrails,
the census and spec's tests 28 of 28; the DuckDB and H2 corpus lanes with every roster and register equal to main's
committed ones, the reference lane's committed golden equal to the measured report, the four PCT lanes, 30 of 30; the
local gate 317 of 319 with the two misses the known load timeouts (`saved_queries_test`, `studio:demo_test`), both green
alone; the first full run (37998534859) was green on 48 jobs and red on the two parser-equivalence jobs, the own-corpus parity's exact pins moved by the audit fix B1's test (a `FunctionDefinition<{->Integer[*]}>` parameter: `PURE-DIALECT-function-types` 18 -> 19, `CompileFunctionTest` 5 -> 6), re-pinned with review in 1e4a2bd40. No render census: Phase 3 changes which declaration a call binds to, which the rosters, the reference lane and
PCT would show before any SQL text could move. PARK-5 lands recorded (the user's option (a), 2026-10-07); its fix is L7,
ruled 2026-10-09 to run right after Phase 3b (`COLD_READ_2026_10_09.md` F1).

The plan: `docs/REBUILD_PROGRAM_2026_10_06.md` (plan branch), Phase 3; the pre-experiment:
`docs/build-inventory/manifest-world/experiments/phase3-ranking/README.md`.

1. **Ranking** (`compiler/spec/FunctionMatch.java`, a port of m3's `FunctionMatch`, `GenericTypeMatch`, `TypeMatch`,
   `MultiplicityMatch` and `C3Linearization`): the parameters' type matches left to right, then their multiplicity
   matches; the first difference decides. Two adaptations, each measured: `Any` ranks with the type parameters (legend-pure
   matches the calls in a lambda before their arguments are typed: `relation::in` over `collection::in` for
   `$d.col->in($rel)`, seen by running legend-pure itself), m3's literal order settling a remaining tie; a fit only a
   platform rule accepts (a relation into `TabularDataSet`) ranks after every real parent. The port's departures from m3
   are listed in `FunctionMatch`'s javadoc and recorded as `docs/PARKED_WORK_LEDGER.md` PARK-7 to PARK-10.
2. **Candidates by id**: every declaration at a name is a candidate, merged by function id; the PCT rule, the
   platform-owned list and `withoutPreludeShadows`' by-name drop are gone. A version of a function the platform declares
   with no row is refused (`Implementation.Reason.NO_ROW`); 27 versions got rows (`native-membership.tsv`): the 14 the
   OVERLOAD rows needed, the 12 Boolean comparisons PCT calls, and the corpus's `executeInDb(String, ConnectionStore)`
   (below). This reverses the 2026-10-05 entry's "the date `[1..*]` overloads stay out": legend-pure resolves 22 of the
   lane's calls to them. The unrowed versions are a shrink-only ratchet, 109.
3. **Forms, the legacy TDS functions, `agg` and the boot layer's versions by the names a call resolves to**
   (`ResolvedNames.form`, `TdsLegacy.matches`, `SystemMetamodel.shadows` by id). Two parts of the plan were done
   differently. The legacy TDS functions and `agg` were planned as implementation rows by function id; the platform's
   own world declares none of them, so a row has no id to key on, and they are read by resolved names, falling back to
   the spelling when nothing resolves: the rows move to Phase 4, when the default world declares them (PARK-11). About 12 (14 by a text count, to verify by id)
   upstream versions at the boot layer's 29 names (`resolvePrimaryKey`, `propertyMappingsByPropertyName`,
   `inferRelationalType`, ...) still run upstream's body (PARK-12, Phase 3b item 1).

**The reference lane moved, in the right direction** (golden re-blessed in this push, `bazel run
//spec:update_reference_lane`):

| line | before | step 1 | step 2 | step 3 | corpus fixes |
|---|---|---|---|---|---|
| our bodies FAILED | 1,508 | 1,508 | 1,490 | 1,471 | 1,469 |
| reference typed, we FAILED | 1,335 | 1,335 | 1,318 | 1,300 | 1,298 |
| AGREE | 73,103 | 73,176 | 73,977 | 74,578 | 74,586 |
| OVERLOAD | 745 | 672 | 58 | 58 | 58 |
| DRIFT | 32 | 32 | 0 | 0 | 0 |
| PACKAGE | 14 | 14 | 14 | 14 | 14 |
| PROPERTY_AS_CALL | 39 | 39 | 39 | 39 | 1 |
| ABSENT | 68,643 | 68,643 | 69,160 | 69,825 | 69,837 |
| EXTRA | 15,938 | 15,938 | 15,988 | 16,223 | 16,223 |

Step 1 fixed the class-hierarchy rows (`elementToPath` 32, `hasGeneratedMilestoningPropertyStereotype` 42); step 2 the
617 calls whose legend-pure overload the by-name drops removed (`isEmpty` 523 among them). ABSENT and EXTRA grow by the
form nodes and calls of the newly typed bodies. One new OVERLOAD class (`average` on `Number` against our `Integer`, 3
calls: legend-pure types the argument `Number`). Of the 58 left, most are argument typing (legend-pure types the
argument differently), two classes are not (`range`: a parse difference; `propertyMappingsByPropertyName`: the boot
layer's twin); Phase 3b reviews each for user impact and does not take on argument typing.

Bodies: 51 newly typed, 12 newly failing (the final golden against the one before Phase 3). Three newly failing were
on the removed platform-owned list and are typed for the first time (`executionPlan`, `router::execute`,
`loadCsvToDbTable(String, Table, ConnectionStore)`: the 4-argument `routeFunction` and the `loadCsvToDbTable` they
call are not loaded: `router_main.pure` is in the closure but drops because overloads in different files share one
import scope, a bug Phase 3b item 5b fixes). The rest call a name whose candidates grew and fail in typing: `getSignFunctions` (5
protocol versions; `Pair<Any,String>` where `Pair<Function<Any>,String>` is declared),
`extractMappingsFromFunctionDefinition`, `shouldStopFunctions`, `varToString` (multiplicity unions),
`flattenConcatenate` (no common supertype of `T` and `TabularDataSet`). legend-pure types them all; Phase 3b's census
covers them. (`testViewChainsWithBusinessDate`, failing after step 2, types again with the dot-call rule below.)

**The corpus, pass by pass.** The gate's corpus checks compare committed results and do not rerun the corpus; the six
passes, rerun against outputs built before Phase 3, found 4 tests the step-2 change broke (and the database passes,
which refuse to run after a host failure, empty). Fixed, and every result file of the six passes is now identical
(rosters, registers, ledgers, verdicts; the logs differ by timings, and the host passes' reflection rows renumber their
function ids):

- A dot call is a qualified-property expression in legend-pure: `toSQL(...).toSQLString($type)` reads `SQLResult`'s
  qualified property first, whatever functions share the name (`Typer`; before, a function of the call's arity won,
  and with every upstream version a candidate one existed). The reference lane's PROPERTY_AS_CALL 39 -> 1 is this rule.
- `StatementInline` leaves a call to overload resolution when a function it may name has a built-in (the relational
  `tds::join(..., String[1..*], String[1..*])` body spliced in where the join form owns `relation::join`, and its
  `intersection` was not loaded); step 2 had replaced that guard by the definition's own row alone.
- The corpus's own `executeInDb(String, ConnectionStore)` adapter gets a row: it joins `NativeFn`'s `executeInDb` family,
  whose arm reads the SQL only (unrowed versions 110 -> 109).

**The audit (2026-10-07, an independent agent at maximum effort): ready after fixes.** One blocker, fixed: a function
value ranked a function-typed parameter after a type parameter and after `Any` (`from(FunctionDefinition<{->T[m]}>,
Runtime)` lost to `from<T>(T[m], Runtime)`, so a program that compiled on main failed). legend-pure matches the carrier
classes first and the function types only as their type argument; `InferenceKernel.typeFit` now does the same
(`carrierFit`), and a pairing legend-pure rejects (a bare function type on one side, or a carrier the value's class
does not extend) ranks at the platform-rule distance; a function parameter's own type is measured as the covariant
one is (an enumeration generalizes `Enum`, a precise decimal `Decimal`). Three tests (`InferenceKernelTest` two, `CompileFunctionTest` one) fail on the old code and pass on the new.
The other findings: the typing cost and the double typing below are recorded, stale numbers and wording corrected here,
the port's departures listed, the pin comments' dated history restored, a refused version reported as "no row for",
not "walled body". After the fixes: core tests, guards, census and spec tests pass; the six passes are identical
again, every result file; the reference lane is byte-identical (no line moved); PCT 17 of 17. A second, short audit of
the fixes: ready after fixes, all applied. Local gate on the branch rebased on `f306bd698`: `//gates:local` green,
290 of 290.

**Recorded, not fixed (`docs/PARKED_WORK_LEDGER.md`, PARK-5 to PARK-14, each anchored by `ParkedWorkLedgerTest`):** a
call to a platform function is resolved again at every check from its spelling (PARK-5): typing on the eager corpus
compile 2,147 -> 2,533 ms (+18%), whole corpus passes 0 to 4% slower; that lookup is 19% of typing on main and 29%
after this phase. An argument typed more than once (PARK-6); `Any` with the type parameters (PARK-7); tie-breaks
legend-pure lacks (PARK-8); the platform-rule rank (PARK-9); unported ranking parts (PARK-10); the legacy TDS functions
by name (PARK-11, Phase 4); the boot layer's versions (PARK-12, Phase 3b); a debug trace (PARK-13); the dot-call
fallback (PARK-14). Whether PARK-5 is fixed before this phase lands is the user's decision.
