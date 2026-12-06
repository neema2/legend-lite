# PR #151: the independent pre-landing audit

2026-12-06. Subject: `837c14a5...71331562`. I read the code with git and grep only: no Bazel, no edits. Each claim is marked **read** (checked at the line given) or **inferred**.

## Verdict: land after fixes

There is one blocking finding. It is mechanical, but it turns two CI lanes red on every operating system.

## BLOCKING

**B1. The edge golden net's corpus ledgers are stale.**

- **What changed.** `RefereeVerify.head` now adds `" (and N more; all N rows' sha256 sum …)"` when more than 5 rows differ (`RefereeVerify.java:1255-1273`, commit 33664f11) **read**.
- **How it reaches a golden.** `JudgeLedger.message` writes each FAIL row's whole reason (`JudgeLedger.java:81-84`) **read**. `spec/BUILD.bazel:806-816` diffs those rows against `spec/src/test/resources/edge/corpus_{duckdb,h2}_host_judge-host.tsv`, in tests that belong to `//gates:corpus_duckdb` and `corpus_h2` (`gates/BUILD.bazel:264,274`). Those are CI lanes on all three operating systems (`gates-run.yml:58-59`) **read**.
- **The evidence.**
  - The branch's accepted pins carry the digest for testHashFunctions and testToSQLStringForTDSStringJoin on both lanes **read**.
  - The goldens still hold main's text, with no `sha256 sum` anywhere: duckdb lines 1076 and 1092, h2 lines 952 and 968 **read**.
  - The PR touches nothing under `spec/src/test/resources/edge/` **read**.
  - testToSQLStringSplitPart, and any FAIL row whose text changed through `ours`, the population `Unverifiable` or `unmappableOrder`, may move too **inferred**.
- **Why nothing caught it.** Every recorded round ran `//spec:corpus_*`, never `//gates:corpus_*` (`BUILD.md:318, 332-338`) **read**.
- **Why it blocks.** CI goes red on every operating system. The diff test's own message calls such a move a regression unless it is ruled.
- **The smallest fix.**
  1. Run `bazel run //spec:update_edge_corpus`, citing the honest-verdicts ruling and audit-BUILD S4.
  2. Check in the diff that only message text moved; the verdict column must stay main's.
  3. Run `//gates:corpus_duckdb //gates:corpus_h2`.
- **For the orchestrator.** Confirm that a move of failure text only counts as "ruled" under the edge net's rule.

## CI-platform risks

- **`//gates:edge_net` was never run.** It is a CI lane (`gates/BUILD.bazel:470`), and no recorded round includes it **read**.
  - `IdentityPins.ByValue` (`IdentityPins.java:81`) is not a `TestCase`, so JUnit 3's runner describes it as a suite with no children.
  - The inner test should reach the vintage engine as a dynamically registered test under the same method name. If so, `duckdb_essential_outcomes.tsv:100,141` (`SUCCESSFUL`) holds **inferred**.
  - Run `//gates:edge_net` before landing.
- **Whole pins were captured on Linux only.** No row of `whole-failures.tsv` (324 rows) or of channel B's rewritten rows carries a libm-sensitive float, a path or a timing, checked against the PCT edge overlays for macOS and Windows **read**.
- **The new unwitnessed rosters.** The corpus macOS overlay's 5 tests are in neither roster, so that measured file will not flip on macOS **read**.
- **Line endings.** `.gitattributes` sets eol=lf, and `pinnedMessage` folds CR/LF (`MinimalCorpusTest.java:950`) **read**.

## FOLLOW-UPS

1. **No register row covers ruling 1's split.** lite and legend-pure answer the text (a per-dialect CAST) where legend-engine answers the value. The Boolean `"true"`/`"false"` and the binary refusal have no row either. S471-S477 cover only the 7 departures **read** (grep of SEMANTICS_REGISTER).
2. **The node's type and its callee disagree.** `EditionRules.puresOwn` (`:188`) inverts the new rows (`EngineEditionRows.java:87,92`). Outside a store query, a generic `typeAsDeclared` therefore becomes the String overload while the node keeps its numeric type. That is an invariant-1 smell, held only by `DeclaredTextEditionsTest` and the Scalars comment **read**.
3. **TypedCast's record equality now includes `function`** (`TypedCast.java:25-26`). A structural merge of `cast` with `to` can stop merging; no test moved **inferred**.
4. **The stale-pin check is per suite.** `WholeFailures` misses a pin naming a test that moved to another suite **read**.
5. **Open notes from the earlier audits.** 1b, 1c, 1f and Part 5's tie order are still open, and the PR lists them **read**.
6. **`NotPinnedYet`'s 9 lanes still match by fragment** (named, shrink-only) **read**.
7. **The heavy session's results are not in the PR yet**: channel B twice, duckdb-lite and door parity **read**.

## What I verified

**Nothing is looser than main.**
- `ours` (`RefereeVerify.java:420`) only adds mismatches **read**.
- The population `Unverifiable` (`:894`) leads to DECLINED, which fails the assert (`SqlTextRuns`) **read**.
- `unknownType` throws **read**.
- UNWITNESSED takes only a PASS (`MinimalCorpus.java:705`) **read**.
- The S193 witness (`MinimalCorpusTest.java:964`) is stricter than main's fragment **read**.

**The edition rule.**
- `Typer.java:1141` reads only `doorsOwn`'s result; the rows are data **read**.
- I found no edition read outside `compiler.spec` **read**.
- `CastChecker.declaredText` (`:102`) casts to text, spells a Boolean with `toString` and refuses binary by name (`:122`) **read**.

**The earlier audits' items are closed in the code.**
- **audit-BUILD:**
  - M1 was ruled (items 8 and 17), with both overloads **read**.
  - S1 to S5 are closed **read**: the Boolean and binary arms are tested; the population is spelled by `ours`; the parser floor has its dated lines; S4's digest is in (it causes B1); our SQL appears only in the S193 `actual:` form.
  - 7c and 7d are closed **read**: the comments, and `ReturnedInstances` as a ThreadLocal Optional.
- **audit-FIXES:**
  - M1: the lane comes from `Harness.PCT_CASES` (`WholeFailures.java:62`) **read**.
  - S1: the H2 tail regex is in place (`:51`) **read**.
  - S2: `castIsItsOwnFunction` is read once **read**.
  - S3, S5 and S6 are closed **read**.
  - The three-argument `judge` is deleted **read**.
- **audit-FOLD:** C1 to C3 are closed **read**. Follow-up 1 is pinned by a test, not removed **read**.

**Pins moved only as claimed.**
- `NOT_UPSTREAM_MAX` 181 → 183 and the parser floor 3,416 → 3,435 have dated lines **read**.
- `Form` 228 → 230 is in a generated file **read**.
- The fail rosters are main's **read**.
- The ledger files (CoreContract, OneEquality, JavaEval, OneSeam) are untouched **read**; I did not recount them **inferred**.
