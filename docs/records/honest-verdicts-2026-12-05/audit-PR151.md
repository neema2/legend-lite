# PR #151: the independent pre-landing audit (xhigh, 2026-12-06)
Subject 837c14a5...71331562. Read with git and grep only; no Bazel run, nothing edited.
Verdict: land after fixes.
BLOCKING
B1. The edge golden net's corpus ledgers are stale. RefereeVerify.head now appends " (and N more; all N rows' sha256 sum …)" when more than 5 rows differ (RefereeVerify.java:1255-1273, commit 33664f11). JudgeLedger.message writes the whole reason into each FAIL row (JudgeLedger.java:81-84). spec/BUILD.bazel:806-816 diffs those rows against spec/src/test/resources/edge/corpus_{duckdb,h2}_host_judge-host.tsv, in //gates:corpus_duckdb and corpus_h2 (gates/BUILD.bazel:264,274), CI lanes on Linux, macOS and Windows. The goldens hold main's text (duckdb lines 1076 and 1092, h2 lines 952 and 968). Every recorded round ran //spec:corpus_*, never //gates:corpus_*. Fix: bazel run //spec:update_edge_corpus, read the diff (message text only, verdict column as on main), run //gates:corpus_duckdb //gates:corpus_h2.
CI-PLATFORM RISKS
- //gates:edge_net was never run. IdentityPins.ByValue (IdentityPins.java:81) is not a TestCase; if the inner test reaches the vintage engine under the same method name, duckdb_essential_outcomes.tsv:100,141 (SUCCESSFUL) still holds (inferred). Run it before landing.
- The whole pins were captured on Linux only; the 324 rows of whole-failures.tsv and channel B's rewritten rows, checked against the PCT edge overlays for macOS and Windows, carry no float, path or timing that depends on the platform (read).
- None of the 5 tests in the corpus macOS overlay is in either unwitnessed roster (read).
- .gitattributes sets eol=lf, and pinnedMessage folds CR/LF (MinimalCorpusTest.java:950) (read).
FOLLOW-UPS
1. No register row covers ruling 1's split (lite and legend-pure answer the text, legend-engine the value), nor the Boolean "true"/"false" and the binary refusal. S471-S477 cover only the 7 departures.
2. EditionRules.puresOwn (:188) inverts the new rows (EngineEditionRows.java:87,92): outside a store query a generic typeAsDeclared becomes the String overload while the node keeps its numeric type; held only by DeclaredTextEditionsTest and the Scalars comment.
3. TypedCast's record equality now includes function (TypedCast.java:25-26): a structural merge of cast with to can stop merging; no test moved (inferred).
4. WholeFailures' stale-pin check is per suite: it misses a pin naming a test that moved to another suite.
5. The earlier audits' notes 1b, 1c, 1f and Part 5's tie order are still open; the PR lists them.
6. NotPinnedYet's 9 lanes still match by fragment (named, shrink-only).
7. The heavy session's results are not in the PR yet.
VERIFIED (read)
Nothing is looser than main: ours (RefereeVerify:420) only adds mismatches; the population Unverifiable (:894) leads to DECLINED, which fails the assert; unknownType throws; UNWITNESSED applies only to a PASS (MinimalCorpus:705); the S193 witness (MinimalCorpusTest:964) is stricter than main's fragment check. The edition rule: Typer:1141 reads only doorsOwn's result; no edition read outside compiler.spec; CastChecker.declaredText (:102) casts to text, spells a Boolean with toString, refuses binary by name (:122). The earlier audits' items (audit-BUILD M1, S1-S5, 7c, 7d; audit-FIXES M1, S1, S2, S3, S5, S6; audit-FOLD C1-C3) are closed in the code. Pins moved only as claimed: NOT_UPSTREAM_MAX 181 → 183 and the parser floor 3,416 → 3,435 with dated lines; Form 228 → 230 in a generated file; the fail rosters match main; the ledger files (CoreContract, OneEquality, JavaEval, OneSeam) untouched.
