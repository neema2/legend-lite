# 2026-09-29 — Rebuild rev H3: the tractability audit; every W0.6 push dry-run and specified; the plan re-cut

**What.** The user asked for a final audit that the plan is tractable and implementable. Five read-only reviewers checked
rev H2 at `34c49baad` against the code (`docs/plan-audit-2026-09-26/tractability-2026-09-29/`, synthesis in its README):
W0.6 pushes 1–3 and 3–6 mentally implemented against the real types and call sites, every test case re-derived; every
W0/W1 item checked for the tools it assumes; W2–W7 checked for ordering, decomposition and decidable checkpoints; a
mechanical consistency sweep (52 findings). Main outcomes, all folded into plan rev H3 and the homework README's new
"Push list": W0.6 is 13 fully specified pushes (the let-scope push decided as the Barendregt convention at the lowering
boundary, E1; renaming without a counter, E2; both channels of the head-match defect, E3; the equality-kind node pulled
forward for ModelJoin/XStore conditions, E4; the `###` import leak as its own push, E6); three new suspects (MatchFold's
arm choice and `extraParam`, MatchChecker's parameter name); W1's missing tools named (a fixture mutator, an engine
`RowsMain`, an Error Prone check spike, a pure negative-corpus spike), W1.10b's TLP formula corrected to Pure's two-valued
logic, W1.8 moved to W5.0; W2.3a split into ten pushes, W3.3 given a shadow period, W4.3 a step 0 and row-based gates for
steps 6–9, W3.7 made runnable before W3.6 with a C3a, C4 given a rule; sizes re-cut to ≈127–202 sessions (the first week
suggests the low end); a glossary in §0; the ResolvedExpr note, TENET_CHARTER C6.2a, the register, `AGENTS.md`,
`reasons.tsv` and IN_FLIGHT corrected.

**Gate.** Documents plus one test resource (`reasons.tsv` owners); `bazel test //...` and `//tools/deps:all` green
(summary lines in the commit's chain run). **Cost:** five reviewer agents (~1.1M tokens), one session's synthesis.
