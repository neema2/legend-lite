# Budget decision, 2026-08-10 — gate 8 grew by ~100s

**Four `parser-equivalence` test classes were in no gate and no workflow**, including the
two that pin the programme's flagship claims. All four now run in gate 8.

| class | time | pins |
|---|---:|---|
| `ViewFilterParityTest` | 0.8s | view-filter shapes |
| `CorpusSweepTest` | ~40s | THE consolidated sweep (2026-08-12): whole-document parity + SPI seam + dialect quarantine + leniency classification — absorbs the deleted `PmcdEquivalenceTest`/`StrictDialectParityTest`/`LeniencyCatalogTest` |

> **A measurement warning, learned the hard way.** My first timing put
> `StrictDialectParityTest` at **722s** and I nearly recorded it as unaffordable. It was a
> slept/preempted run — precisely the failure mode this file documents below. Re-measured
> under `caffeinate -dims` it is **34s, 21× faster**. **Never time a gate on this machine
> without `caffeinate`, and treat any outlier as suspect before treating it as data.**

The chain moves **324s → ~424s (7.1 min)**, over the 330s ceiling. Per this file's own
rule that is recorded, not absorbed. Three ways to settle it, all explicit human decisions:

1. **Raise the ceiling to ~430s.** These four gate claims that were previously enforced by
   nothing automated — `DEEP_AUDIT_HANDOFF.md` calls `PmcdEquivalenceTest` "the audit's
   strongest regression net", and it ran in no gate at all.
2. **Take the cut this file already nominates** — gate 5 (41s, the same sweep as gate 4
   against a second backend, scoreboard not written) → ~383s.
3. **Split the chain**: the fast seven on every push, the four heavy parity tests
   pre-push/nightly. Riskier — a gate that runs less often is a gate that catches less.
