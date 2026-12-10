# 2026-09-25 — Regression caught late: a refused body minted as a native node; the corpus gets a per-test ceiling

**What happened.** The audit burn (c5caddd3b) changed the call-node mint to decide "by the row
alone": any declaration whose row was not `Body` became a native node. A bodied declaration the
platform REFUSES (the corpus's walled SQL-printer bodies, `Refused` rows) had been a user call that
the inliner refused by reading the row — the wall. As a native node it bypassed that wall, and the
inliner then inlined the printer's bodies through their switch arms: `testDb2ColumnRename` went
from 1.3s to 102s in both corpus passes (the DuckDB lane from ~42s to 138s in-lane). It was green
throughout, because the test is on the fail roster and fails the same way after 100s. I read the
green and pushed twice. Bisected by reverting one changed file at a time on the scoped test; the
mint alone brought it back to 1.2s; stack sampling of the test JVM showed every sample inside
`UserCallInliner.rewriteSwitch`.

**Fix.** A call is a native node when the platform runs the declaration by its rule or form, or
when there is no body to run; a refused body stays a user call and the inliner raises the wall
(`CallNodes.mint`: `chosen.body().isEmpty() || implementations.runsByRule(def)`). The audit's own
suggestion for that site ("mint by the row alone") was wrong and I applied it without thinking it
through; recorded as such.

**The missing gate.** `MinimalCorpusTest` now fails any corpus test over a per-test ceiling. First
set at 15s from this machine's slowest test (~1.5s); CI's macOS runner, ~3x slower, then failed it
on a test that opens a package session (17.1s), so the ceiling is 60s — set against the 100s
runaway it exists to catch, with margin on the slowest runner. The probe lane is exempt. A slowdown
of this shape is red, never a number in a log someone has to notice.

**The lane's curve over the program (receipts: study dir `receipts/untangle-4b/corpus-curve-*.txt`,
alone, uncached).** DuckDB 73.9s at the program's start → 86.5s at 4b.2 (host pass 32 → 36s,
database pass 37 → 40s, boot ~1.8 → ~4.8s per JVM); H2 80.5s → 90.5s (19 → 22s, 55 → 57s). The
burn: 319s / 329s. HEAD after the fix: 83.8s / 87.4s. The drift is ours — 4b.1 (boot: the
resolver's universe and the larger prelude) and 4b.2 (the bare-name rule's 33 candidate lookups per
bare call) — and is task #46, fixed at the algorithm and then pinned per pass.

**Measured after the fix (alone on the machine, no probe):** DuckDB lane 59s / 64s in-lane
(host and database passes), H2 34s / 85s; slowest test 1.5s; rosters unchanged; core tests green.
