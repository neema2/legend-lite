# Budget decision, 2026-08-14 — gate 8 +13s for three new standing gates

An in-chain reading of 380s (6m20s) triggered an audit; most of the
delta was same-day cache/thermal contention (three chains back to
back). Isolated re-measure: G8 63s (was 50) — +6.5s is the actual
test time of THREE new members (`FixtureCorpusParityTest`, 266
vendored sibling sources; `MutationFuzzTest`, 950 live differential
mutants; protocol-check inside the sweep) and ~6s is compiling the
larger core; the sweep itself is unchanged at ~39s. G4 97s / G5 ~50s
(+5-7s each — the Phase-1/2 validation walks now run inside corpus
parsing). Honest chain estimate ≈ **5m45s**. Decision: the ceiling
moves to 6m — 950 mutants + the fixture ratchet + engine-side
protocol validation are the cheapest coverage per second in the whole
chain, and the alternative (sampling them) reintroduces the silent
blind spots they exist to close.

2026-08-14: `GrammarCoverageCensusTest` (the bulletproof-and-total
program's completeness instrument — corpus coverage of the engine's
own grammars, ratcheted; see GRAMMAR_COVERAGE_CENSUS.md) is
TRIGGERED, NOT SCHEDULED: its inputs are both pinned (corpus manifest
SHA + oracle jar version), so its output is a constant between pin
changes and re-measuring a constant every chain is pure cost (~40s).
Run it — ratchets enforced — on exactly three triggers: corpus
manifest change, oracle-pin bump (it is a step of the bump procedure),
or edits to the census itself:
  mvn -pl parser-equivalence -am test -Dtest=GrammarCoverageCensusTest \
      -Dlegend.engine.root=... -Dlegend.pure.root=...
The chain ceiling stays 6m.

2026-08-15 re-pin (post literal-fold, 0e527998): measured chain
5m03-5m06s — G1 28-29, G2 8-9, G4 72-73, G5 35-37, G6 76, G7 24,
G8 59 — back under the 2026-08-08 5m22s best. The fold took G4
89->72 and G5 44->35; ceiling stays 6m as headroom against this
machine's +/-20-30% wobble. Per-mutant oracle instances were
already hoisted (FixtureCorpusParityTest 2.4s -> 0.5s); the next real
lever, if the budget ever binds, is sharing one surefire JVM across
gates 4/5 (the family-sharding speed leg), not thinning coverage.
