# The time budget: ~6m40s measured 2026-08-11 — re-pin pending

The 5.5-minute lock (measured 2026-08-08) was already exceeded BEFORE the
engine-module deletion (6m32s with the module still present), and the
deletion itself was time-neutral (6m41s after — gate 3's removal offset the
suite growth in gate 1). Suspected growth since the 08-08 pin: gate 8's
strengthening (whole-document parity + the four previously ungated tests)
and the clean NullAway compile absorbing the server shell. `allgates.sh`
now stamps per-gate wall time into the log (`GN_EXIT=0 (took Ns)`) — re-pin
this table from the next run's stamps instead of guessing.

Measured per-gate 2026-08-11 (the runner now stamps these into the log):

| # | gate | 08-08 | 08-11 |
|---|------|-------|-------|
| 1 | core suite (clean; 4,046 tests — engine's suite folded in) | 13s | 29s |
| 2 | core install | 1s | 8s |
| 3 | (folded into gate 1 — engine module deleted) | 21s | — |
| 4 | DuckDB corpus sweep | 92s | 93s |
| 5 | h2 corpus sweep | 41s | 43s |
| 6 | PCT full | 73s | 78s |
| 7 | PCT h2modern guard | 24s | 24s |
| 8 | parser parity | ~65s | **123s** → 103s after the oracle-parse dedupe |
| | **total** | **~330s** | **398s (6m38)** → ~6m15 |

The minute went to GATE 8: it roughly doubled when the whole-document PMCD
parity test (5,259 sources) joined the element-level sweep (26,168 verdicts)
— both layers re-parse largely the same source text, and the recorded
"harness dedupe" follow-up (PMCD-parity notes) is the lever to claw much of
it back: parse each distinct source once, feed both verdict layers from the
same parse. Everything else moved by seconds.

Previous table (2026-08-08 measurements) for reference:

| # | gate | time |
|---|------|------|
| 1 | core suite (clean, ~4,000 tests — engine's behavioral suite folded in) | ~35s |
| 2 | core install | 1s |
| 3 | (folded into gate 1 — engine module deleted) | — |
| 4 | **DuckDB corpus sweep** | **92s** |
| 5 | h2 corpus sweep | 41s |
| 6 | **PCT full (1,109)** | **73s** |
| 7 | PCT h2modern guard | 24s |
| 8 | **parser equivalence** | **59s** |
| | **total** | **324s — 5.4 min** |

**The whole chain must stay at or under 5.5 minutes (330s).** Adding work that
breaks that ceiling is an explicit decision to be argued and recorded HERE, not
absorbed silently — a chain that creeps toward ten minutes stops being run, and
a gate nobody runs is not a gate.

Two things this table settles. G1 is 13 seconds, not the minute-plus it is
usually assumed to be, so `clean` costs almost nothing and stays. And the
33-grammar oracle added to G8 on 2026-08-08 cost about 20s (it was ~40s with
three jars) — that is most of the current headroom, spent deliberately: three
jars was what let 2,270 corpus files leave the denominator unnoticed.

The cheapest cut available, if the ceiling is ever breached, is gate 5: it is
the SAME sweep as gate 4 against a second backend, it does not write the
scoreboard, and it is portability coverage rather than correctness. It is kept
on every run by explicit decision (2026-08-08), not by inertia.

---

| # | Gate | Command (from repo root) | Expectation |
|---|------|--------------------------|-------------|
| 1 | Core suite | `mvn -pl core **clean** test` | 0 failures. **`clean` is load-bearing** — NullAway runs only on `default-compile`, so a warm `target/` silently no-ops the null gate. |
| 2 | Core install | `mvn -pl core install -DskipTests` | — (required before 3–8) |
| 3 | Engine suite (corpus excluded — gate 4 owns it) | `mvn -pl engine test '-Dtest=!RelationalCorpusRunner'` | 0 failures (~21s). Note `engine/pom.xml` excludes the `heavy` group, so this is the default suite, not everything. |
| 4 | DuckDB corpus sweep | `mvn -pl engine test -Dtest=RelationalCorpusRunner -Dlegend.engine.root=<engine checkout>` | scoreboard vs `docs/RELATIONAL_CORPUS.md`; `M1_VERIFIED` floor (~115s) |
| 5 | h2 corpus sweep | `mvn -pl engine test -Dtest=RelationalCorpusRunner -Drcorpus.backend=h2 -Dlegend.engine.root=<engine checkout>` | portability sweep; scoreboard not written (~45s) |
| 6 | PCT full (DuckDB) | `cd pct && mvn -o test` | 1,109 run, 0 failures, 36 ledgered expected failures, nothing skipped (~30–80s) |
| 7 | PCT h2modern Relation guard | `cd pct && LEGENDLITE_PCT_BACKEND=h2 mvn -o test -Dtest=Test_LegendLite_RelationFunctions_PCT -Dh2.version=2.4.240` | see the warning below (~25s) |
| 8 | Parser equivalence | `mvn -pl parser-equivalence **-am** clean test -Dtest='CorpusSweepTest,RejectionParityTest,SectionParseSentinelTest,FixtureAdjudicationTest,EngineSectionRosterTest,EngineElementRosterTest,ViewFilterParityTest,ComparatorSelfTest,QuotedImportParityTest,CorpusManifestTest,OffsetCompositionParityTest' -Dsurefire.failIfNoSpecifiedTests=false -Dlegend.engine.root=<engine checkout> -Dlegend.pure.root=<legend-pure checkout>` — the authority is `tools/allgates.sh` (this row is a mirror) | the ratchets below (~60s) |

> **Gate 7 is one-directional and goes RED on improvement.** `allgates.sh:53`
> judges it with `grep -qE "Tests run: 348, Failures: 1, Errors: 22"` — a
> literal string. **Fixing any one of those 22 errors turns the gate red.**
> Fix the script before fixing the tests.

### Live ratchet constants (the authority is the SOURCE — this table is regenerated, not trusted)

Regenerated 2026-08-12 (the previous table was 100% dead: every row cited a
class deleted in the 08-12 sweep consolidation — deep-audit §6).

| Constant | Value | Source |
|---|---:|---|
| `MIN_PINS` | 424 | `RejectionParityTest.java` |
| `MIN_LINE_AGREEMENT` | 417 of 423 | `RejectionParityTest.java` |
| `MIN_COLUMN_EXACT` | 337 | `RejectionParityTest.java` |
| `MIN_DOCS_MATCHED` | 6489 (100%) | `CorpusSweepTest.java` |
| `MAX_SEAM_LENIENT_ACCEPTS` | 22 | `CorpusSweepTest.java` |
| `MAX_ENGINE_JSON_ASYMMETRY` | 9 | `CorpusSweepTest.java` |
| `MAX_PARSER_LENIENT_ACCEPTS` | 181 | `CorpusSweepTest.java` |
| `MIN_BEHAVIOUR_MATCHED` | 2093 | `SectionParseSentinelTest.java` |
| `MAX_DROP_IN_DEFECTS` | 0 | `SectionParseSentinelTest.java` |
| `MAX_LENIENT` | 17 | `SectionParseSentinelTest.java` |
| `MAX_UNJUSTIFIED_LENIENCY` | 0 | `SectionParseSentinelTest.java` |

> This table is re-checked against source whenever a floor moves (deep audit
> #2 found it wrong in 6 of 12 rows — the SOURCE constants are authority,
> this table is a courtesy). `SurfaceCensusTest` and `MessageParityTest` are
> gate-8 members since 2026-08-14; `AdversarialParityTest`'s class filter in
> `tools/allgates.sh` is the authoritative list, not the one quoted above.
| `MAX_LENIENCY_KINDS` | 21 | `FixtureAdjudicationTest.java` (distinct kinds, not fixtures) |
| `MAX_OVER_STRICTNESS` | 6 | `FixtureAdjudicationTest.java` |
| `MIN_SECTIONS` | 25 | `EngineSectionRosterTest.java` — DENOMINATOR: sections engine can parse |
| `MIN_ELEMENTS` | 41 | `EngineElementRosterTest.java` — DENOMINATOR: element types engine can produce |

Deleted classes previously cited here (`CorpusEquivalenceTest`,
`SpiSeamProofTest`, `PmcdEquivalenceTest`, `StrictDialectParityTest`,
`LeniencyCatalogTest`, `MappingEquivalenceTest`) are consolidated into
`CorpusSweepTest`; when a row and its source disagree, fix THIS table.

> **`FixtureAdjudicationTest` is the only tier pointed at OUR OWN fixtures.**
> Every other tier reads legend-engine's and legend-pure's files, and a
> corpus sweep structurally cannot find a disagreement about a form the
> corpus never contains — which is how three leniencies survived for months
> pinned by our own tests. It costs ~1s. Its two ratchets are debt ceilings,
> not targets, and its Javadoc clusters the 268 by the reference parser's own
> message so the list is actionable rather than a number.

Corpus ledger (`docs/RELATIONAL_CORPUS.md`, regenerated by gate 4):
**2,575 run / 2,318 pass**, of 2,798 total `<<test.Test>>` functions.
`docs/RELATIONAL_CORPUS_ALL.md` is the same sweep in 100% mode
(`-Drcorpus.includeExcluded`): 2,798 / 2,398.

> **`MAX_LENIENT_ACCEPTS` bounds the SPI bridge, not the parser.** The bridge
> is a site scanner that ignores tokens it does not recognise, so this number
> can be lowered by adding a scan guard rather than fixing a defect — which is
> how 182 → 170 happened. `MAX_PARSER_LENIENT_ACCEPTS` (742) is the honest
> parser-side figure. Lower that one.

---

`tools/allgates.sh` runs the whole chain (env: `LEGEND_ENGINE_ROOT`,
`LEGEND_PURE_ROOT`, optional `MVN_SETTINGS`; log at `$GATES_LOG`, default
`/tmp/gates.log`). It omits `clean` on gate 1 and `-am` on gate 8 — both
worth fixing.

**`tools/diagnostics.sh` — the measurement battery, OUT of the chain**
(user ruling 2026-08-26, reviving the 08-14 "triggered, not scheduled"
cadence): the parse-speed benchmark + six census/sizing classes (five
assertless printers; GrammarCoverage's ratchets bind PINNED inputs — a
constant between pin changes). Run it on its three triggers — corpus
manifest change, oracle-pin bump, parser/protocol/census-code change —
never per chain. It carries its own rename-goes-red roster, so the
"every class in some roster" discipline holds across both scripts.

**When each gate is required:** 1–5 whenever core is touched; 6–7 additionally
whenever a dialect (H2/H2Modern/shared renderer) or the lowering changes; 8
whenever the lexer, parser, protocol or emitter changes, and after any upstream
checkout pull.

Budget: the WHOLE chain measured END-TO-END at 284s (2026-08-03, machine held
awake): build+install 4s, core 8s, engine 22s, DuckDB corpus 110s (seed 47s +
h2-mirror 21s), h2 corpus 43s, PCT full 73s, PCT h2modern 25s.

**THE one failure mode that matters:** any gate showing ~900s wall with
near-zero CPU means THE MACHINE SLEPT mid-run (pmset log: 900–946s Maintenance
Sleep cycles with 45s DarkWakes; this box sleeps after 1 idle minute). Run long
chains under `caffeinate` (plain `-i` is NOT enough if the machine is already
in its sleep cycle) or `sudo pmset -a sleep 0` for the session — and re-run
before diagnosing any ~900s outlier. `mvn -o` on pct stays as hygiene (skips
remote metadata checks) but was NOT the cause of the historic 10–16 min runs;
those were sleep.

Scoped corpus runs (`-Drcorpus.only=…`) never write the scoreboard and their
universe differs from the full sweep — they are probes, not gates.

**After ANY upstream checkout pull, run gate 8's `SectionParseSentinelTest`
FIRST** (~1s). It parses every corpus file containing
`###Mapping`/`###Relational`/`###Connection`/`###Runtime` sections through the
real pipeline entry and fails if the parsing count drops — the named-failure
version of the 2026-08-04 `~src` pull that silently collapsed gate 4 to
2/2567. A new message bucket in `target/section-sentinel-report.txt` IS the
drift.
