# 2026-09-17 — CI green: the stress judge adopts the referee's declared 2-ULP policy (F-AE, the x86_64 cube-root cells)

**Rows.** CI gate 10 was red on linux and windows for three commits (5b0e8892c, ffb314e24,
7e39648f5) and green on macOS. The uploaded ledgers (`core/target/stress-suites-*.txt`, added
to the gate-10 artifact in ffb314e24) name the difference exactly: linux 10 rows, windows 3
rows, ALL `cbrt` cells of the combination battery, each ONE unit in the last place from the
arm64 value (`6.600030608979562` vs `…561`) — the C math library's cube root differs by
architecture; DuckDB's `cbrt` calls it (the engine's H2 uses Java's fdlibm, identical
everywhere). Nothing else fails in CI on any platform. Stress DuckDB shared 4,679 → 4,689
(the policy also passes TEN local rows that were within 2 ULP — CV0_CurvePillars, CV4_CurveShape, DSLocal_PriceSourceRecord, FI3_ScheduleTotals, MD2_SeriesStatistics, PL17_UnitConversionPair, PL18_UnitLabels, SRCX ×3 — I had predicted four; the rest of the double-arithmetic family, 11 rows at ~50 ULP, stays red); stress H2 fresh
4,607 → 4,612.

**What landed.** `TestAssertions` (the stress runner's EqualToJson judge): exact numeric
compare first, then the corpus referee's DECLARED policy (PureAsserts, World 1, since
2026-08): two ULP of the larger magnitude counts as equal for finite doubles. It cannot
pardon the double-arithmetic rows (~50 ULP; they stay red on every platform until the
numeric charter's Rule 1 lands) and it is a JUDGE policy over two numbers, not a product
conversion — expressible as one arithmetic predicate if the verdict ever moves into SQL.

**Process.** Three commits were pushed on top of the red — a rule broken (red-ci-stops-the-line,
memory 2026-09-17). From here: CI red blocks every push.

**Chain.** Green on the first run: G2 24s, G1 72s, G3 10s, G4 94s, G5 32s, G6 130s, G7 41s, G9 30s, G8 133s, G10 48s.

**Numeric step 1 — the kind decided once, in SQL, at the root (2026-09-17):** chain GREEN
(gates 1–10). CORRECTED: the first green run's 7m24s (G4 207 · G6 257 · G8 251) was
MACHINE LOAD — stray corpus/stress JVMs from the day's probes plus IntelliJ — not the tree.
Re-measured on a quiet machine: SERIAL 408 s (G2 25 · G1 42 · G3 7 · G4 59 · G5 26 · G6 86 ·
G7 28 · G9 20 · G8 89 · G10 26 — every gate faster alone than any prior record) and
PARALLEL wall 249 s = 4m09s (G2 24; A: G1 70 · G3 10 · G4 107 · G5 38 = 225; B: G6 133 ·
G7 46 · G9 36 = 215; C: G8 137 · G10 55 = 192), at the recorded numbers. Rule: `ps` for
java/mvn/duckdb and `uptime` before judging any chain time. Rosters: DuckDB 108 EXACT; H2 440 → 430
(12 gained by the DOUBLE average, 2 lost to H2's own DECFLOAT/JSON rendering under a Float
declaration — `graphFetch::tests::qualifier::testSubAggregationInQualifier`,
`mapping::relation::aggregation::testSubAggregationWithIfOnRelationMapping`; H2 lane quick
wins only by ruling). Unordered-chain registers +4 (DuckDB: the m2m2r plan tests now judged
by rows) / +15 (H2: the same four and the eleven gained group-by rows). Ceilings re-pinned
with their reasons in MinimalCorpusTest: oracle-declined 28→39 / 34→45, SPELLING 53→60 /
60→67, float-10-digits 33→34 (the eleven helper-shaped plan asserts counted for the first
time; the plan producer behind a helper). Stress floors DuckDB 4,689→4,700, H2 4,612→4,622.
PCT census MAX_INT_NULL_EMPTY 226→231 (empty-fixture columns of Float-refined Number natives
carry the DOUBLE label). Ledgers: SqlTextVerdicts 1143→1177 lines (the look-through, routing
to the platform's inliner), one documented broad catch. Design: docs/NUMERIC_CHARTER_2026_09_17.md,
docs/JUDGING_TWO_MODES_2026_09_17.md (step 1 record inside), docs/JUDGE_INVENTORY_2026_09_17.md.

**Judging step 2a — the host-mode judge (2026-09-18):** chain GREEN (gates 1–10), quiet
machine, parallel wall ≈ 4m20s (G2 26; A: G1 75 · G3 11 · G4 110 · G5 38 = 234; B: G6 141 ·
G7 48 · G9 35 = 224; C: G8 148 · G10 57 = 205). No roster moved in the default mode; host
mode (`-Dlegend.judge.mode=host`) DuckDB EXACT, H2 +2 explained in
docs/JUDGING_TWO_MODES_2026_09_17.md (step 2a record). Registers: Equality admitted to the
exec funnel, the evaluation ledger (416 lines, a judge), the V3 verdict seam and the sort-site
map; VerdictChannelRegister shrank by two; claims ledger regenerated (NumberKinds names the
arithmetic natives). Two typer facts the judge exposed and fixed: the Number-kind rule reads
the signature's declared return and covers only plus/minus/times/rem/abs/sum.

**Judging step 2b — the deletions, grid cells by column kind, the §5a guardrail (2026-09-18):**
chain GREEN (gates 1–10), quiet machine, parallel wall ≈ 4m19s (G2 24; A: G1 74 · G3 11 ·
G4 111 · G5 39 = 235; B: G6 141 · G7 48 · G9 35 = 224; C: G8 150 · G10 58 = 208). No roster
moved: corpus DuckDB 108 EXACT, H2 430 EXACT, stress 4,700 / 20, PCT lanes and Channel B
green; host mode DuckDB EXACT, H2 the same +2 as step 2a. Deleted: `PureAsserts.equalScalar`
and the float-declared overloads, `TdsCompare.rowTupleMultiset` / `ulpOnlyCellDrift` /
`rowEquals` / `rowsPositional`, `JsonCompare` (the class; its test is
`EqualityJsonUnorderedRootTest`). Ledger: Equality 416→445 (the leniency-only test moved
in), PureAsserts 242→229, TdsCompare 425→366, JsonCompare row removed with the file; the
sort-site map follows (Equality 4, TdsCompare 2). `VerdictChannelRegisterTest` is now the
§5a guardrail: `Math.ulp` only in `Equality.java`, `Equality.*` only from a closed caller set.
Grid cells are judged by their COLUMN's declared kind; the one question it raised
(`mapping::tree`: a String-declared property over an INT column asserts the Integer 11) is
the engine's own boundary rule — `dataTypeTransformer` converts only numeric declarations,
every other declaration is the identity — cited in `Equality.effectiveKind`; record in
docs/JUDGING_TWO_MODES_2026_09_17.md (step 2b).

**Judging: HOST is the only verdict of record (2026-09-18):** chain GREEN (gates 1–10),
quiet machine, parallel wall ≈ 4m24s (G2 24; A: G1 76 · G3 11 · G4 103 · G5 37 = 227; B:
G6 144 · G7 43 · G9 33 = 220; C: G8 149 · G10 52 = 201). The mixed verdict (byte channel of
record, host fallback) is deleted: `JudgeMode {HOST}`, `finish()` takes the host verdict,
the byte channel feeds the census only, five byte-verdict messages gone; AssertVerdicts
ledger 1840 → 1822. ROSTER CHANGES with reasons: `h2-fail-roster.txt` −2
(`mapping::boolean::testProject`, `projection::filter::in::testInWithDynaFunction`: the
host judge finds their values equal, as the engine does; only the H2 grid canon TEXT
differed, a step-3 database-mode item named in the two-modes doc); `h2-unordered-register.txt`
+1 (`testInWithDynaFunction` passes through the order-lenient retry on H2 exactly as on
DuckDB, whose register already lists it — it was absent only because it used to fail
outright on H2). DuckDB 108 EXACT, stress 4,700 / 20, PCT and Channel B unchanged. A first
chain was red on G5 for exactly this register row (LOST 1 unordered-chain); the row was
added with this reason and the chain re-run green. Step 3 homework:
docs/DATABASE_MODE_HOMEWORK_2026_09_18.md.

**Judging step 3, leg 3.0 — measurement only (2026-09-18):** chain GREEN (gates 1–10),
quiet machine, parallel wall ≈ 4m15s (G2 25; A: G1 71 · G3 11 · G4 93 · G5 37 = 212; B:
G6 135 · G7 43 · G9 32 = 210; C: G8 139 · G10 51 = 190). No verdict changed, no roster
moved. Added: the SQL canon's CLAIM / DECLINE census per assert family and decline reason,
printed by both corpus lanes (`[corpus2] sql-census …`; `CanonicalDivergence.sqlFamily` at
AssertVerdicts' one adjudication entry, attribution only); the Decimal scale-only pair count;
the disagreement samples attributed to their tests (`CONTEXT_SOURCE` wired in the minimal
harness). Findings (record in docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4a): DuckDB claims
2,189 of 3,711 equals/sameElements/eq asserts, declines 224 by reason, never attempts 1,298;
no other family has a SQL arm (assertSize 684, assert 362, JSON 177); Decimal scale-only
pairs 0 on both lanes; H2 disagreements 6 = two grid-canon bugs named by row (H2 boolean
spelled `FALSE`; a String-declared column over an INT wire spelled quoted) — leg 3.1's list;
DuckDB disagreements 0. Spec: docs/CANONICAL_FORM_SPEC.md §2 Decimal row and §3 integral ×
Decimal amended to the compiled reference's scale-sensitive rule. Probes: H2 rejects EXCEPT
ALL, AS MATERIALIZED and data-modifying CTEs; the signed-counts multiset form gives identical
answers on H2 and DuckDB over duplicates and NULLs (one spelling for both dialects). Ledger
pins with reasons: AssertVerdicts 1822 → 1823, Equality 445 → 451; `SQL_CENSUS` admitted to
the ArchitectureTest accumulator list (measurement only). Follow-up the same day (the
un-attempted bucket explained): the three routes without a byte channel count themselves
(`not-attempted <family> sql-text | rendered-text | grid-pair`) — DuckDB equals 991 sql-text
· 253 rendered-text · 35 unaccounted, sameElements 19 rendered-text; grid-pair 0. AssertVerdicts
1823 → 1827 with that reason; second chain green, rosters unchanged.

**Leg 3.0 closed (2026-09-18, the census reconciles):** chain GREEN (gates 1–10), parallel
wall ≈ 4m34s. Added: `Executor.roundTrips()` (every statement through the executor's two JDBC
entries: DuckDB lane 142,580, H2 138,734); `declined-asserts <family>` (a decline is an event,
a grid pair records two — the assert counted once); `raised` counted in a `finally` at the
adjudicator's entry (any exit without a verdict, never caught), nested entries count once;
`(pre-arm) raised` for a raise before the family arm; `CONTEXT_SOURCE` wired to the running
test. For assertEquals / assertSameElements / assertEq, claimed + declined-asserts +
not-attempted = adjudicated EXACTLY on both lanes (DuckDB equals 1,497 + 165 + 1,288 = 2,950).
Probed: H2 2.4.240 re-evaluates a plain CTE per reference (20/20), DuckDB evaluates once
(20/20, with or without MATERIALIZED). AssertVerdicts pinned 1842 with reasons (four census
hooks); no roster moved; no verdict changed. Record: docs/DATABASE_MODE_HOMEWORK_2026_09_18.md
§4a.

**Judging step 3, leg 3.1a — the database-mode verdict statement (2026-09-18):** chain
GREEN (gates 1–10), quiet machine, parallel wall ≈ 4m13s (G2 25; A: G1 77 · G3 12 · G4 103 ·
G5 36 = 228; B: G6 144 · G7 45 · G9 32 = 221; C: G8 153 · G10 51 = 204). No roster moved in
HOST mode (the chain's mode). NEW: `-Dlegend.judge.mode=database` — `lowering.VerdictSql`
composes both planned sides (`StatementExecutor.planValue`, the typed pipeline split into
prelude + wrap + run) into one statement; the verdict row decides; unjudged shapes fail by
reason and are counted. Judged out of band: DuckDB lane in database mode — 1,950 asserts
decided in the database, 34 tests lost vs the host roster, every one an unjudged row named
by reason (null canon cells 14, non-primitive kind gate 10, keyless instances 4, enums 4,
one statement error), 0 gained; H2 lane 1,633 judged, 104 lost, 60 of them the
literal-channel JSON navigation the H2 dialect refuses (a dialect leg). Registers with
reasons: AssertVerdicts 1842 → 1991, StatementExecutor 2125 → 2216; ParkedWorkLedger PARK-2
construction anchor names `VerdictSql` (a first chain was red on exactly that anchor —
recorded in docs/PARKED_WORK_LEDGER.md, re-run green); the harness prints the database-mode
differential and strength instead of pinning them (leg 3.3 pins). Record:
docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4c.

**Judging step 3, leg 3.1b part 1 — the two H2 canon bugs, the prelude fold (2026-09-18):**
chain GREEN (gates 1–10), quiet machine, parallel wall ≈ 4m07s (G2 24; A: G1 72 · G3 11 ·
G4 101 · G5 38 = 222; B: G6 138 · G7 45 · G9 34 = 217; C: G8 144 · G10 53 = 197). ROSTER
CHANGES with reasons: `h2-fail-roster.txt` −1 (`query::view::testAllWithJoinToView`: the H2
dialect now spells a boolean-TYPED value as `true`/`false` like a boolean-shaped one — a
product fix, `makeString` over a Boolean printed `FALSE`; H2 428 → 427);
`h2-unordered-register.txt` +1 (the same test passes through the order-lenient retry, as on
DuckDB). `wrapTdsCanon` spells a String-declared cell by the WIRE kind from the projection
expression's type fact (positional only when projections and outputs align — a star
projection threw on three tds tests before the guard; a first H2 lane caught it, LOST 3,
fixed before the chain). Byte-vs-host disagreements: H2 6 → 1, DuckDB 0 → 1 (the same row,
`filter::in::testInWithDynaFunction` — an OPEN RULING recorded in the homework doc §4d: two
engine tests assert opposite kinds for a String-declared INT column). DuckDB 108 EXACT,
declines 224 → 216 (a canon that used to error and be silently declined now spells). Ledger:
StatementExecutor 2216 → 2209 (`evalValue`/`planValue` share `sideBody`). Record:
docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4d.

**Judging step 3, leg 3.1b part 2 — the grid verdict statement (2026-09-18):** chain
GREEN (gates 1–10), quiet machine, parallel wall ≈ 4m05s (G2 26; A: G1 76 · G3 11 · G4 97 ·
G5 35 = 219; B: G6 138 · G7 42 · G9 31 = 211; C: G8 140 · G10 49 = 189). No roster moved in
host mode. `wrapTdsCanon` appends per-cell canons (`__cell<i>`) before the row canon; the
executor's decode and harvest moved with them (host lanes EXACT with the wider wrap).
`VerdictSql` grid forms (rows chunked by width, cell pool, grid pair); expected `^TDSNull()`
rewritten to the sentinel string in the compiler layer (`VerdictQueries.tdsNullSentinel` —
a first chain was red on Invariant 7, typed nodes minted outside the compiler layers, fixed
by moving it); tree-marker canons unjudged; NULL value rows dropped on collection sides;
NUMBER grid cells spell by wire kind. Closed a 3.1a hole: grid asserts had been host-judged
in database mode (the "grid pair" gate meant any side tabular). DuckDB database mode:
2,292 asserts judged in the database (equals 1,569, sameElements 723), 63 tests lost vs
host: 53 named unjudged, 7 two-ULP float pairs (the leniency predicate, part 3), 3
String-over-INT rows (the open ruling). Ledger with reasons: AssertVerdicts 1996 → 2044.
Record: docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4e.

**Judging step 3, leg 3.1b part 3 — the 2-ULP leniency in SQL (2026-09-18):** chain GREEN
(gates 1–10), quiet machine, parallel wall ≈ 4m19s (G2 25; A: G1 74 · G3 11 · G4 109 ·
G5 40 = 234; B: G6 143 · G7 48 · G9 35 = 226; C: G8 152 · G10 55 = 207). No roster moved in
host mode. The verdict statement's row sources carry `__v` (the DOUBLE value of a
DECLARED-Float cell); two cell sequences (grid row-major / peer elements) and one predicate
(same count; every position canon-equal or a finite Double pair within
`2·2^(floor(ln(max)/ln 2) − 52)`); verdict = exact OR lenient; `__lenient` counted through
`sqlUlpPolicy`. Positional on arrival order in every form, as host mode. DuckDB database
mode: ulp firings 7 = host's 7, the seven sqlFunction rows pass, lost 63 → 56 (53 named
unjudged + the 3 open-ruling rows). Ledger with reason: AssertVerdicts 2044 → 2057. Record:
docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4f.

**Leg 3.1b follow-up — the null-canon-cell rows (2026-09-18):** chain GREEN (gates 1–10),
parallel wall ≈ 4m17s (G2 25; A: G1 76 · G3 11 · G4 108 · G5 37 = 232; B: G6 135 · G7 49 ·
G9 35 = 219; C: G8 145 · G10 56 = 201). No roster moved. The canon side drops a NULL-value
row on EVERY side (an empty `[]` is one NULL row; pure has no null value). DuckDB database
mode: lost 56 → 42 (39 named unjudged for leg 3.2 + 3 open-ruling rows), 2,322 asserts judged
in the database. Record: docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4f follow-up.

**Judging step 3, leg 3.1c — the one-line families (2026-09-18):** chain GREEN (gates
1–10), parallel wall ≈ 4m43s (G2 25; A: G1 77 · G3 13 · G4 129 · G5 39 = 258; B: G6 162 ·
G7 49 · G9 36 = 247; C: G8 172 · G10 57 = 229 — G4/G6/G8 each ~20 s slower than the morning's
runs; machine, not tree: no gate's work changed in host mode). No roster moved. size /
empty / notEmpty / contains / assert / assertFalse (+ the forAll-contains subset) / tolerance
as predicate statements in database mode; counting needs no canon; a class collection is one
JSON document (new `SqlFn.JSON_ARRAY_LENGTH`, DuckDB `json_array_length`); one canon channel
per pair for contains. A first chain was red on gate 1: `Math.max` in a verdict file (the
"judge, never compute" guard) — replaced by a conditional. DuckDB database mode: 3,434
asserts judged in the database; lost 42 (39 named unjudged + 3 open-ruling rows). Ledger with
reason: AssertVerdicts 2057 → 2212. Record: docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4g.

**Judging step 3, leg 3.1d + P0 — the rendered-text arm as byte equality; the per-lane
database-mode differential registers (2026-09-18):** chain GREEN (gates 1–10), quiet machine,
parallel wall ≈ 4m06s (G2 24; A: G1 76 · G3 10 · G4 100 · G5 36 = 222; B: G6 135 · G7 45 ·
G9 33 = 213; C: G8 145 · G10 53 = 198). No host roster moved (DuckDB 108, H2 427, exact).
The rendered-text arm in database mode runs `VerdictSql.renderedText` (`text IS NOT DISTINCT
FROM 'literal'`); a differing pair is unjudged by name. NEW REGISTERS (P0, homework §4h/§4i):
`rcorpus/<lane>-database-lost-register.txt` and `…-gained-register.txt`, pinned by
`MinimalCorpusTest.pinDifferential` whenever a lane runs with `-Dlegend.judge.mode=database`
— DuckDB lost 76 (42 before this leg + the 35 rendered-text rows the host passes only through
its line-multiset / cell-tolerance policy, named row by row) / gained 0; H2 lost 342 / gained
38 (the host H2 `'null'` decode rows — correct database verdicts). Why the registers exist:
legs 3.1b part 3, its follow-up and 3.1c were committed with the H2 database lane unmeasured
(104 → 332 lost, unseen; §4h names every row by cause). From this leg every commit measures
DuckDB host, H2 host, DuckDB database, H2 database; the registers may only shrink. USER: "land
it then we keep burning down"; "keep landing, ledger comes down at 3.5". Ledger with reason:
AssertVerdicts 2212 → 2222 (dispatch lines; the judging is SQL). Record:
docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4h (the reset), §4i (this leg).

**Judging step 3, leg E part 1 — the general fixes; the pieces road built, measured and
removed (2026-09-19):** chain GREEN (gates 1–10), parallel wall ≈ 4m47s (G2 25; A: G1 83 ·
G3 13 · G4 123 · G5 43 = 262; B: G6 165 · G7 52 · G9 38 = 255; C: G8 176 · G10 62 = 238 —
G4/G6/G8 each ~20 s slower than the 4m06s run of the same morning; machine, not tree: no
host-mode gate's work changed). No host roster moved (DuckDB 108, H2 427, exact). PRODUCT:
chained sorts compose (`Sorts.carried`: `sort(name)->sort(address)` = `ORDER BY address,
name`, the engine's own golden SQL for testDoubleSortAsc1Chain — ours sorted by the last key
only; the host's line multiset had hidden it). JUDGE: the order view reads a chain through the
envelope splice (a frame-bound sorted chain is no longer INCIDENTAL by default); grouping /
joins / unions / pivots read as INCIDENTAL, extends descend; the unjudged message carries the
verdict row's expected / actual (600-char excerpts). REGISTERS: NEW
`rcorpus/<lane>-database-accepted-register.txt`, read in database mode only — DuckDB 21
calendarAggregations rows, class `engine-store-arithmetic:h2-decimal-average` (the engine's
golden was computed in H2's DECIMAL arithmetic, ours in DOUBLE as the charter says; they
differ from the 12th digit; host mode passes them only through TdsCompare.cellEquals' kept
1e-11 tolerance, deletable at 3.5), H2 empty. `duckdb-database-lost-register.txt` 76 → 51
(out: the 21 accepted, the date-witness row, testUnionViewJoins and the two double-sort
tests, byte-equal on the composed ORDER BY). H2 database registers unchanged (342 / 38). The
"pieces road" (a joined collection judged as its elements against the golden's pieces) was
built, measured (88 tests raised when the faithful `map(toString)` form was minted — the
resolver refuses a map over rows-values / enum collections), fenced, and REMOVED at the
user's call: no special casing; the design owed is §4k (a Pure collection IS an array;
relation space by rewrite law). Ledger with reason: AssertVerdicts 2222 → 2260. Record:
docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4j (this leg), §4k (the homework owed).

**Judging step 3, bucket 1 — enums; the unordered-aggregate determinism rule (2026-09-19):**
chain GREEN (gates 1–10), quiet machine, parallel wall ≈ 4m38s (G2 28; A: G1 83 · G3 12 ·
G4 118 · G5 38 = 251; B: G6 158 · G7 49 · G9 35 = 242; C: G8 170 · G10 57 = 227). No host
roster moved (DuckDB 108, H2 427, exact). The literal grammar gains pure's own enum literal
`Enumeration.NAME` on BOTH halves (`LiteralSpelling.literal`, `LiteralText.parse` + the new
`LiteralTextTest`); the three enum declines removed (grid canon, mixed-literal encoder, the
verdict gates); an enum against an UNTYPED (Any) wire and the abstract `Enum` declaration stay
named unjudged (the metamodel row carrying the enumeration is the one fix, named). A first cut
broke host mode on both lanes (the encoder learned the form before the decoder: 8 rows,
`NumberFormatException`) — caught by the four-lane protocol before any commit. DETERMINISM:
a rendered text over a hash-ordered chain (grouping / join / union / pivot, no later sort) is
unjudged deterministically (`hashOrdered`) — `testFilteredProjectWithPostTdsOperations` flipped
between runs; the assert-boundary `ScanOrder` is scan-roots only by design. Registers: DuckDB
database lost 51 → 101 (−8 enum, +58 order rows that had passed by arrival luck), H2 382 / 38
(−8, +48). Ledger with reason: AssertVerdicts 2260 → 2314. Record:
docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4l (and §4k, the collections analysis).

**Judging step 3, bucket 2 — the "tds-peer" rows: the temporal-text carrier's kind, the empty
peer's channel (2026-09-19):** chain GREEN (gates 1–10), quiet machine, parallel wall ≈ 4m10s
(G2 24; A: G1 77 · G3 11 · G4 97 · G5 36 = 221; B: G6 140 · G7 44 · G9 32 = 216; C: G8 146 ·
G10 52 = 198). No host roster moved (DuckDB 108, H2 427, exact). `kindOfSqlType` learns the
`TEMPORAL_TEXT` carrier (a temporal, kind by declaration) and `TIMESTAMPTZ` (DateTime) — the
four `[%2016-…+0000, …]` literal peers gain their literal channel; the canon wrap's Nil branch
IS the literal channel (zero cells) and `VerdictSql.peerCells` drops the NULL-value row like
every other side — the four `[]` peers judge "no rows" in the database. The decline message
carries the peer's own state (kinds / reason), which is how the bucket was diagnosed: the 8
rows were never date literals. Registers: DuckDB database lost 101 → 93 / gained 0; H2 382 →
379 / 38. Ledger with reason: AssertVerdicts 2314 → 2317. Record:
docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4m.

**Judging step 3, bucket 3 — JSON asserts decided in the database (2026-09-19):** chain GREEN
(gates 1–10), parallel wall ≈ 4m58s (G2 27; A: G1 84 · G3 13 · G4 124 · G5 45 = 266; B: G6 160
· G7 54 · G9 40 = 254; C: G8 196 · G10 62 = 258 — G4/G6/G8 slower than the morning; machine).
No host roster moved (DuckDB 108, H2 427, exact). Decision D6 WITHDRAWN and replaced by a
measurement (USER: "we literally create the json objects in the database"): of 177 JSON
asserts, 81 goldens were byte-equal to the document the database builds, 69 differed in key
order only, 15 by the engine's single-result print, 9 by whitespace, 1 by an unsorted root; 0
by number spelling. Built: `Json.canonical` (compact, keys sorted), the golden's literal-chain
fold + canonicalization at compile time with the `[x] ≡ x` wrap when the query root is
many-valued, `JsonKeyOrder` (one IR pass over the VERDICT plan: json objects and merge-patch
pieces with keys sorted; the product's output untouched), the result-envelope exemption read
off the planned side, `VerdictSql.jsonText`. 174 of 177 decided in the database; named: two
goldens re-serialized through `parseJSON()->toPrettyJSONString()` and one nested list with no
order key over a union. Registers: DuckDB database lost 93 → 96 / 0; H2 379 → 383 / 38 (H2
spells doubles `1E2` inside JSON — the §4h B quick win). Ledger with reason: AssertVerdicts
2317 → 2427, StatementExecutor 2209 → 2212. Guardrails on the way: the rider flag made final;
the golden parse catches the parser's own refusal only. Record:
docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4n.

**Judging step 3, bucket 4 — type values, element references, untyped row cells (2026-09-19):**
chain GREEN (gates 1–10), quiet machine, parallel wall ≈ 4m18s (G2 26; A: G1 78 · G3 11 ·
G4 107 · G5 38 = 234; B: G6 143 · G7 47 · G9 34 = 224; C: G8 154 · G10 54 = 208). No host
roster moved (DuckDB 108, H2 427, exact). The eighth spelling on both grammar halves — a type
or element value IS its bare simple name (`MixedEncoding.elementLiteral`, `LiteralText.parse`,
`LiteralTextTest`); the pair's kind read off the node (`kindKey`: a type written as a value,
a metamodel type classifier — `PlatformTypes.isTypeClassifier` — a tracked element class);
the canon wrap claims a name-valued side (`nameValued`, callers pass the model's
`tracksClassifier`); a type-valued grid column spells bare. Typer-side honesty: `columns.type`
folds to TYPE VALUES (TDSColumn.type : Type — a TypedTypeRef gained its scalar lowering), and
`genericType().rawType` declares its projection column as `Type`. A JSON null row cell spells
the quoted TDSNull sentinel. Registers: DuckDB database lost 96 → 79 / 0; H2 383 → 371 /
gained 38 → 39 (`tds::groupBy::simpleGroupCount`, named: the host H2 lane fails it for its own
`'null'` decode). Guardrails on the way: Lowerer's method / file size limits (the two
type-value arms compacted), a dead helper deleted. Ledger with reason: AssertVerdicts 2427 →
2457, StatementExecutor 2212 → 2217. Record: docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4o.

**Judging step 3, bucket 5 — identity and type asserts (2026-09-19):** chain GREEN (gates 1–10),
parallel wall ≈ 4m46s (G2 26; A: G1 88 · G3 13 · G4 118 · G5 41 = 260; B: G6 164 · G7 49 ·
G9 38 = 251; C: G8 179 · G10 60 = 239 — the afternoon's runs ~20 s slower per heavy gate;
machine). No host roster moved (DuckDB 108, H2 427, exact). `assertIs` over tracked elements
runs the resolver's `identityCondition` as the condition statement (an enum pair takes the
equality statement; a statically identified pair stays a compile-time verdict, counted);
`assertInstanceOf` is the minted `instanceOf(value, Type)` native judged as a condition
(`VerdictQueries.instanceOfCondition`); `assertTdsEquivalent` is `VerdictSql.gridTolerance` —
cells aligned by position, a numeric pair within delta, a temporal pair within timeDelta
seconds (the decoded text cell cast back to a timestamp for its epoch), any other pair
canon-equal, cell counts equal, column names checked statically. The seven asserts leave the
Java judge; the DuckDB lost register is unchanged at 79 (they were never lost);
`testDateTimeInclusiveRangeQuery`, an accepted divergence in host mode
(`engine-golden-defect:h2-literal-coercion`), gained its database-mode witness. H2 database
lost 371 → 373 (the two tolerance tests: the missing `EPOCH` spelling — H2 spells
`EXTRACT(EPOCH FROM …)` — and the temporal-text regex; §4h B) / gained 39. Ledger with reason:
AssertVerdicts 2457 → 2527. Record: docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4p.

**Judging step 3, bucket 6 — the non-order residue (2026-09-19):** chain GREEN (gates 1–10),
parallel wall ≈ 4m46s (G2 25; A: G1 80 · G3 12 · G4 126 · G5 43 = 261; B: G6 151 · G7 55 ·
G9 39 = 245; C: G8 163 · G10 62 = 225). A FIRST chain was red on gate 3: the claims ledger
(`native-claims.tsv`, one row per Pure.java overload with its referrers) recorded the verdict
layer as a new referrer of `parseJSON` and `toPrettyJSONString` — the JSON arm's read-through
— regenerated deliberately (`-Dclaims.generate=1`), explained, re-run green. No host roster
moved (DuckDB 108, H2 427, exact). The pair's declared enumeration FRAMES an untyped (Any) or
abstract-Enum side (`CanonRider.enumFrame` → `framedEnumCanon`: the wire's name spells
`Enumeration.NAME` like its peer — Rule 2, the declared kind at the boundary; two abstract
sides compare by name); an unrefined Number side takes its concrete numeric wire kind; the JSON
golden and actual read through `parseJSON()->toPrettyJSONString()` (identity up to whitespace).
Registers: DuckDB database lost 79 → 72 / 0; H2 373 → 370 / 39. Named: the self-join
`Pair<String, Any>` literal (a LITERAL-lane spelling inside a JSON-typed struct field — a
carrier fact, F10) and the three String-over-INT rows (read: the engine's transformer is the
identity for a String declaration and its Java executor types by ResultSetMetaData, yet its
own interaction goldens expect strings — held up for the differential gate, never split by a
leniency). Ledger with reason: AssertVerdicts 2527 → 2543, StatementExecutor 2217 → 2218;
`wrapWithCanon` split at the framed-enum seam. Record: docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4q.

**Judging step 3, bucket 7 — the H2 quick wins (2026-09-19):** chain GREEN (gates 1–10),
parallel wall ≈ 4m42s (G2 25; A: G1 81 · G3 13 · G4 124 · G5 39 = 257; B: G6 151 · G7 53 ·
G9 37 = 241; C: G8 168 · G10 58 = 226). Three dialect facts, probed on H2 2.1.214 first: the
graph size is a ROOT-ROW COUNT read off the fold's plan (`VerdictSql.graphCount`; no JSON
function on any dialect, `JSON_TYPE`/`JSON_ARRAY_LENGTH` leave the verdict path); the float
canon's exponent unfold reads both spellings (`[eE]`) and H2 spells `regexp_extract` as
`COALESCE(REGEXP_SUBSTR(s, p, 1, 1, NULL, g), '')`; `epoch`/`epoch_ms` spell
`EXTRACT(EPOCH FROM …)`. `SqlCanonConformanceTest` runs the float battery on H2 over a column.
Four lanes: DuckDB host 108 exact; H2 host 427 → 424 (the three view rows pass by rows; they
join the unordered-chain register); DuckDB database lost 72 / gained 0 (a first measurement
found two rows failing LOUD on the canon-wrapped graph plan — descended, re-measured exact);
H2 database lost 370 → 125 / gained 39 → 41 (two more of the host `'null'`-decode family);
H2 database accepted register gains the inclusive-range witness. H2 text-decided ceilings
re-pinned: rows-underivable 33 → 26, oracle-declined 45 → 48 (three sqlstring dateDiff-to-now
rows moved channel once their statements execute). No ledger move. Record:
docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4r.

**Judging step 3, bucket 8 — rendered text judged as a grid (2026-09-19):** chain GREEN (gates
1–10), parallel wall ≈ 4m33s (G2 25; A: G1 77 · G3 11 · G4 118 · G5 42 = 248; B: G6 149 · G7 53 ·
G9 38 = 240; C: G8 163 · G10 62 = 225). The law: a render function's text equals a golden iff the
rendered VALUE equals the golden parsed by that function's own grammar. `VerdictQueries` names the
render (toCSV, toCSV→replace, toString over a relation, `rows->map(r | $r.values …)` as the
Typer's `TypedMap`, a flat join) and brings the golden to rows as the language's own TDS literal
(a typed `VALUES` relation of the planned relation's schema) or a literal collection typed as the
Typer types one; the grid statements judge (`gridPair` over `GridSide`s with the declared-Float
leniency; toCSV's NULL / empty-String equivalence on String columns). Ordered only when the chain
ends in a sort and the assert is ordered; a multiset otherwise; `hashOrdered` (the order decline)
DELETED. Three red measurements were read before any edit and are recorded in the homework: the
kind gate over a String[n] golden, validate's late-bound `ID` column (the planned schema is the
authority), enum cells, the empty relation's blank line, a null element in a flat join; then the
value-lane list golden (`UNNEST(list_filter)`) with no H2 placement and no `list_filter` on the
PCT battery — the TDS literal replaced it; a first chain red on gate 1 (AssertVerdicts 3530 lines:
the identification moved to the compiler layer, 3451) and on the PCT battery (green after the TDS
literal); a second chain red on gate 3 (the claims ledger: `makeString` / `joinStrings` /
`replace` have one owner in `PlatformTypes` now — regenerated deliberately). Lowering facts:
the float canon's exponent cast reads NULL for an absent exponent (H2 folds constants
branch-blind — `CAST('' AS INTEGER)` raised under an untaken CASE arm; a total expression on every
engine); DuckDB's postfix `ISNULL` / `NOTNULL` are reserved words (`Lexicon.DUCKDB`); an
enumeration cell of a TDS literal is its name. Four lanes: DuckDB host 108 exact; H2 host 427 →
412 (the fold guard: twelve rows execute; the 3 view rows from bucket 7 stay); DuckDB database
lost 72 → 8 / gained 0, accepted register 23 → 28 (21 calendar rows re-witnessed; four scale-only
rows `2.20` vs `2.2` named `h2-decimal-scale`; the adjust-strictdate row in its grid witness); H2
database lost 125 → 79 / gained 41 → 71 (reasons per row in the register), unordered-chain +6,
float-10-digits ceiling 34 → 36 (two of the twelve, not named — the tolerance counter printed
nothing; measured). Ledger: AssertVerdicts 2543 → 2554. Record:
docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4s.

**Judging step 3, bucket 8 follow-up — Float TDS-literal cells are DOUBLE (2026-09-19):** chain
GREEN (gates 1–10), parallel wall ≈ 4m36s (G2 28; A: G1 83 · G3 12 · G4 113 · G5 40 = 248; B:
G6 157 · G7 49 · G9 36 = 242; C: G8 166 · G10 55 = 221). A Float-declared cell of a TDS literal
seeds `CAST(v AS DOUBLE)`: the bare literal read DECIMAL in DuckDB's VALUES and the column
unified to the widest scale (`2.20` from `2.2`). The four scale-only accepted rows pass — they
were never a divergence; the DuckDB database accepted register 28 → 24 (21 calendar rows with
real decimal-average drift, re-witnessed; three engine-golden defects). DuckDB database lost 8 /
gained 0, exact; H2 lanes and the DuckDB host lane exact; PCT relation battery 469/0. Record:
docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4s follow-up.

**Judging step 3, bucket 9 — the named DuckDB rows; String-over-INT read upstream (2026-09-19):**
chain GREEN (gates 1–10), parallel wall ≈ 4m30s (G2 24; A: G1 77 · G3 11 · G4 112 · G5 46 = 246;
B: G6 149 · G7 54 · G9 38 = 241; C: G8 157 · G10 59 = 216). A `Pair<String, Any>` slot takes the
value's own carrier (`MixedEncoding.pairStruct`, shared by the `^Pair` arm and the `pair` rule);
an unordered many-valued JSON root is judged as a multiset of root elements
(`VerdictSql.jsonRootMultiset`) where the dialect places the explode, the byte road otherwise
(H2); `columnValues` restricts by the PLANNED schema; a flat join's null element is the
sentinel. Two canon facts: DuckDB types a CASE by its JSON arm (object arm cast VARCHAR); DuckDB
`concat` swallows NULL (struct field canon NULL-guarded). Two chain reds read before the fix,
both ratchets doing their job: the 3500-line CodeShape limit (three files; the pair carrier
shared, a javadoc trimmed) and then Invariant 4/6e (the compiler layer had called into lowering
for the wire-kind mapping — `Type.kindOfSqlType` now) with the carrier-purity pin (`UNNEST` 14
→ 13 through the one explode site). The PCT `469/1/26` line in the same log was gate 7's floor.
Four lanes: DuckDB host 108 exact; H2 host 412 exact; DuckDB database lost 8 → 5 / gained 0,
accepted 24; H2 database lost 79 → 78 / gained 71. The String-over-INT read: no coercion rule
upstream — the fixture creates `InteractionTable(id VARCHAR(200))` by raw DDL while the store
declares `ID INT`; every layer read (JDBC handlers, `transform`, both runtimes' `equal`, the
server's serializer, the client's `Any[*]` deserializer and `dataTypeTransformer`) is identity or
strict; our compiler stamps the wire kind from the store. Decisions for 3.3, recorded. Ledger:
AssertVerdicts 2554 → 2600. Record: docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4t.

**Judging leg 3.3, first item — wire-decided kinds are the database's (2026-09-19):** chain GREEN
(gates 1–10) after one red (the harness-discipline site count matched the record accessor
`distinct()` spelled in exec; the frame rebuild moved into `SqlSelect.withProjections(p, out)`);
parallel wall ≈ 4m20s (G2 25; A: G1 75 · G3 10 · G4 100 · G5 37 = 222; B: G6 140 · G7 44 · G9 32 =
216; C: G8 144 · G10 52 = 196). `exec.WireTypes.reconcile`: a store-reading verdict side's plan is
PREPARED (no row fetched; memoized per connection and statement text) and a bare store-column
projection whose String / Number / Any-declared kind the database reports differently is
re-typed to the reported type — relabelled, never cast (the first build cast, and H2's computed
DECIMAL metadata at scale 0 truncated the calendar family: 27 rows). Four lanes: DuckDB host 108,
H2 host 412 exact; DuckDB database lost 5 → 2 / gained 0 (84 s vs 82); H2 database lost 78 → 75 /
gained 71 (47 s vs 47); accepted registers unchanged. Ledger: StatementExecutor 2218 → 2228 (plan
wiring). Record: docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4u.

**Judging: the calendar rows traced, the IEEE ruling (2026-09-19):** chain GREEN (gates 1–10),
parallel wall ≈ 4m15s (G2 24; A: G1 76 · G3 11 · G4 98 · G5 36 = 221; B: G6 140 · G7 43 · G9 32 =
215; C: G8 146 · G10 50 = 196). Registers only, relabelled by a step-by-step trace on H2 2.1.214 and
DuckDB 1.4.4 (docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4v): H2 2.x sums a DOUBLE column in
DECFLOAT (decimal floating point) — the sum family's goldens (`6.84`) encode that, DuckDB's binary
sum cannot match; the engine renders `divide` as `((1.0 * x) / y)`, which on H2 promotes to DECFLOAT
and divides at H2's decimal scale — the weighted-average goldens (`0.383333333333`) are that
arithmetic, and our `CAST(x AS DOUBLE) / CAST(y AS DOUBLE)` is why the same ten rows are lost on the
H2 lane (our product SQL, not the store). USER ruling: division stays IEEE on every engine. DuckDB
database accepted register: 21 rows `h2-decimal-average` → 11 `h2-decfloat-sum` + 10
`h2-decfloat-divide` (the ten H2 lost names); DuckDB database lost 2 / gained 0, accepted 21 / 2,
exact (81 s); no code change, the H2 lane untouched.

**The wire-slot leg — the output slot IS the wire; DuckDB database lost 0 (2026-09-19):** chain GREEN
(gates 1–10), parallel wall ≈ 4m15s (G2 26; A: G1 75 · G3 11 · G4 101 · G5 38 = 225; B: G6 143 · G7
43 · G9 33 = 219; C: G8 148 · G10 52 = 200). Homework first (docs/WIRE_SLOT_HOMEWORK_2026_09_19.md):
the 2026-08-24 label flip's contract label and its `tolerated` tag are DELETED — the slot adopts the
computed type unconditionally (model by the store, values by the wire, disagreement counted); the
SUM rule's tagged arm and the executor's asserted integral guard corrected; the wire consumers read
the slot. On top: a raw `executeInDb` grid framed by the database's reported columns (`withOutputs`
door 2 → 3), rendered cells of wire-decided declarations typed by the slot. Four lanes: DuckDB host
108, H2 host 412 exact; DuckDB database lost 2 → 0 / gained 0 (accepted 21 / 2); H2 database lost
75 → 74 / gained 71. Witness `testReprocessGroupByAlias` green on both engines; label census
mismatch 0. Ledger: AssertVerdicts 2600 → 2604, StatementExecutor 2228 → 2234. Record:
docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4w.

**Leg 3.3 — gate 11, the judge differential (2026-09-20):** default chain GREEN (gates 1–10),
parallel wall 271 s (G2 25; A: G1 80 · G3 12 · G4 115 · G5 39; B: G6 147 · G7 51 · G9 36; C: G8
160 · G10 58). GATE 11 (opt-in locally, `GATES=1,…,10,11`; its own CI lane `2,11`): the DuckDB
corpus lane under the HOST judge writing a per-assert ledger, then under the DATABASE judge, which
joins the two per assert as its last pin (`MinimalCorpusTest.pinJudgeDifferential`): unregistered
disagreements and one-sided adjudications pinned at 0 (registers: the lane's database-mode
lost/gained/accepted + the host accepted roster), the database judge's declines pinned by
`rcorpus/duckdb-judge-unjudged-ceiling.txt` (0). Measured: asserts agree 5,834; disagree 21, all
registered (the DECFLOAT calendar rows — the host passes them through the REFEREE's ten-digit
float rule, not the 2-ULP judge; a leniency mismatch, decision owed); unjudged 0; database-only 2
(host body raises before the assert; on the host accepted roster). Placed in stream C it measured
121 s and took the wall to 364 s — over the 4-minute budget — hence opt-in. Record:
docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4x.

**One float rule (2026-09-20):** default chain GREEN (gates 1–10), parallel wall 301 s — above
the 4-minute budget (G2 30; A: G1 90 · G3 14 · G4 126 · G5 41; B: G6 168 · G7 51 · G9 39; C: G8
182 · G10 61; run directly after the four judge lanes on the same machine — re-measure quiet).
The referee normalises floats EXACTLY and pairs leftover rows at 2 ULP (`H2Verify.residuePaired`,
counted `float-2ulp`, ceilings DuckDB 23 / H2 5); `TdsCompare.cellEquals` is string-equal or 2
ULP; the ten-digit and printed-precision leniencies DELETED; `Equality.withinTwoUlp` the ONE
`Math.ulp` site. Four lanes: DuckDB host 108 / H2 host 412 exact; DuckDB database lost 0 / gained
0, accepted 3 (witnesses pruned); H2 database lost 64 / gained 71; differential agree 5,848 ·
disagree 0 · unjudged 0 · database-only 2. Both judges accept the same 23 (14 golden defects + 9
DECFLOAT rows). Ledger: AssertVerdicts 2607, TdsCompare 366 → 343. `tools/judge-lanes.sh` runs
the four lanes + the differential (`JUDGE_LANES=duck` for the fast pair). Record:
docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4y (audit findings + the `if`-by-`if` read inside).

**Audit legs A + the Linux CI fix (2026-09-20):** default chain GREEN (gates 1–10), parallel wall
≈299 s, derived from the gate times, no wall line this run (G2 29; A: G1 97 · G3 13 · G4 120 · G5 40; B: G6 166 · G7 51 · G9 37; C: G8 182 · G10 60). CI on b92d1418f was RED on Linux only (gate 4, gate 11: `testCbrt` lost):
x86_64 libm's cube root answers one ULP off the H2 golden and the golden's 3.0 printed integral
(`3`), so the referee's "both cells decimal-point" guard refused the 2-ULP pairing; the guard now
asks for ONE floating spelling (two integral spellings still compare as text — the epoch-millis
lesson). Audit §4y's owed legs: the three simple-name native matches → exact identities from the
signature catalog (`Pure.<overload>.qualifiedName()`; PlatformNamesGuardrail and the claims
ledger both caught the literal form first — the claims scanner's `Pure.PI` ⊂ `Pure.PIVOT` substring
match fixed, 39 rows gain AssertVerdicts as a reader); the stringly kind keys → sealed
`KindClass` (+ `Fine`); the grid wrap frame's arithmetic in ONE home (`CanonRider.dataPrefix` /
`canonColumns` / `rowCanonPosition`); UNJUDGED a typed fact (`AssertFailed.unjudged`,
`AssertListener.unjudged`, `Verdict.unjudgedReason`; JudgeLedger reads the type); the wire census
printed (`wire-retyped` / `wire-slot-skew`: DuckDB database 16 / 4, H2 database 16 / 76); the
referee's rows are cell arrays (`H2Verify.Cells`, the tdg replay included). Four lanes: DuckDB
host 108 / H2 host 412 exact; DuckDB database lost 0; H2 database lost 64 / gained 71; differential
agree 5,848 · disagree 0 · unjudged 0. Ledger: AssertVerdicts 2607 → 2565. Record:
docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4z.

**Leg 3.4 step 1 — one verdict statement per test body (2026-09-20):** default chain GREEN
(gates 1–10), G2 26; A: G1 72 · G3 11 · G4 102 · G5 35; B: G6 131 · G7 44 · G9 34; C: G8 141 ·
G10 51 (wall ≈ 250 s). `VerdictBatch` (exec) defers each assert's verdict statement into the body's
batch, sent as ONE statement (`VerdictSql.batch`: one top-level WITH, per-branch CTE names, rows as
UNION ALL branches) before any non-assert statement and at the body's end; verdicts reported in body
order, first failure raises as before; the split rung on statement error (counted). H2 catch: a WITH
inside a derived table blew H2's heap on a metamodel JSON-aggregation branch — the flattened shape
is the fix. Four lanes exact and unchanged; DuckDB differential agree 5,848 / disagree 0 / unjudged
0. Round trips: DuckDB database 139,342 → 137,951 (verdicts 3,968 → 2,577 fused, fallbacks 0); H2
database 135,608 → 134,459 (2,310 fused, 166 fallbacks = the H2 walls). Ledger: AssertVerdicts 2565
→ 2598, StatementExecutor 2234 → 2259. Record: docs/DATABASE_MODE_HOMEWORK_2026_09_18.md §4aa.

**Leg 3.4 step 2 — frames as CTEs; the order ruling (2026-09-20):** default chain GREEN
(gates 1–10), G2 25; A: G1 73 · G3 11 · G4 106 · G5 38; B: G6 139 · G7 44 · G9 35; C: G8 147 ·
G10 55 (wall ≈ 250 s). A planned relation-rooted frame is ONE `MATERIALIZED` CTE of the fused
statement (`TypedFrameRef` → `FrameRefs.reference` over `SqlSource.Cte`; definitions attached at
render by `FrameCtes.attach`, side plans stay bare). THE ORDER RULING (user): product SQL carries
no ordering it did not ask for — the Lowerer's `STRING_AGG … ORDER BY rowid` rule DELETED; the
H2 insertion-order emulation is the TEST LANE's (`StableScanOrder`, only behind
`legend.exec.engineScanOrder`, set only by the corpus runner) and applies only when the test's
query has no ORDER BY; pinned by `TestLaneOrderGuardrailTest` and the per-lane/per-mode
`engine-order` registers (DuckDB host 1,007 · database 936; H2 0). Fixed on the way (eleven real
bugs, DATABASE_MODE_HOMEWORK §4ab): the last two being the statement-wide alias invariant the H2
renderers rely on (`AliasPrefix` on every frame body; readers `<frame>_t<n>`) and the verdict
canon's cell separator colliding with `RaisedErrors.SENTINEL` (now U+001D; the envelope closes at
the next mark). Four lanes: DuckDB host 108 / H2 host 412 exact; DuckDB database lost 0 / gained
0; H2 database lost 64 / gained 72 (+1 named); differential agree 5,848 · disagree 0 · unjudged
0. Registers: `duckdb-database-accepted-register` witness re-spelled with the new separator;
`h2-database-gained-register` +1. Ledgers: AssertVerdicts 2598 → 2599, StatementExecutor 2259 →
2332; RawSql construction +AliasPrefix; PARK-2 anchor +SqlWith.java. Record: §4ab.

**The lean SQL ladder, rungs 1–3 (2026-09-20):** default chain GREEN (gates 1–10), G2 25; A: G1 77 ·
G3 11 · G4 110 · G5 37; B: G6 146 · G7 48 · G9 34; C: G8 151 · G10 56 (wall ≈ 250 s). USER north
star: one statement per test body, every let's product SQL in it exactly once, the thinnest assert
wrapper — climbed on a Java ladder we own (`core/.../ladder/LeanSqlLadderTest`: eleven rungs over
one three-row table, each statement the runner sends captured by a recording JDBC proxy and pinned
byte-for-byte beside a hand-written lean target; docs/LEAN_VERDICT_LADDER_2026_09_20.md). The GENERAL
verdict shape (no special cases): each side a rows relation folded to ONE facts row, the verdict row
over two one-row CTEs, zero scalar subqueries; a side's shape follows its declared multiplicity
(declared-one → facts inline over the plan); the side is spliced at one level only over a plain
projection (an aggregate value stays a trimmed layer); the leniency block only under a declared
Float, its value column owned by the PAIR; the equality form's cell copies deleted. Rungs 1–3 CLOSED
(`assertEquals(1, 1)`: 4,876 chars / 20 subqueries → 1,034 / 0). The judge mode is now a RUN option
(`ExecuteOptions.JudgeMode`, the runner's constructor) — the once-per-JVM static is deleted; the
corpus lane hands its `-D` to the runner, nothing in the product reads it. Diagnostics landed:
`sql-chars` beside the round-trip census, `PrepTrace` (env-switched prepare/execute timing), the
DETACH census, the per-test timing dump. Perf homework (DATABASE_MODE_HOMEWORK §4ac): the database
lane's extra time is DuckDB PLANNING, linear in plan operators, not bytes. Four lanes: DuckDB host
108 / H2 host 412 exact; DuckDB database lost 0 / gained 0 (66–72 s, from 82; SQL text 96.3 MB →
74.1 MB); H2 database lost 64 / gained 72; differential agree 5,848 · disagree 0 · unjudged 0.
Ledgers: AssertVerdicts 2599 → 2593; funnel +PrepTrace; JDBC census +ladder test; parity floor
2503 → 2518; env flag LEGEND_LITE_PREP_TRACE registered.

**The lean SQL ladder, rungs 4–11 — one statement per body (2026-09-20):** default chain GREEN
(gates 1–10), G2 26; A: G1 77 · G3 12 · G4 107 · G5 39; B: G6 141 · G7 47 · G9 34; C: G8 149 ·
G10 54 (wall ≈ 250 s). Every ladder rung is now ONE statement with every let's product SQL in it
once: a let's frame is not RUN at the let under a verdict batch (its readers derive from it inside
the body's statement; a broken pipeline surfaces at the flush; a value-position execute still
runs); its activity carries the trace id RESERVED for the fused statement (`ExecutionTrace.
reserve`). Rung 4: the one-line families (`size`, `sizeOfGraph`, `empty`, `emptyOfGraph`,
`contains`, `condition`, `tolerance`, `subset`, `renderedText`, `jsonText`) compute each operand
ONCE as a one-row relation cross-joined into the `__p` facts row; a declared-one operand is a
scalar row straight over its plan (`VerdictSql.scalarRow`). Rung 8 (correctness): a frame
reference re-states the frame's ORDER BY over its own columns — a positional read over a sorted
frame no longer relies on scan order. Rung 11: the leniency counts ride the facts row, the pair
facts count only bad pairs, `Double.MAX_VALUE` spells `1.7976931348623157E308`. The ladder counts
EXECUTED statements (a prepare-only wire-type probe is not one). New register:
`<lane>-database-differential-register.txt` — a test failing in both modes for one reason whose
per-assert ledgers differ in WHERE it fails (host at the let, database at the assert): 1 named.
Four lanes: DuckDB host 108 / H2 host 412 exact; DuckDB database lost 0 / gained 0 — 67 s (82 s
before the ladder), SQL text 96.3 MB → 73.1 MB, round trips 137,951 → 135,978; H2 database lost 64
/ gained 72; differential agree 5,848 · disagree 0 · unjudged 0. Ledgers: AssertVerdicts 2593 →
2599, StatementExecutor 2332 → 2345. Record: docs/LEAN_VERDICT_LADDER_2026_09_20.md.
Fused verdict statements, traced (`PrepTrace`, before the ladder → after):
```
fused  before: n= 2577  50.4MB prepare= 23.3s execute= 18.5s | after: n= 2577  28.0MB prepare= 13.9s execute= 15.7s
frame  before: n= 1111   0.9MB prepare=  0.2s execute=  0.2s | after: n= 1111   0.9MB prepare=  0.3s execute=  0.2s
other  before: n= 3382   2.1MB prepare=  0.9s execute=  0.6s | after: n= 1408   1.2MB prepare=  0.4s execute=  0.2s
```
