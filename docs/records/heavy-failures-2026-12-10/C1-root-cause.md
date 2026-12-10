# C1: `//pct:pct_channel_b_lite_postgres_standard` red on Linux arm64 only (root cause, 2026-12-10)

Worker C of the heavy-failures program (`ORCHESTRATE.md` on `claude/heavy-failures-brief`, section 4, C1).

## 1. Root cause

Postgres's `stddev_samp` over `float8` answers `3.1399999999999997` when Postgres is built for x86-64 and `3.14`
(Pure's answer) when it is built for arm64. This was measured and ruled on 2026-11-26 (register S421, the user's "Postgres
record it"). Channel A's ledger (`Test_LegendLite_Postgres_StandardFunctions_PCT.java`) already holds the expected
failure on x86-64 only (`POSTGRES_ON_ARM64`, a run-time `os.arch` check). **Channel B's ledger
(`pct/src/test/resources/org/finos/legend/lite/pct/channelb/ledger.tsv`) had no such condition** (until #186). Its row
`postgres-lite Standard ...testFloatStdDev` (then line 553), and the reference door's `postgres` row (then line 265), held on every
CPU. On arm64 the test passes, and `ChannelBLedger.judge` refuses a ledgered test that passes. The ledger the failure
message names is channel B's `ledger.tsv`, not channel A's Java file. The brief's reading was not quite right there:
channel B reads channel A's file only for its diff report, never for the gate.

**Why the CPU changes the answer:** Postgres's `float8_accum` keeps the Youngs-Cramer sums. For each value it computes
`tmp = newval * N - Sx` and then `Sxx += tmp * tmp / (N * (N - 1))`. GCC for aarch64 contracts `a * b - c` into one
fused multiply-add by default (`-ffp-contract=fast`), which rounds once. Baseline x86-64 has no FMA instruction, so the
same line rounds twice. The arithmetic reproduces both measured answers exactly (Java, `Math.fma` against the plain
expression):

```java
static double run(boolean fma) {
  double N=0,Sx=0,Sxx=0;
  for (double v : new double[]{3.14,6.28,9.42}) {
    double oldN=N; N+=1.0; Sx+=v;
    if (oldN>0) { double tmp = fma ? Math.fma(v,N,-Sx) : v*N-Sx; Sxx += tmp*tmp/(N*oldN); }
  }
  return Math.sqrt(Sxx/(N-1.0));
}
// plain (x86-64 build): 3.1399999999999997
// fma   (arm64 build):  3.14
```

No commit broke it. The lane has been red on Linux arm64 since its first run there, the trial night of the nightly
redesign (run 48151257590, the known-red entry of 2026-12-08). macOS, the other arm64 CI
platform, never runs it: the target is tagged `ci-linux-only`.

## 2. Evidence

- Night 48448374297, arm64 job 148818034556: `[chB-std] PASS meta::pure::functions::math::tests::stdDev::testFloatStdDev`,
  then `channel B postgres-lite Standard does not match its ledger (1): PASSES, ledgered as failing (remove it from the
  ledger): meta::pure::functions::math::tests::stdDev::testFloatStdDev`.
- The same night, x86-64 job 148818053029: `//pct:pct_channel_b_lite_postgres_standard PASSED in 24.8s` (the test
  fails as ledgered).
- `ledger.tsv:553` (before #186): `postgres-lite	Standard	...stdDev::testFloatStdDev	AssertFailed: expected: 3.14, actual:
  3.1399999999999997`. `ChannelBLedger.of` filters rows by lane and suite only.
- `docs/register/S421.md`: "on Postgres built for arm64 ... the same `stddev_samp` answers `3.14`, so channel A's expected
  failure is its x86-64 lanes' alone".
- The FMA reproduction above.

## 3. Proposed fix (options; the user's ruling)

- **(a), recommended: channel B's ledger carries the same CPU condition as channel A's**, by the ruling of 2026-11-26.
  A `ledger.tsv` row may name the CPU it holds on, and `ChannelBLedger.of` reads it. One small, closed form: the lane
  field `postgres-lite@x86_64`, matched against `os.arch`, refused by name for any other suffix. The two `testFloatStdDev`
  rows (`postgres` and `postgres-lite`) take it. S421's text gains "both channels, x86-64 only".
- (b) Make the answer the same on every CPU: write Postgres's sample standard deviation as a two-pass formula. The user
  declined this on 2026-11-26 (disproportionate SQL for a last-digit difference).
- (c) Compare Floats with a tolerance. This is against the equality rule (same type, same value), and the text rule keeps
  a Float's digits as the runtime's. Not recommended.

## 4. What moves

Under (a): no test's answer moves. Two `ledger.tsv` rows take an x86-64 qualifier (a guard file: a dated note naming
this item). `ChannelBLedger` reads the qualifier, and `ChannelBLedgerTest` gains a case for it. S421's evidence column
says "both channels". The known-red entry for `//pct:pct_channel_b_lite_postgres_standard` can come off once the fix
lands (the CI session or the user takes it off).

## 5. Needs the user's ruling

**Ruled and landed (2026-12-10):** the user chose (a), "C1 okay". It landed as PR #186 (merged `ff41b1a3`). Rows take
a closed `@x86_64` qualifier on their lane (`ChannelBLedger.CPUS`). The two rows are now `ledger.tsv:270`
(`postgres@x86_64`) and `:559` (`postgres-lite@x86_64`). The arm64 proof is gate run 48501172778: `//pct:pct_channel_b_lite_postgres_standard PASSED`.
The text below is the report as it was put to the user.


Which option. (a) extends the ruling already made for channel A to channel B's ledger, but it is a new kind of ledger
row (a per-CPU row), so it is the user's word.
