# The compile-all benchmark before and after the name index, and the WebAssembly toolchains (2026-12-11)

**Question** (the user, 2026-12-11, after the compile-all benchmark found the WebAssembly planner the slowest of lite's
three builds): how much does PR #218's name index buy on every compiler, measured again on the same generated model;
and would the latest GraalVM's WebAssembly backend (Web Image) or TeaVM's top optimisation level be faster?

**Answer.** The index makes lite's whole-model check 33-47% faster on all three of its builds: warm, the JVM 347 to
211 ms, native 883 to 584 ms, WebAssembly 1,973 to 1,055 ms. Lite's WebAssembly module now checks the model faster
than legend-engine on the JVM (1,600 ms); lite on the JVM is 7.6 times faster than legend-engine and 23 times faster
than legend-pure. Neither toolchain setting is a lever: Web Image checks and plans at TeaVM `ADVANCED`'s speed, with
the same answers, in a module three times larger that loads twice as slowly; TeaVM `FULL` checks about 7% faster in a
module three times larger and traps on 68 of 69 query plans. The tab stays on TeaVM `ADVANCED`.

## Method

- **The model:** `model-2401.pure` as `tools/compile-bench/gen_model.py` writes it (2,000 classes, 400 functions, three
  enumerations and a profile; 1.0 MB), and the nodeep model (the two deepest function shapes dropped, 360 functions).
  The tools and the model: PR #216 (`tools/compile-bench/`, `docs/records/compile-all-benchmark-2026-12-11/`).
- **The runners:** PR #216's `tools/compile-bench/run_all.sh`, unchanged. "Compile all" is each compiler's whole check,
  every function body type-checked. Run 1 is cold, in a fresh process (for lite's JVM, run 1 follows an untimed check
  and the run's own parse and model-build steps, so it is not a true first call); warm is the median of runs 2 to 10.
- **Before:** PR #216's head (a396bd64: `main` at 3b115ba9 and the tools), lite's runners only
  ([results/before/](results/before/)).
- **After:** PR #218 at 14f22c7d (the index, immutable) merged with PR #216's head, locally, not pushed; every runner
  ([results/after/](results/after/)). Before and after ran minutes apart, one runner at a time.
- **Where:** a 4-core, 15 GB shared cloud container: runs vary by about 10%, so compare the ratios. JDK 25; Node
  22.16.0 (Bazel's) for the WebAssembly runner; lite's native library at GraalVM's `-Ob` (as CI builds it) and `-O2`;
  legend-engine 4.145.0 and legend-pure 5.99.0 from the pinned jars.

## Results: the common model

| Compiler | before (`main`), warm | after (the index), warm | change | before, cold | after, cold |
|---|---|---|---|---|---|
| lite, JVM (`model/check`) | 347 ms | 211 ms | -39% | 637 ms | 555 ms |
| lite, native `-Ob` (as CI builds it) | 883 ms | 584 ms | -34% | 1,105 ms | 822 ms |
| lite, native `-O2` | 952 ms | 639 ms | -33% | 1,248 ms | 814 ms |
| lite, WebAssembly (Node 22.16) | 1,973 ms | 1,055 ms | -47% | 3,019 ms | 1,768 ms |
| legend-engine 4.145.0 | | 1,600 ms | unchanged code | | 10,799 ms |
| legend-pure 5.99.0 | | 4,854 ms | unchanged code | | 5,743 ms |

On the JVM, parsing stays at 87-91 ms; parsing and the model's elements (steps A to F) drop from 234 to 113 ms; the
rest of the check, every body typed, from about 132 to 101 ms. legend-engine's 1,600 ms is parsing 1,120 and compiling
461; legend-pure's cold figure follows its platform load (core 25 s, system 88 s). This morning (PR #216's record) the
two measured 1,470 and 4,664 ms: this session's machine was 5-9% slower, which does not touch lite's before and
after. Native `-O2` and `-Ob` cannot be told apart here: each was the faster on one side.

## Results: the nodeep model, and `model/elements`

| Compiler | `model/check` before | after | change | `model/elements` before | after |
|---|---|---|---|---|---|
| lite, JVM | 383 ms | 207 ms | -46% | 523 ms | 540 ms |
| lite, native `-Ob` | 778 ms | 525 ms | -33% | 2,436 ms | 2,360 ms |
| lite, native `-O2` | 758 ms | 491 ms | -35% | 2,196 ms | 2,348 ms |
| lite, WebAssembly | 1,902 ms | 950 ms | -50% | 3,324 ms | 3,050 ms |
| legend-engine | | 1,463 ms | unchanged code | | |
| legend-pure | | 4,017 ms | unchanged code | | |

`model/elements` (parsing, and the protocol JSON written) is unchanged, within the noise. On the common model lite's
`model/elements` throws ("Nesting depth exceeds limit of 64", PR #216's finding 1), so only the nodeep model compares
it. On the native and WebAssembly builds it is now the slowest of lite's calls, at over 2 s.

## The guard fix

PR #218's index first held arrays and was a `java.util.Set`; the static-state guard made it an immutable value
(8c70d968). On `//wasm:planner`, alternated against the commit before it: 998 / 931 / 930 ms warm before, 1,006 / 957
/ 967 ms after, best runs 887 against 895 ms: within the noise, perhaps 2-3% slower
([results/wasm/guard-fix-wasm.txt](results/wasm/guard-fix-wasm.txt)). The tables above are the immutable version.

## The WebAssembly toolchains

The same Java (PR #218 at 8365e487, before the guard fix) compiled three ways: TeaVM 0.15.0 wasm-gc at `ADVANCED` (the
repo's setting, `tools/teavm/TeaVmCompile.java`) and at `FULL`, both obfuscated as `//wasm:planner` is; and Web Image
from Oracle GraalVM 25i6 (`graalvm-jdk-25i6-25.0.5.1`, released 2026-11-17, under Oracle's licence), `native-image
--tool:svm-wasm -H:+UnlockExperimentalVMOptions -H:-AutoRunVM --link-at-build-time`, Binaryen 132's `wasm-as` (from
npm: GitHub's release downloads are blocked in the container), with the October adapter updated to today's exports
([scripts/WebImageExports.java](scripts/WebImageExports.java)). Web Image built in 3 min 13 s at `-O2` (its default),
and again at `-O3`. Node 22.23.5 with `--experimental-wasm-exnref`, builds alternated, ranges over three rounds.

**The model check of `model-2401`** (8 runs a process, warm = the median of runs 2 to 8;
[scripts/check-bench.mjs](scripts/check-bench.mjs) and
[scripts/check-bench-webimage.mjs](scripts/check-bench-webimage.mjs); these rounds' raw lines were not kept, only their
ranges):

| Build | module | gzip -9 | load | first check | warm check |
|---|---|---|---|---|---|
| TeaVM 0.15.0 `ADVANCED` (the repo's) | 9.44 MB | 3.44 MB | 262-292 ms | 1.57-1.68 s | 893-959 ms |
| TeaVM 0.15.0 `FULL` | 29.9 MB | 7.73 MB | 476-528 ms | 1.73-1.99 s | 822-895 ms |
| Web Image 25i6, `-O2` | 32.2 MB | 11.19 MB | 562-585 ms | 1.61-1.74 s | 866-908 ms |
| Web Image 25i6, `-O3` | 32.16 MB | 11.17 MB | not recorded | not recorded | 869-926 ms |

**Query planning** (`wasm/corpus`'s 69 queries, each parsed and planned as `wasm/differential.mjs` does; 6 passes a
process, warm = the median of passes 2 to 6; [scripts/planning-bench.mjs](scripts/planning-bench.mjs),
[results/wasm/planning-webimage-teavm.txt](results/wasm/planning-webimage-teavm.txt)):

| Build | load | first plan | first pass | warm pass |
|---|---|---|---|---|
| TeaVM 0.15.0 `ADVANCED` | 246-267 ms | 419-427 ms | 1,076-1,164 ms | 548-558 ms |
| Web Image 25i6, `-O2` | 544-585 ms | 561-603 ms | 1,190-1,300 ms | 543-561 ms |
| TeaVM 0.15.0 `FULL` | | | traps | |

- **Web Image** answers the 69 plans exactly as TeaVM does (the answers' hash equal) at the same speed. The October
  spike (`docs/WEB_IMAGE_SPIKE_2026_10_10.md`) measured it planning about nine times faster; today the two are equal.
  What closed the gap was not measured (lite's code and TeaVM's class library have both changed since, and the spikes
  ran on different machines, so only each day's ratio is comparable). Two of the spike's conditions for another look
  still hold: Web Image is only in Oracle GraalVM, under Oracle's licence, and today's build warns that its required
  option is experimental. Whether its builds are now reproducible was not re-tested.
- **TeaVM `FULL`** traps (`RuntimeError: dereferencing a null pointer`, inside the module) on 68 of the 69 queries,
  every round, while the same build checks `model-2401` correctly. Not diagnosed: a miscompile at `FULL` or something
  of lite's that `FULL` changes; the October spike's `FULL` build (the level alone changed,
  `docs/build-inventory/program/evidence/webimage/teavm-full.patch`) planned all 69.

What is left of a WebAssembly check is spread over type-checking the bodies (about 45%, `Compiler::bodyFailures`), the
parser (13%), the model build (10%) and garbage collection (14%), with no single cheap fix in the profile: the next gains
are in lite's code, not the toolchain. The profiles, as shares of the whole profiled Node process:
[results/wasm/profile-main.txt](results/wasm/profile-main.txt) (main, the one that picked these changes) and
[results/wasm/profile-index.txt](results/wasm/profile-index.txt) (with the index), summarized by
[scripts/profsum.py](scripts/profsum.py) from builds made with [scripts/TeaVmNames.java](scripts/TeaVmNames.java).
