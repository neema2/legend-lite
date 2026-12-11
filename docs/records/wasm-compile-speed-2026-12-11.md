# The WebAssembly planner's model check: a name index, TeaVM's levels, and GraalVM Web Image (2026-12-11)

**Question** (the user, 2026-12-11, after the compile-all benchmark found the WebAssembly planner the slowest of lite's
three builds): can the tab's `model/check` of a large model get under a second, and would the latest GraalVM's
WebAssembly backend (Web Image) or TeaVM's top optimisation level be faster?

**Answer.** The name index of PR #218 halves the check (about 1.9 s to about 1.0 s on TeaVM). Past that, neither
compiler setting is a lever: TeaVM `FULL` checks the model about 7% faster in a module three times larger, and traps on
every query plan; Web Image, compiling the same Java, checks the model and plans queries at the same speed as TeaVM
`ADVANCED`, with the same answers, in a module three times larger that loads twice as slowly. The October spike's
conditions for a second look at Web Image (`docs/WEB_IMAGE_SPIKE_2026_10_10.md`: an open licence, reproducible builds,
no longer experimental) still do not hold.

## Method

- **The model:** `model-2401.pure` (2,000 classes, 400 functions, three enumerations and a profile), the compile-all
  benchmark's (`docs/records/compile-all-benchmark-2026-12-11/`, PR #216).
- **The call:** the tab's own export, `modelCheckOrError({"model": ...})`, which answers `OK` and no errors for this
  model on every build; 8 runs in one process, each with a different trailing comment (so nothing is answered from a
  held model), the first reported as the cold check and the median of the other 7 as the warm one. Load is the time to
  instantiate the module and run its start.
- **Query planning:** `wasm/corpus` (69 queries over `wasm/corpus/model.pure`), each parsed and planned as
  `wasm/differential.mjs` does; 6 passes in one process, the first reported apart, the median of the rest; the answers'
  hash compared between builds (equal on both builds that plan).
- **Where:** a cloud container (shared CPU: runs vary by about 10%), Node 22.23.5 with `--experimental-wasm-exnref`,
  builds alternated, nothing else running.
- **The builds** compile the same Java (this branch's): TeaVM 0.15.0 wasm-gc at `ADVANCED` (the repo's setting,
  `tools/teavm/TeaVmCompile.java`) and at `FULL`, both obfuscated as `//wasm:planner` is; Web Image from Oracle GraalVM
  25i6 (`graalvm-jdk-25i6-25.0.5.1`, released 2026-11-17, under Oracle's licence), `native-image
  --tool:svm-wasm -H:+UnlockExperimentalVMOptions -H:-AutoRunVM --link-at-build-time`, Binaryen 132 (`wasm-as`, from
  npm: GitHub's release downloads are blocked in the container), with the October adapter
  (`docs/build-inventory/program/evidence/webimage/adapter/WebImageExports.java`) dispatching to today's `TabExports`
  names (`modelCheckOrError`, `queryParseOrError`, `queryPlanOrError`, ...). Web Image built in 3 min 13 s at `-O2`
  (the default) and again at `-O3`.

## The name index (PR #218), TeaVM `ADVANCED`

| Build | warm check, three rounds | best run |
|---|---|---|
| `main` (3b115ba9) | 1,989 / 1,871 / 1,930 ms | 1,796 ms |
| PR #218 (7518098c) | 1,140 / 1,072 / 998 ms | 930 ms |

The guard fix of PR #218 (8c70d968: the index held in unmodifiable lists and maps, no arrays, so the platform's is
constant state) against the commit before it, alternated: 998 / 931 / 930 ms before, 1,006 / 957 / 967 ms after, best
runs 887 against 895 ms: within this container's noise, perhaps 2-3% slower.

What is left is spread over the typer (about 45% of a check), the parser (13%), the model build (10%) and garbage
collection (14%), with no single cheap fix in the profile.

## The compilers, model check

| Build | module | gzip -9 | load | first check | warm check |
|---|---|---|---|---|---|
| TeaVM 0.15.0 `ADVANCED` (the repo's) | 9.44 MB | 3.44 MB | 262-292 ms | 1.57-1.68 s | 893-959 ms |
| TeaVM 0.15.0 `FULL` | 29.9 MB | 7.73 MB | 476-528 ms | 1.73-1.99 s | 822-895 ms |
| Web Image 25i6, `-O2` | 32.2 MB | 11.19 MB | 562-585 ms | 1.61-1.74 s | 866-908 ms |
| Web Image 25i6, `-O3` | 32.16 MB | 11.17 MB | | | 869-926 ms |

(Ranges over the rounds; the `-O3` build's load and first check were not recorded apart.)

## The compilers, query planning

69 queries a pass (the answers' hash equal on both builds that plan):

| Build | load | first plan | first pass | warm pass |
|---|---|---|---|---|
| TeaVM 0.15.0 `ADVANCED` (the repo's) | 246-267 ms | 419-427 ms | 1,076-1,164 ms | 548-558 ms |
| Web Image 25i6, `-O2` | 544-585 ms | 561-603 ms | 1,190-1,300 ms | 543-561 ms |
| TeaVM 0.15.0 `FULL` | | | traps | |

The `FULL` build traps (`RuntimeError: dereferencing a null pointer`, inside the module) on 68 of the 69 queries, every
round, while the same build checks `model-2401` correctly. Not diagnosed: a miscompile at `FULL` or something of lite's
that `FULL` changes; the October spike's `FULL` build (the level alone changed,
`docs/build-inventory/program/evidence/webimage/teavm-full.patch`) planned all 69.

## What it means

1. **Web Image is no longer a speed lever, for the check or for planning.** Compiling the real JDK library buys nothing
   here: the work is lite's own code (the typer, the parser), which both compilers translate about equally well. The
   October spike measured Web Image planning these queries about nine times faster; today the two plan them equally
   fast. What closed the gap was not measured (lite's code and TeaVM's class library have both changed since, and the
   spikes ran on different machines, so only each day's ratio is comparable).
2. **TeaVM `FULL` buys about 7% on the check for three times the module** (2.25 times compressed), twice the load
   time and a planner that traps. The tab stays at `ADVANCED`.
3. **The remaining second** is lite's own work (typing 2,000 classes and 400 bodies, parsing, building the model):
   the next gains are in lite's code, not in the toolchain.
