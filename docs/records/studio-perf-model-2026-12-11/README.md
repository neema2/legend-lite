# The compile-all benchmark on Studio's performance model (2026-12-11)

**Question** (the user, 2026-12-11): run the same comparison as the name index's record
([../name-index-speed-2026-12-11/README.md](../name-index-speed-2026-12-11/README.md)) on the Pure file Studio's
review uses, `model-2401-elements.pure`.

**Answer.** Every compiler checks the file without an error. Warm, lite on the JVM checks it in 130 ms, about 7 times
faster than legend-engine (896 ms) and 19 times faster than legend-pure (2,461 ms). Lite's WebAssembly module (677 ms)
is faster than legend-engine on the JVM. Every compiler is faster on this file than on the benchmark's own model
(the last column below). The file is smaller (648 KB against 1.0 MB) and every class and function has the same simple
shape, which likely explains most of it; that was not measured, and the two models ran in different containers.

## Method

- **The model:** `fixtures/legend-lite-perf-models/model-2401-elements.pure` of `goldmansachs/legend-studio`, branch
  `review-perf-models`, commit `815cea5c9c4378c3b0c6963c391635db2cdac5df`, used unchanged: 647,650 characters,
  sha256 `9cbef3754c7d18e9ea876957c19687d01e49aad577bffe3f8136255f8883da05`. 2,000 classes in 20 packages, each with
  8 optional `String` properties, an `Integer`, a link to the next class and a derived property; 400 functions, each
  `$xs->filter(x|$x.n > i)->map(x|$x.label())`. It is not copied here: its folder's README says the folder is for
  review and measurement only, and gives the generator that writes it (the `synth(2000)` of the text-mode probe, PR
  #134).
- **The runners:** the compile-all benchmark's six (`tools/compile-bench/`), each with `--model` and 10 runs, one at a
  time ([scripts/run.sh](scripts/run.sh), `run_all.sh`'s own commands). "Compile all" is each compiler's whole check,
  every function body type-checked. Run 1 is cold (for lite's JVM, run 1 follows an untimed check, as in the earlier
  records); warm is the median of runs 2 to 10. Every runner checks each run's answer: lite answered no errors on
  every build, legend-engine and legend-pure `ok=true`.
- **Lite:** `main` at `43a81d7a`, the name index (PR #218) included.
- **Where:** a 4-core, 15 GB shared cloud container, minutes after it restarted. This run is noisier than the earlier
  records: the fastest runs are 10-40% under the medians, and native `-O2` came out slower than `-Ob`, which the
  earlier record could not tell apart either. Compare the ratios. JDK 25; Node 22.16.0 (Bazel's); legend-engine
  4.145.0 and legend-pure 5.99.0 from the pinned jars.

## Results: the whole check

| Compiler | warm median | fastest run | cold (run 1) | the benchmark's model, warm |
|---|---|---|---|---|
| lite, JVM (`model/check`) | 130 ms | 96 ms | 218 ms | 211 ms |
| lite, native `-Ob` (as CI builds it) | 308 ms | 204 ms | 404 ms | 584 ms |
| lite, native `-O2` | 365 ms | 215 ms | 513 ms | 639 ms |
| lite, WebAssembly (Node 22.16) | 677 ms | 512 ms | 1,331 ms | 1,055 ms |
| legend-engine 4.145.0 | 896 ms | 784 ms | 7,929 ms | 1,600 ms |
| legend-pure 5.99.0 | 2,461 ms | 1,848 ms | 2,320 ms | 4,854 ms |

The last column is the name index's record's "after" column: measured earlier the same day, in another container, on
PR #218 merged locally with PR #216, not on `main` at `43a81d7a`, which holds other merges since.

- **Lite on the JVM:** parsing 66 ms; parsing and the model's elements (steps A to F, `Compiler.compileModel`) 85 ms;
  the whole check (`Compiler.compileFailures`, every body typed) 125 ms, so typing the 400 bodies and 2,000 derived
  properties is about 40 ms.
- **legend-engine** spends almost all its time parsing: 778 of its 896 ms, and 119 ms compiling these simple bodies.
- **legend-pure:** its cold figure follows its platform load (core 19.4 s, the rest 83.4 s).
- **The WebAssembly module** loads in 305 ms; the native library's isolate starts in 5 ms at `-Ob` (531 ms at `-O2`
  in this run).

## Results: `model/elements`

`model/elements` (parse, and write the model as protocol JSON: 7.1 million characters here) is still lite's slowest
call, as in the earlier records:

| Build | warm median | fastest run | cold |
|---|---|---|---|
| lite, JVM | 401 ms | 284 ms | 659 ms |
| lite, native `-Ob` | 1,804 ms | 1,459 ms | 2,431 ms |
| lite, native `-O2` | 1,914 ms | 1,394 ms | 1,776 ms |
| lite, WebAssembly | 2,873 ms | 2,398 ms | 2,296 ms |

## The files

- [results/](results/): each runner's output, and [results/SUMMARY.txt](results/SUMMARY.txt), the table
  `tools/compile-bench/summarize.py` prints from them.
- [scripts/run.sh](scripts/run.sh): the run, `run.sh MODEL_FILE OUT_DIR [RUNS]`.
