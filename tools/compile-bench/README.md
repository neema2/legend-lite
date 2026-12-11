# The compile-all benchmark

How long does it take to parse a large Pure model and compile all of it, every function body type-checked, on
lite's three builds (the JVM, the WebAssembly module, the native library), on legend-engine and on legend-pure?
These tools generate one model and time each compiler on it. They measure; they never gate: every runner is
`manual`, and the one test here (`tools_build_test`, in the `parser_equivalence` lane) only builds them (all but
`:native`: the native image is built only in the lanes that build one anyway).

The first measurement, its numbers and what it found: [the record of
2026-12-11](../../docs/records/compile-all-benchmark-2026-12-11/README.md).

## The model

`gen_model.py` writes `model-2401.pure` (29,000 lines, 1.0 MB): 2,000 classes, 400 functions, a profile and three
enumerations. Each class and function is one of 20 shapes, by its index modulo 20:

- **classes:** wide primitives with every multiplicity and defaults, single and multiple inheritance, a 100-level
  inheritance chain, constraints (plain, named, the extended `~externalId ~function ~enforcementLevel ~message`
  form), qualified properties with parameters, recursion and overloads, forward and cyclic references, enumeration
  properties, quoted property names, aggregation kinds, stereotypes and tagged values with escapes, the temporal
  stereotypes, comments, empty classes;
- **functions:** mixed Integer, Float, Decimal and Number arithmetic, strings and `format`, lambdas bound by `let` and
  called by `eval`, `if`s nested 10 deep, `fold`, `map` and `filter` over new instances, mutual recursion across
  packages, overloads, `match` over types, dates and `DurationUnit`, `cast(@T)` and `instanceOf`, arithmetic 40 deep,
  a cross-package call graph with forward references, maps and pairs, 60-statement `let` chains.

The build generates three models from it (`:models`): **common** (`model-2401.pure`, the benchmark: all five
compilers accept it whole), **pure** (`--flavor pure`: generic classes and functions, function types in signatures
and properties, the copy form `^$x(...)`, which legend-engine refuses) and **nodeep** (`--drop f15,f5`: the common
model without its two deepest function shapes, which lite's `model/elements` answers; the record's finding 1).

"Compile all" is each compiler's whole check: legend-pure compiles every body always; lite's `model/check`
(`Compiler.compileFailures`) and legend-engine's `Compiler.compile` type-check every function body, qualified
property and constraint, functions nobody calls included. legend-engine does not check a property's default value
(the record's finding 3).

## The runners

Every runner takes `--flavor common|pure|nodeep` (the default common), `--model FILE` (any file, relative to the
directory `bazel run` starts in) and `--runs N` (default 10). Each run reads a distinct text (the model and a comment
naming the run), so no cache keyed by the text answers a later run: run 1 is cold, runs 2 to N are warm. Each prints
one `RESULT` line a run.

| Runner | Times |
|---|---|
| `bazel run //tools/engine-runner:compile_all_bench -- lite` | lite on the JVM, step by step: `PmcdParser.parseDocument`, `Compiler.compileModel` (A to F), `Compiler.compileFailures` (everything), and `model/check` and `model/elements`, directly and through `planner.Boundary`, the members the module and the library run |
| `... compile_all_bench -- litecheck` | `planner.Boundary.modelCheck` alone, so run 1 is a true first call |
| `... compile_all_bench -- engine` | legend-engine 4.145.0: `PureGrammarParser.parseModel`, then `Compiler.compile` |
| `bazel run //tools/compile-bench:wasm` | lite's WebAssembly module (`//wasm:planner`) on Node: `modelCheckOrError`, `modelElementsOrError` |
| `bazel run //tools/compile-bench:native` | lite's native library (`//native:compiler`) through ctypes: `lite_model_check`, `lite_model_elements`; `bazel run -c opt` builds it at `-O2`, the default at `-Ob`, as CI and the wheel do |
| `bazel run //tools/reference:compile_all_bench` | legend-pure 5.99.0's own compiler (the interpreted `PureRuntime`): the platform loaded once (`PLATFORM`), then the model compiled each run, with the runtime's phases (parsing, binding, validating) |

`audit-lite` and `audit-engine` (and `--audit` for legend-pure) are not timings: they compile, blank each element
the compiler refuses (keeping its lines, so later line numbers hold) and go again, listing every element dropped and
why. They are how the flavors were checked: the common model drops nothing on any of the three.

`run_all.sh OUT_DIR [RUNS]` runs them all over the common and nodeep models, one at a time, and `summarize.py
FILE...` prints, per file and metric, run 1, then the median and minimum of the warm runs. On a quiet machine:
these time things.
