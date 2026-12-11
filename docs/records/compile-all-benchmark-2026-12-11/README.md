# The compile-all benchmark, first measurement (2026-12-11)

One generated model of 2,000 classes and 400 functions, parsed and compiled whole, every function body type-checked,
on legend-lite's three builds (JVM, WebAssembly, native), on legend-engine and on legend-pure. The tools, the model's
shapes and how to run it again: [tools/compile-bench/README.md](../../../tools/compile-bench/README.md). The raw
output of every run is in [results/](results/).

**Where it ran:** a 4-core, 15 GB Linux x86-64 cloud container, shared hardware: compare the ratios, not the
milliseconds. legend-lite at `main` 3b115ba9; legend-engine 4.145.0 and legend-pure 5.99.0 from the pinned jars; JDK
25 (the repository's remote JDK); Node 22.23.5 for the WebAssembly module (`bazel run //tools/compile-bench:wasm`
runs rules_js's Node 22.16.0); the native library at GraalVM's `-Ob` (as the default build, CI and the wheel make it)
and at `-O2` (`-c opt`). Ten runs each, one runner at a time: run 1 is cold, the table gives the median of runs 2 to
10. These numbers came from the scratch forms of the checked-in runners, timing the same calls on the same model
bytes (the generator's header comment aside); their output's format differs a little from the checked-in runners'
(the JVM's `elements_chars=` is `elements_ok=` now), so a rerun's files will not diff line for line against these.

## Results: the common model (all five compile it whole)

| | warm, the whole compile (median of 9) | of which parsing | cold: the first whole compile in a fresh process |
|---|---|---|---|
| **lite, JVM** | **339 ms** (`model/check`) | 83 ms | 2.3 s (2.7 s with the JVM's start) |
| lite, native (`-O2`) | 856 ms | | 1.1 s (+4 ms for the isolate) |
| lite, native (`-Ob`, as CI builds it) | 974 ms | | 1.2 s |
| lite, WebAssembly (Node 22) | 2,017 ms | | 2.6 s (+0.27 s to load the module) |
| legend-engine | 1,470 ms | 1,046 ms (compile 436) | 9.5 s |
| legend-pure | 4,664 ms | 1,269 ms (binding 2,257, validation 985) | 5.8 s, after loading its platform (core 19.6 s, system 80.5 s) |

lite on the JVM, warm, step by step: parsing (`PmcdParser.parseDocument`) 83 ms; parsing and elements A to F
(`Compiler.compileModel`) 221 ms; everything, every body included (`Compiler.compileFailures`) 356 ms;
`planner.Boundary.modelCheck` 339 ms. The JVM, the module and the library all run that one method,
`planner.Boundary.modelCheck`, on the same text.

The cold column is the first call in a fresh process, three processes each ([results/cold-wall.txt](results/cold-wall.txt)):
lite JVM 2.33 to 2.40 s, native `-O2` 1.05 to 1.23 s, WebAssembly 2.51 to 2.79 s, legend-engine 9.45 to 9.61 s.
legend-pure unloads the model between runs in about 36 s, not timed.

**`model/elements`** (parsing, and the protocol JSON written), on the nodeep model (2,000 classes, 360 functions,
finding 1): JVM 482 ms, native 2,439 ms (`-Ob`) and 2,365 ms (`-O2`), WebAssembly 2,239 ms. On that model
`model/check`: JVM 306 ms, native 787 ms (`-Ob`) and 738 ms (`-O2`), WebAssembly 1,776 ms, legend-engine 1,455 ms,
legend-pure 4,375 ms.

## Every compiler checks every body

Two planted-error models, not checked in (each a few lines), confirmed what each compiler checks:

- a function nobody calls that returns a String as an Integer, and a qualified property `$this.x + 'text'`: all three
  report both;
- a constraint that is not a Boolean, and a default `y: Integer[1] = 'a string'`: lite and legend-pure report both;
  legend-engine reports only the constraint (finding 3).

The audits (`audit-lite`, `audit-engine`, legend-pure's `--audit`): the common model drops nothing on any of the
three. The pure flavor:

| construct | legend-pure | legend-engine | lite |
|---|---|---|---|
| generic classes `Box<T>`, `KV<K,V>` | accepted | refused ("not authorized in Legend Engine") | accepted (lite's grammar beyond legend-engine's) |
| class multiplicity parameters `Bag<T\|m>` | accepted | refused | **refused** (a parse error at `\|`; finding 4) |
| function types in signatures and properties | accepted | refused ("not supported yet") | accepted (lite's grammar beyond legend-engine's) |
| generic functions, the copy `^$x(...)` | accepted | refused | accepted |
| quoted enumeration values `'with space'` | **refused** | accepted | accepted |
| an extended constraint's parts in any order | accepted | needs `~externalId` before `~function` | accepted |
| a default value of the wrong type | refused | **not checked**: it compiles | refused |

## Findings

1. **lite's `model/elements` fails on the common model**, on all three builds: "Nesting depth exceeds limit of 64".
   lite writes the protocol JSON and reads it back through its own reader
   (`core/src/main/java/com/legend/server/LiteV1Planning.java`, `model/elements`), whose `Json.DEFAULT_MAX_DEPTH` is
   64 (`json/src/main/java/com/legend/json/Json.java`): less than an `if` nested 10 deep or arithmetic 40 deep
   produces. legend-pure and legend-engine take that nesting; `model/check` is not affected. Not fixed here.
2. **The native library is built at `-Ob`** (GraalVM's quick build) everywhere: nothing passes `-c opt`, CI
   included. `-O2` bought 12% here (974 to 856 ms), so it is not why native trails the JVM by 2.5 times warm. An untested
   guess: the image's single-threaded Serial GC and no profile, against the JVM's parallel GC and C2. TeaVM already
   compiles the module at its ADVANCED level.
3. **legend-engine does not type-check a property's default value** (`y: Integer[1] = 'a string'` compiles);
   legend-pure and lite refuse it: a known difference, register row
   [S90](../../register/S90.md).
4. **lite refuses class multiplicity parameters** (`Class Bag<T|m>`), though it admits class type parameters.
5. **Two of these are differences from upstream with no register row** (`docs/register/`): lite refuses class
   multiplicity parameters (legend-pure accepts them; `docs/GRAMMAR_COVERAGE_CENSUS.md` lists them as a known gap),
   and lite accepts quoted enumeration values (legend-pure refuses them). This benchmark found them and created
   neither; each goes to the user to rule. (The default value's check, finding 3, is row S90.)
6. **The WebAssembly module is the slowest of lite's builds warm**: 6 times the JVM on `model/check` and 2.4 times
   the native library; the next piece of work looks for why.
