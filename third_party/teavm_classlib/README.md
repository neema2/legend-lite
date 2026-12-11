# TeaVM's class library, corrected where lite needs it exact

The browser build (`//wasm:planner` and every other `teavm_wasm` target) is TeaVM's compile of lite's Java. TeaVM
cannot compile the JDK's own class library, so it ships its own rewrite, and the conformance test
(`//wasm:conformance_test`, against the JDK) found that rewrite answering differently where lite needs it exact, and
the tab's profile found it answering slowly where the JDK's is constant-time. This package corrects the number
conversions (PARK-23; `docs/WEB_IMAGE_SPIKE_2026_10_10.md`, step 2), the unmodifiable wrappers' lookups
(`docs/build-inventory/program/TEAVM_UNMODIFIABLE_DESIGN_2026_10_11.md`), and a map key set's lookups and
`List.copyOf`'s copies (the WebAssembly planner's profile on `main`,
`docs/records/name-index-speed-2026-12-11/results/wasm/profile-main.txt`). `teavm_wasm`
(`//tools/teavm/defs.bzl`) puts this package's jar first on TeaVM's class path, so these classes are the ones compiled.

## What is here

| File | From | What changed |
|---|---|---|
| `src/.../impl/text/ExactDecimal.java` | new | The decimal `Double.toString`/`Float.toString` write and the value `Double.valueOf`/`Float.valueOf` read, exactly as the Java SE specification says |
| `src/.../java/lang/TAbstractStringBuilder.java` | TeaVM 0.15.0 | `append(float)` and `append(double)` take their digits from `ExactDecimal` (`FloatAnalyzer`/`DoubleAnalyzer` could choose a longer decimal or the other last digit) |
| `src/.../java/lang/TDouble.java` | TeaVM 0.15.0 | `parseDouble` reads through `ExactDecimal` (it kept 19 digits and dropped the rest; `DoubleSynthesizer` could land a unit off; hex floats were refused) |
| `src/.../java/lang/TFloat.java` | TeaVM 0.15.0 | `parseFloat` likewise, rounded once from the text |
| `src/.../java/math/TBigDecimal.java` | TeaVM 0.15.0 | `equals` compares bit lengths first (`0` equalled a large value); `dividePrimitiveLongs`'s half-way test no longer overflows past 2^62; `precision()` and the rounding's digit counts are exact (the string constructor stored a miscounted precision, `-0.000123` counting 7), and `inplaceRound` no longer skips a value its lower-bound estimate undercounts; `doubleValue`/`floatValue` are the nearest value |
| `src/.../java/util/TAbstractMap.java` | TeaVM 0.15.0 | The key set answers `contains`, `remove` and `clear` through the map (`containsKey`, `remove`, `clear`) instead of scanning the entry set's iterator: an unmodifiable map's `keySet().contains`, which the compiler asks of the boot layer's functions once per function of a model, scanned the whole platform each time. TeaVM's own change, released in 0.16.0 (its `TAbstractMap.KeySet`, `teavm-classlib-0.16.0-sources.jar`, SHA-1 `829ee9be2978a835f8b462d6a8ac5efed96a4945`), ported onto 0.15.0's file, `remove`'s answer included (false for a key mapped to null, as TeaVM's) |
| `src/.../java/util/TList.java` | TeaVM 0.15.0 | `copyOf` answers an immutable list (`List.of`'s, `Collections.singletonList`'s and `emptyList`, a `copyOf`'s or `Stream.toList`'s own) as it is, instead of copying it; a null in it is refused, as the copy refuses one. The answer is an equal unmodifiable list either way; only its identity differs from the JDK's, which copies `singletonList`'s, `emptyList`'s and `Stream.toList`'s lists. Lite's records copy every list they are handed, most of them copies already. Lite's own change: TeaVM 0.15.0 to 0.17.1 copy every time |
| `src/.../java/util/TCollections.java` | TeaVM 0.15.0 | `unmodifiableSet` and `unmodifiableMap` answer `contains`, `containsAll`, `isEmpty`, `get`, `containsKey`, `containsValue` and `size` from the wrapped instance, as the JDK's do (0.15.0's overrode `iterator`, `size` and `remove` only, so each lookup scanned through the iterator: the tab's 3.6 s boot and 4 s compile of a 200-class page). TeaVM's own fix, master `5971683cf1` (2026-10-01), released in 0.16.0; ported onto 0.15.0's file |

The seven TeaVM files are TeaVM 0.15.0's own (`teavm-classlib-0.15.0-sources.jar`, SHA-1
`219bbc2b52db85becfab06140f042c6925a53258`), Apache 2.0: their headers are kept, each carries a notice of what changed,
and `NOTICE` is TeaVM's. The rest of each file is as TeaVM wrote it (one Error Prone check is off for the package, for
TeaVM's `a != a` NaN test).

## Clean room

`ExactDecimal` was written from the Java SE 25 API specification of the four methods, IEEE 754's round-to-nearest-even,
Giulietti, "The Schubfach way to render doubles" (2020, for how the interval that rounds to a value is set out) and
Clinger, "How to read floating point numbers accurately" (PLDI 1990) -- never from OpenJDK's code (GPL 2 with the
Classpath Exception) or any other implementation's. The error messages are the JDK's as observed from outside. Its tests
compare with the JDK's behaviour; their inputs are generated, not taken from OpenJDK's tests.

## How it is held

- `:tests` (JVM): `ExactDecimal` against the JDK -- random bits, every power of two, decimals as people write them,
  random decimals of up to 25 digits, the decimals exactly halfway between neighbours and a hair either side, the
  specification's grammar with its edge cases, `BigDecimal.doubleValue`/`floatValue` -- and the corrected `TBigDecimal`
  (plain Java, so it runs on the JVM) against `java.math.BigDecimal`: precision and rounding to a precision, both
  divisions, `equals`, the conversions, at every long extreme and each digit count's edge. Before landing, the same
  comparison ran three times at nine million values per family without a difference
  (`docs/build-inventory/program/evidence/teavm-numbers/`). The corrected `TCollections` wrappers against the JDK's
  contract: a counting set and map, wrapped, answer their lookups right and open no iterator, and still refuse every
  mutation. The corrected `TAbstractMap` key set against the same contract (lookups and removals open no entry
  set; through the unmodifiable wrapper, mutation refused), and `TList.copyOf` (an immutable list answered as it is,
  every other collection copied, a null refused either way). The measured effect of the wrappers on the production
  module is
  `docs/build-inventory/program/evidence/teavm-unmodifiable/` (boot 3,575 to 299 ms; a 200-class page 3,975 to 73 ms).
- `//wasm:conformance_test` (the compiled module): every number family it probes (a double's and a float's text both
  ways, BigDecimal) equal to the JDK; what still differs elsewhere is `//wasm:conformance-known.tsv`, which only
  shrinks.

## Upstream, and when this goes

Each fix is offered to TeaVM under its own licence (TeaVM issue #735 is the double round trip; `TCollections` and
`TAbstractMap` are TeaVM's own changes, already in 0.16.0, so they are deleted at that bump; `TList.copyOf` is lite's own
change, not in any TeaVM release (0.17.1 still copies) and not offered upstream yet (offering it is the user's call),
so it stays at a bump and is re-ported: the one class here kept for a change of lite's own). When a TeaVM release carries a fix, its file here is deleted in the same change as the version bump; when none is left, so is the package
and `teavm_wasm`'s `_classlib_fixes`. A TeaVM bump must re-port these files onto the new version's sources first: they
replace TeaVM's classes whole.
