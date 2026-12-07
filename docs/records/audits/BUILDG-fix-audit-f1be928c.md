# Fix audit of f1be928c42 (parent 78c1766e53; train 1's head b5f4db7f8a)

Read only, no Bazel. Checked against B1 and B2 of `BUILDG-audit-78c1766e.md`.

## The six checks

1. **The three files match b5f4db7f8a byte for byte. CONFIRMED.** `git diff b5f4db7f8a f1be928c42 --` is empty for
   `edge/EngineAnswers.java`, `edge/PureV1Routes.java` and `edge/TestDataRoutes.java`. The commit deletes
   `EngineAnswers.run` and its javadoc, and puts back the four inline `runner.run(..., new Output.Rows(...))` calls.
2. **No other main-code change. CONFIRMED.** The commit touches eight files. The only main-code files are those three.
   The other five are AGENTS.md, BUILD.md, `OneSeamScoreboardTest`, the new plant and `tests.bzl` (the plant's line in
   COMPAT_GUARD_SRCS). G2's whole main diff against b5f4db7f8a is now four files, +82/-131: EdgeServer, EngineMount,
   LegendHttpServer and MountProvider. That is the figure BUILD.md states.
3. **The pins match the code. CONFIRMED.** I grepped the whole repository's main sources for constructions of
   `Output.Rows`, `Output.Csv` and `Output.JsonRows`. That covers qualified uses, nested imports and wildcard imports
   (none of the import forms exist), and Output's own body. The counts per top-level class:
   - ServiceTestRunner: 1 (:323; the `new Rows` at :342 is a different 4-argument record);
   - PureV1Routes: 3 (:341, :353, :414);
   - TestDataRoutes: 1 (:544);
   - LiteV1Planning: 1 (:160);
   - no other class.

   Every other `new Rows(...)` hit is a different class: testexec.Rows, CypherToPure's Rows, TsToPure's Rows. This
   equals WRITER_CHOICES. The measure reads only the product, authored and edge jars
   (`ArchitectureTest.coreAndTheHostsDoors`), so the plant, which sits in `guards_lib`, does not enter the main pin.
4. **The bite bites. CONFIRMED by reading the code.**
   - `PlantedWriterChoices` makes two Outputs, `new Output.Csv(out)` and `new Output.JsonRows(out)`. Both are real
     public variants of the sealed `Output` (`Output.java:21-36`).
   - `writerChoices` over that one class gives 2. `countMoves` against a pin of 1 emits "UP 1 -> 2 (refused...)",
     which the test requires.
   - If the measure counted nothing, the output would be "GONE ..." and the bite would fail, so it is not vacuous.
   - The plant is registered in COMPAT_GUARD_SRCS the same way the other scoreboard plants are.
5. **The AGENTS.md row and the "five places" wording match the code at f1be928c42. CONFIRMED.**
   - `MountProvider.engines()` is called once, in `LegendHttpServer#configured` (`:594`). In main code,
     `configured` is called only from `LegendHttpServer#main` (`:561`). `EdgeServer#main` calls `serve` directly and
     skips `configured`. `//core:server`'s main class is `com.legend.server.LegendHttpServer` (`core/BUILD.bazel:544`).
   - `Mount.routes` is called once, in the 6-argument constructor (`:125`).
   - `Routes.answer` is called in `ModuleHandler#handle` (`:337`). The other `answer` calls in the file are static
     methods (`SavedQueries`, `SavedCubes`, `LiteV1Api`), not the hook.
   - The guard puts all three types at `Place.SERVER` at `com.legend.server.LegendHttpServer` (`:290-295`, `:1064-1066`).
     Its raw pins are 1 per hook (`:1606`, `:1612`, `:1619`).
   - The "five" wording at AGENTS.md:225-226, 261-262 and 271-272 adds "five again since the server row" after the
     historical "four". It does not replace "four", but it is accurate.
6. **Nothing claims ruling 1's code half is done. CONFIRMED.**
   - The writer-choices javadoc (`:2264-2277`) and the RULED_LAYERS javadoc (`:1071-1073`) both say "NOT DONE".
   - BUILD.md has a section "Ruling 1's code half: NOT done" and a matching "Not done here" item.
   - AGENTS.md says nothing about ruling 1 or the choice of writer.
   - Nothing in the tree still names `EngineAnswers.run` or `theDoorsChooseTheirWriterOnceEach`, apart from BUILD.md's
     history of the revert.
   - The EngineAnswers class javadoc is train 1's text and makes no claim about a writer choice.

## Follow-ups (do not hold the landing)

- **Stale javadoc in `LegendHttpServer`. CONFIRMED.** Three places still call the edge's EdgeServer "the shipped
  binary's root": the Routes javadoc (`:60-62`), a comment at `:183`, and the `serve` javadoc at `:608`. AGENTS.md's
  row and `core/BUILD.bazel:544` both say the shipped entry is `LegendHttpServer#main`. The text dates from before G2
  (it is already at b5f4db7f8a), so it is not this commit's.
- **AGENTS.md headers. PLAUSIBLE that this needs a reword.** The one-seam table's headers still say "Its one hook" and
  "Its one call site", while the server row names three hook types. Amendment 2 already relaxes "one hook". A reword
  of the headers would remove the tension.
- **The round has not run at this head. PLAUSIBLE risk, low.** BUILD.md's round is still on 2a0f5c28. The new pins and
  the bite should be confirmed by `//compatibility/test-runner:guardrails` at f1be928c42. The pins are exact, and the
  bite's compile depends on `//core` exporting `result`; SystemArchitectureTest already uses `ResultSink.class` there,
  so that should hold.
- **Known gaps in the writer-choices measure, now documented.** It is a floor: it still misses an `Output.Rows::new`
  constructor reference and the host halves (`HostAnswers`).

VERDICT: land
