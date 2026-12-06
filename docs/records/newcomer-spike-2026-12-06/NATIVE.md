# Newcomer spike: adding one Pure function to the core (2026-12-06)

A measurement of what stops a capable engineer who is new to the repository from adding a platform function end to
end. The running log, entry by entry with times and costs, is `LOG.md` beside this file. Branch
`claude/newcomer-native-f4703r` (scratch; no PR).

Times are an agent's wall clock (19:54 to ~20:30 UTC, about 35 minutes of a 4-hour box). A human reads far slower, so
the "read" volume in the log is the better guide to a person's cost; my estimate for a strong human newcomer is
**1.5 to 3 days**, most of it spent finding where things are, the generator's two-pass trick, and the guards.

## 1. Did it finish?

**Yes.** `meta::pure::functions::string::lastIndexOf`, both overloads (`(str, toFind)` and `(str, toFind, fromIndex)`),
now type-checks and lowers to SQL; it runs correctly on DuckDB, H2 and SQLite (lite's in-process databases), checked
against Java's own `String.lastIndexOf` on legend-pure's own test cases.

**Why this one.** The suggested signals found nothing: DuckDB's PCT expected failures hold no missing function, and
H2's 224 are H2-dialect gaps, not missing functions. So I cloned legend-pure at the pinned release and diffed its
function declarations against `native-membership.tsv`. `lastIndexOf` was the one small, real, everyday function missing:
a native in legend-pure, not tagged for PCT (so PCT never sees it), with a precise spec (Java's `String.lastIndexOf`)
and legend-pure's own tests to copy. Its 3-argument form was a known "Unimplemented" row in the implementation table.

**Size:** 23 files, +200 / -20 lines (outside the records). 3 of the files are generated (`Pure.java`,
`native-claims.tsv`, `prelude.pure`); 20 are hand-edited:
- the membership row (`native-membership.tsv`, 2 rows) and the lowering rule (`Scalars.java`, +23);
- a new semantic SQL operation `SqlFn.STRPOS_LAST` (the last match's place), its typing, a shared helper in
  `AnsiSqlRenderer`, and an arm in all 12 dialects (most one line; H2 its own `LOCATE(sub, s, -1)` helper);
- one test class (`exec/LastIndexOfTest`, 113 lines);
- three guard/ledger updates (SQLite's `OPERANDS_IN_A_QUERY`, compatibility's `SqlFnSortedTest`, spec's
  `ratchets.tsv`).

A new `SqlFn` was needed only because lite's H2 dialect writes `REVERSE_STRING` as `reverse()`, which H2 2.5 does not
have. That is a **known gap**: PCT pins `testReverseString` on H2 as an expected failure with that very message
(`Test_LegendLite_H2_EssentialFunctions_PCT`, `whole-failures.tsv`). A newcomer meets it only at run time; a composition
of existing operations would otherwise have been 2 files plus a test.

## 2. Top obstacles, ranked by cost

1. **No "how to add a function" guide.** (Largest. For a human: half a day to a day.) Nothing in README, FAQ,
   `core/README.md` or `docs/` says: add a membership row → run the generator → write a rule in `Scalars` → test with
   `TestBackends.inProcess()`. I learned it by grepping how `cbrt` and `indexOf` are wired. A plain scalar touches ~12
   kinds of places (SqlFn, every dialect, SqlTyping, DynaFn, Pure.java twice, Scalars, three TSVs, PCT pins), and
   which of them are generated is written only in `core/BUILD.bazel` comments. What would have helped: one page,
   "Adding a platform function", with that recipe, the generated-vs-hand-written list, and the guards to expect.
2. **The generator's chicken-and-egg.** A rule that names the new generated constant (`Pure.AT_STRING_LAST_INDEX_OF`)
   breaks the generator, because the claims generator compiles core with the committed `Pure.java`:
   `Scalars.java:1407: error: cannot find symbol ... AT_STRING_LAST_INDEX_OF`. The way through (revert the rule,
   generate, restore it, generate again: the claims read `UNCLAIMED` after one pass, `SCALAR_RULE` after two) is
   written nowhere; I guessed it. What would have helped: the recipe saying so, or the generator writing `Pure.java`
   before it compiles core for the claims.
3. **Stale and misleading pointers.** `core/README.md` says `mvn -pl core test` (Maven was retired 2026-09-22); the
   membership file says it is "RETIRING ... the implementation table (`implementation-table.tsv`) is the surface", but
   that file does not exist; `FUNCTION_REGISTRY.md` and `native-dispatch-llvm-style.md` are about the deleted engine;
   `NATIVE_PROTOCOL_DESIGN` is about a wire protocol, not natives; `UPSTREAM_BOUNDARY_PROGRAM.md` holds the real history
   in a single ~3,000-character table cell. Each cost reading time and trust.
4. **Finding a candidate.** No in-repo list of "upstream functions lite lacks". The PCT expected-failure lists do not
   show it (an un-PCT-tagged function is never run). I needed a clone of legend-pure and a regex. What would have
   helped: a generated "unimplemented natives" list (the implementation table already counts 69).
5. **Guards in other modules.** The two guards a core contributor cannot anticipate live outside `core/`:
   `compatibility/.../SqlFnSortedTest` (every `SqlFn` sorted PRODUCT or EDGE_ONLY) and `spec/.../ratchets.tsv` (the
   implementation-kind counts). Only the system guard target (`//compatibility/test-runner:guardrails`, 6.5 minutes)
   finds the first. `ImplementationTableTest`'s message ("implementation kinds ==> expected: <{...}> but was: <{...}>")
   does not say where the pin lives or how to move it (`bazel run //spec:update_ratchets`).
6. **Bazel setup per target set.** `tools/cloud-distdir.sh` seeds only the targets it is given; the generator, the
   spec tests and PCT each needed their own run after a `403 Forbidden` (about a minute each once known). The first
   setup took 5 minutes.
7. **The concepts.** The prelude (`prelude.pure`, which the generator silently edited: legend-pure's `lastIndexOf` body
   was removed from it), membership vs claims vs the implementation table, `MAY_SKIP_AN_ARGUMENT`, "queried
   operands" on SQLite, editions. None blocked me, but none is explained for a newcomer.

**Guards that worked well:** javac's exhaustive dialect switches (the list of places to touch was mechanical);
`SelectMergeQueriedOperandsTest` ("SQLite ... does not declare them (OPERANDS_IN_A_QUERY) ... <[STRPOS_LAST]>") and
`CodeShapeGuardrailTest` ("H2.call is 253 lines (limit 250) — split it") said exactly what to do.

## 3. What helped, and what was noise

**Helped:** AGENTS.md's pipeline (A→K) and layer table (the lowering may not know the dialect → a new `SqlFn` was the
right fix, not an H2 special case); invariant 3/3a's "new native = new MIR variant + new render arm" and "no
`default ->`"; "the fast dev loop" (`--test_filter`, narrow runner first); common mistake 12 ("H2 has no lists" is
lite's dialect, not H2) which primed me to treat the H2 `reverse` failure as lite's dialect bug; `CLOUD_SESSIONS.md`.
Javadoc in `Scalars.indexOfText` and `SubstringRangeTest` were the best templates in the repository.

**Noise for this task:** almost all of AGENTS.md's middle (the editions, the one-seam goal, the print rule, the text
rule, the equality rule, the standing-documents table, the session/lane orchestration) — roughly 90% of its ~700
lines. It is written for the maintainers' ongoing programs, in their history's vocabulary ("the user's ruling of
2026-11-27", "step 6B", "L4", "D71"), and a newcomer cannot tell which parts bind a small change. The rule "a pin moves
only with a dated justification" was relevant and I followed it.

## 4. The loop

- **One edit → one test result:** about **1 minute** (`bazel test //core:core_tests_exec --test_filter=...`, warm).
- **A generator run:** about 1 minute, but needed **twice** per change that adds a rule (obstacle 2).
- **"Nothing else broke":** core (`//core:core_tests`, guards, census, generated diffs) **4 minutes**; the system and
  spec guards plus the edge tests **9 minutes**; PCT channel A on DuckDB and H2 **8 minutes** (all 11 targets green, nothing moved): about **21 minutes** of runs in all, after about 7 minutes of one-time setup. The full corpus and the
  other databases' lanes were not run (no credentials or embedded servers set up for this spike).
- **First Bazel setup:** 5 minutes, plus about a minute per new target set.

## 5. What would need the maintainer's ruling before a merge

1. **The spec ratchets moved** (`ratchets.tsv`: Intrinsic 846→848, Body 2016→2015, Unimplemented 69→68) — a measured
   ratchet, moved with the reason in the commit as its header asks. A contributor cannot know whether that is theirs
   to move.
2. **A new `SqlFn`, `STRPOS_LAST`**, sorted PRODUCT in `SqlFnSortedTest` (a guard file: AGENTS says a pin moves only
   with a dated justification; I wrote one) and added to `MAY_SKIP_AN_ARGUMENT` (its reverse form is a CASE). The
   vocabulary's growth is the maintainer's call (`DUCKDB_FUNCTION_COVERAGE.md` says "`SqlFn` must not grow").
3. **Nine dialects untested**: Postgres, MariaDB, MySQL, ClickHouse, Trino, Snowflake, BigQuery, Databricks and MongoDB
   get the shared reverse form, never run. The database lanes would have to run.
4. **legend-engine's edition:** legend-engine has a Java handler for `lastIndexOf` but no relational spelling. Whether
   its door should answer Pure's meaning in a store query (what it now does) or refuse is a question for the editions'
   rules; no register row was added, as lite's answer is Pure's own.
5. **The prelude edit** the generator made (legend-pure's 2-argument body removed, now a native): presumably intended,
   but a contributor cannot judge it.
6. **The known H2 `reverse()` gap** in `REVERSE_STRING` (PCT's pinned `testReverseString` failure on H2): routed around, not fixed.
