# Newcomer spike: adding one backwards-compatibility case (2026-12-06)

A measurement, not a ruling. One session played a capable engineer new to the repository and added one compatibility
case end to end, learning only from the repository's own documents and code. The running log, with times, is
`LOG.md` beside this file. **Wall-clock:** 19:54 to 20:04 UTC, about 10 minutes for an agent. The human-reading
estimates in the log put the same path at roughly 2 to 3 hours for a person, almost all of it spent finding things.

## 1. Did it finish? What was added?

**Yes, up to the point where a maintainer must rule.** The case is `mod` and `rem` with a negative operand: three
requests over the `qty` column and two over literals. Each was answered by legend-engine 4.145.0 (on H2 and on DuckDB)
and by lite at legend-engine's door, and both answers are pinned.

| File | Change |
|---|---|
| `tools/engine-runner/src/test/resources/batteries/substring_indexof.tsv` | +5 requests, +4 comment lines |
| `tools/engine-runner/src/test/resources/batteries/engine_h2_answers.tsv` | +5 (written by the oracle) |
| `tools/engine-runner/src/test/resources/batteries/engine_duckdb_answers.tsv` | +5 (written by the oracle) |
| `pct/batteries/agreement_engine_h2.tsv` | +5 rows, header counts (written by the tool) |
| `pct/batteries/agreement_engine_duckdb.tsv` | +5 rows, header counts (written by the tool) |

- **9 hand-written lines in one file.** Everything else was generated.
- **No core code, no test-runner main code, no BUILD file.**
- **No register row was added:** the rules say a row needs the user's ruling (section 6).

**The answers:**

| Request | legend-pure (read) | legend-engine on H2 (asked) | legend-engine on DuckDB (asked) | lite on H2 | lite on DuckDB |
|---|---|---|---|---|---|
| `mod(-7, 3)` | 2 | **-1** | 2 | 2 | 2 |
| `(qty - 5)->mod(3)`, qty 1..7 | 2,0,1,2,0,1,2 | **-1,0,-2,-1,0,1,2** | 2,0,1,2,0,1,2 | 2,0,1,2,0,1,2 | 2,0,1,2,0,1,2 |
| `(qty + 1)->mod(-3)` | **raises** (`BigInteger.mod`, modulus not positive) | 2,0,1,2,0,1,2 | -1,0,-2,-1,0,-2,-1 | -1,0,-2,-1,0,-2,-1 | -1,0,-2,-1,0,-2,-1 |
| `rem(-7, 3)`, `(qty - 5)->rem(3)` | -1 (truncated) | agrees | agrees | agrees | agrees |

- **Verdicts:** DuckDB 5 of 5 AGREE. H2 2 AGREE and 3 DIFFER: `col.m01`, `col.m03`, `lit.m01`.
- **The SQL legend-engine sent:** H2 `mod((qty) - 5, 3)`; DuckDB `cast(fmod((qty - 5),3) as integer)`. Lite writes a
  floored mod on both databases.

**The findings:**
1. **legend-engine departs from Pure on H2 for a negative dividend.** Lite answers Pure's way there. Under AGENTS.md's
   upstream-fidelity tenet this is a departure that must be posted to the user and ruled as a register row. Today it
   is only pinned as DIFFER.
2. **A negative divisor:** Pure raises, while lite and legend-engine both answer numbers.
   - legend-engine's two databases even disagree with each other.
   - AGENTS.md lists "a NULL where Pure raises" as never accepted for cost. A value where Pure raises looks like the
     same class of difference.
   - So this is a lite-vs-Pure difference with no register row. It is a defect or a ruling for the maintainer, not
     the newcomer.

## 2. The obstacles, ranked by cost

The costs are human-equivalent estimates (an agent read them in seconds).

1. **The right tool is undocumented where a newcomer looks.** About 45 minutes.
   - The tool is the oracle's batteries: a TSV of requests, legend-engine's answers pinned by
     `bazel run //tools/engine-runner:update_batteries`, and lite's agreement pinned by
     `bazel run //pct:update_batteries`. It is exactly "a Pure expression whose legend-engine answer is pinned in a lite
     test", and it needs only data.
   - I found it from comments in `tools/engine-runner/BUILD.bazel` and `pct/BUILD.bazel`. The only prose about it is a
     dated record, `docs/records/compat-homework/H7-engine-lane.md` section 3.
   - Nothing a newcomer reads names it: not AGENTS.md, README, FAQ, `tools/engine-runner/README.md`, or `docs/`
     file names.
   - **What was needed:** a one-page `docs/CONTRIBUTING_COMPATIBILITY.md` linked from AGENTS.md and README. It would
     cover choosing a form, adding a request, the two commands, the verdicts, and what to do about a DIFFER.
2. **AGENTS.md points to the wrong method for asking legend-engine.** About 20 minutes.
   - For "ASKED of the engine runner" it cites `docs/result-boundary-homework/README.md` section 7. That is a research
     record whose recipe is a hand-written Java probe: symlink a 600 MB classpath, `javac` a main against
     legend-engine's internals.
   - The oracle replaced this, and the doc does not say so.
   - **What was needed:** that pointer aimed at the oracle (`GoldenRunMain`, `plan`, `execute_plan`, the batteries).
3. **"The corpus" names two things, and the obvious doc is the other one.** About 15 minutes.
   - `docs/RUNNING_THE_CORPUS.md` is the stress corpus.
   - The relational corpus is described in `docs/LEGEND_ENGINE_TEST_PORTING.md` and `MinimalCorpus`'s javadoc. It
     already discovers every `<<test.Test>>` in legend-engine's `core_relational` tree, minus legend-engine's own
     exclusion stereotypes.
   - So form 1 of the task ("a relational test lite does not run yet") has essentially no candidates inside that tree.
     Adding another upstream tree is a harness change, not data.
   - **What was needed:** one sentence saying this, plus a map of the test homes.
4. **No doc says what to do when lite differs.** About 20 minutes.
   - The rules are in AGENTS.md's upstream-fidelity tenet and the register's header: post the departure to the user,
     add a row, and a row nobody ruled is a defect.
   - The tools do not enforce any of it. `update_batteries` pins a DIFFER silently and `//pct:batteries_test` passes.
   - The register is 562 KB, with provisional ids "allocated by the compat owner". A newcomer cannot tell how to get
     an id or who rules.
   - **What was needed:** a stated route, for example "open an issue with the expression, both answers and the pinned
     rows; the maintainer allocates the id and rules". A guard could also require each DIFFER pin to name a register id.
5. **The pinned source trees are not there by default.** About 15 minutes.
   - The register cites evidence in `$(bazel info output_base)/external/+http_archive+legend_{pure,engine}_src`. The
     oracle's targets do not fetch them (they use jars).
   - A direct fetch fails with 403 (the known cloud trap). `CLOUD_SESSIONS.md`'s fix (`tools/cloud-distdir.sh --log`)
     worked first time.
   - Meanwhile I read the `.pure` files out of the pinned jars. A newcomer would have to guess whether that counts as
     "the pinned sources" (guess #2 in the log).
   - **What was needed:** one fetch command in the contributing page.
6. **The only battery file is named `substring_indexof.tsv`.** About 5 minutes.
   - A mod case does not belong in it by name.
   - A second battery file needs edits to `_BATTERIES` in `tools/engine-runner/BUILD.bazel` and `_BATTERY_REQUESTS` in
     `pct/BUILD.bazel`, both single-file today.
   - **What was needed:** a glob of `batteries/*.tsv`, or a neutral name.
7. **Reading upstream's source predicted the wrong answer.** No cost here, but a trap.
   - `extensionDefaults.pure:254` writes mod as `mod(mod(a, b) + b, b)`, which is lite's own text.
   - legend-engine actually sent H2's plain `mod` and DuckDB's `fmod`.
   - Only asking the oracle settled it. The "read or ask" rule should say: read for Pure's meaning, ask for
     legend-engine's answer.

**Not obstacles:**
- No guard stopped any edit.
- No build broke.
- Nothing waited longer than about a minute.

## 3. How legend-engine's answer was obtained

**Asked, not guessed.** I ran `bazel run //tools/engine-runner:update_batteries`. It runs legend-engine 4.145.0's own
`PlanGenerator` and `PlanExecutor` in-process, on the goldens' H2 model and on a DuckDB file seeded from it. That took
about 1 minute, including building the runner. The SQL it sent is in
`bazel-bin/tools/engine-runner/batteries/<db>/engine.jsonl`.

legend-pure's meaning was read in the pinned 5.99.0 sources:
- the documentation and function tests: `platform/pure/essential/math/operation/mod.pure`;
- the implementations: compiled `CoreHelper.java:580` and interpreted `natives/.../Mod.java:53`, both
  `BigInteger.mod`.

**Hard?**
- Once found, trivial: one data line and one command.
- Finding it was the whole cost: obstacles 1 and 2.

## 4. What helped and what was noise

**Helped:**
- `docs/CLOUD_SESSIONS.md`: short, and its 403 fix worked as written.
- AGENTS.md's upstream-fidelity tenet: it states clearly what a difference obliges ("posted ... LEDGERED ... a row the
  user did not rule is a defect").
- The fast dev loop section: narrow runners, background runs.
- `Batteries.java`'s javadoc: the answer format and the verdicts.
- `H7-engine-lane.md` section 3, once found.
- `SEMANTICS_REGISTER.md`'s header: its rules and kinds.

**Noise for this task:**
- Nearly all of AGENTS.md: about 700 lines on editions, seams, hooks, the print rule, the equality rule, the step
  programs, and the pushing-to-main history.
- Its "Standing documents" table: ten dated programs, none about contributing a test.
- The register's rows are long dated paragraphs. S127 is one table cell of about 6 KB.
- `docs/` has 464 files, and `GATES.md` is 2.4 MB.
- The FAQ's "Contributing" section is one line ("open an issue").

## 5. The loop: one edit to one result

| Step | Time |
|---|---|
| Setup (first time): `tools/cloud-distdir.sh //tools/engine-runner:update_batteries //pct:batteries_test` | about 3 minutes |
| Edit the TSV, then legend-engine's answer: `bazel run //tools/engine-runner:update_batteries` | about 1 minute |
| lite's answer and the verdict: `bazel run //pct:update_batteries` | 39 seconds |
| Confirm: `bazel test //pct:batteries_test` | 1 second |

So an edit reaches both answers and a verdict in about 2 minutes, warm. A first corpus fetch I started by mistake
(`//spec:corpus_one`, before realising form 1 had no candidates) was far slower and was abandoned.

## 6. What needs the maintainer's ruling

1. **H2's negative dividend** (`col.m01`, `lit.m01`): legend-engine answers H2's truncated MOD, and Pure and lite answer
   the never-negative mod.
   - Under the upstream-fidelity tenet lite answers Pure's way, and the departure is posted and ledgered.
   - Needed: a ruled register row (kind outcome; evidence: the five pinned rows, `extensionDefaults.pure:254`, the
     engine plan text). It also goes into `DIFFERENCES_FROM_LEGEND_ENGINE.md`.
   - Proposed wording, not landed: "`mod` with a negative dividend: legend-engine on H2 answers the database's
     truncated MOD (`mod(-7, 3)` is -1); legend-pure and lite answer 2, as legend-pure's PCT `testModWithNegativeNumbers`
     pins; on DuckDB legend-engine agrees."
2. **A negative or zero divisor** (`col.m03`): legend-pure raises (`BigInteger.mod`, "modulus not positive"). Lite answers
   the database's negative remainder, and legend-engine answers numbers that differ between its two databases.
   - Lite differs from Pure here, so either lite is fixed to raise, or the maintainer rules a row.
   - This is a product question, not a test-data one. The newcomer cannot settle it.
3. **The row's id and owner:** the register's ids are "allocated by the compat owner"; a newcomer has no way to get one.
4. **Process:** whether a DIFFER pin should be allowed to land without a register id. Today it can, silently.
