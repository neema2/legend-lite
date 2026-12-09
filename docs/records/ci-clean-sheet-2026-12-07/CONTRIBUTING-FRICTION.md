# Contributing concurrently without pain -- the friction fixes (2026-12-09)

The user, 2026-12-09, once CI was done: "besides the CI that we fixed what are all the other friction points for having
multiple contributions concurrently and then try to fix ... gates.md and semantic register could clash all the time --
what else like that? And what should we do about them to [make] it super nice to contribute without pain".

## 1. What collides, measured

The files most landings touched since 2026-10-15 (`git log --since=2026-10-15 --format= --name-only` on main, merges
counted once):

| File | Landings | Why it collides |
|---|---|---|
| `docs/SEMANTICS_REGISTER.md` | 27 | one table; each change takes "the next S-number", so two branches take the same one ("S-NEW numbered S486") |
| `docs/GATES.md` | 25 | 22,963 lines, 580 entries; new ones added at the top or at the end, both hot |
| `parser-equivalence/.../ratchets.tsv` | 25 | an exact count of matching test models: every new test model moves it, so every two branches conflict |
| `core/BUILD.bazel` | 25 | real code: new targets |
| `gates/BUILD.bazel` | 24 | the lanes' lists, each new test appended at its list's end |
| `JavaEvalLedgerTest` | 24 | pins in Java constants |
| `ArchitectureTest` | 20 | rules in one class |
| `native-claims.tsv` | 20 | generated and sorted already |
| `AGENTS.md` | 17 | 1,179 lines; each program appended its rulings |
| `docs/IN_FLIGHT.md` | -- | last edited 2026-11-10; stale |

44 commits on main name a re-pin of some kind.

## 2. The user's rulings (2026-12-09)

1. GATES: one file an entry, named by date and slug ("with slug or topic?" -- slug: a topic file would collide again),
   and the existing file broken apart. IN_FLIGHT retired.
2. The register: every row revalidated, one by one, in a session or agent of its own; reshaped as a comparison of FIVE
   answers -- upstream Pure, upstream legend-engine, lite's pure edition, lite's engine edition, lite's own -- so the
   places Pure and legend-engine disagree upstream show too. A cell equal to another says so ("= upstream Pure"). By
   topic, one file a row, a stable id. A pilot on one topic first, shown to the user.
3. The parser ratchet: "good idea on parser" -- at first, pin what does not match, not the count of what does;
   superseded the same day by the exact count split by test file (section 4).
4. The shard maps: kept as built (they move only when a test TARGET is added, rare now the CI work is done); the
   failure names the one command.
5. Hand-kept lists: "start cheap" -- sorted, one entry a line.
6. The merge queue: it moves main's post-merge run before the merge instead of adding one; the trigger is added, the
   switch is the user's.
7. The dev loop, rethought: focused tests in the session, everything else on a DRAFT PR opened early (a standing yes),
   widened by labels -- "rarely rarely all platforms, sometimes all heavy with cloud and sometimes without".
8. AGENTS.md: a redesign, after this batch.

## 3. What this batch does

| Fix | What changed |
|---|---|
| GATES split | `docs/GATES.md` keeps the standing rules (the Bazel section, the root flag, "read this before trusting a green") and says where the log is; its 580 entries are `docs/gates/log/<date>-<slug>.md`, moved word for word by a script and checked line for line against the old file. The 462 citations of "GATES.md, <date>" stay: the date and title name the file |
| IN_FLIGHT retired | a ten-line note: who is working is read from the open PRs and `claude/...` branches; the last full text by its commit |
| The parser ratchet | exact, one line a test file (section 4) |
| The shard maps | `tools/ci/repack.sh` with no arguments packs the PR map from main's last green run (`run_times.py`); `shards_test`'s failures say so |
| Sorted lists | every `tests` list of `gates/BUILD.bazel` sorted by label, each entry with its comment (the file's lines unchanged as a multiset); `//tools/guards:lanes_sorted_test` (checks lane) keeps them so |
| Labels | `gate.yml`: `run-heavy` adds the nightly's extra lanes (`shards-linux-nightly.json`, early and late), `run-cloud` the four cloud suites; both cached and judged by the known-red list (`gates-run.yml`'s new `known-red` input); `gates green` accepts their skips when the label is absent |
| The merge queue | `gate.yml` runs on `merge_group`; nothing changes until the queue is turned on |
| The dev loop | AGENTS.md's two loop sections (2026-11-24, 2026-11-25) replaced by one: the tiers, the draft PR, the labels, the session's rules |

## 4. The parser ratchet, in detail

`OwnCorpusParityTest` runs every Pure snippet lite's own tests embed through lite's parser and legend-engine's, element
by element. Each element is one of four verdicts: MATCH; DIFF (both parsed, the JSON differs); PARSE_FAIL (the referee
accepted the source, lite could not parse it); REFERENCE_REJECTED (the referee threw: lite's own syntax, or a negative
test's text).

The test already holds DIFF exactly: each one is a row of `docs/own-corpus-protocol-diffs.tsv`, an unlisted DIFF fails
and a stale row fails. What the count `own_corpus.matched` added was the last way an element can stop matching:
PARSE_FAIL. REFERENCE_REJECTED is the referee's verdict on the test's text, which lite's parser cannot change.

Measured on main (d8c749b7, `//parser-equivalence:parser_parity`, 2026-12-09): MATCH 3,462, REFERENCE_REJECTED 349,
DIFF 0, PARSE_FAIL 0. The first version of this batch dropped the count and asserted no PARSE_FAIL, then (after the review) a loose floor of
3,400. The user, 2026-12-09: "I really don't like the loosening of the guard." So the pin stays EXACT and is split:
each test file's MATCH and REFERENCE_REJECTED counts are a line of `ratchets.tsv`
(`own_corpus.matched:<file>`, `own_corpus.rejected:<file>`; 278 and 158 lines, totalling 3,462 and 349 on
2026-12-09), compared exactly. Every element is accounted for as before -- a parser regression, a test tree no longer
read, a referee that rejects more all fail, now naming the file -- and more is caught than before: moves between files
that cancel in the total, and the rejected counts.

**Merges.** A blank line stands between the file's rows, because git merges two changes to neighbouring lines only
when an unchanged line is between them (tried in a scratch repository, 2026-12-09). So two changes to different test
files' models merge as text. Still meeting: two brand-new test files sorting into one gap, and a new file beside another
change's line; and a snippet copied into another test file can move a count between files (the extraction keeps an
identical snippet once). The answer is one regeneration, and where a file's count falls (a snippet moved to another
file included) a dated note naming it: the rule below is kept strict rather than taught to excuse moves between files. The independent review of the per-file pin estimated, before
the blank lines, a 1% chance of a conflict for two one-file changes and about one expected conflict for two ten-file
changes; the blank lines remove most of those.

**Notes only for bad moves** (the user, 2026-12-09: "We only want justification for bad changes"). A test file's
matches down or gone, or its rejections up or new, needs a dated line in `PeRatchets.HISTORY` naming the file; a good
move needs none (the standing word of 2026-11-24, "parser bumps are always okay", which every earlier move cited in a
dated line). The note is new in the change and dated on or after its start (a reworded old note does not count); a
simple name two test files share is named by its whole path; the counts' file moved or deleted fails.
`tools/guards/shrink_only.py` holds it (`ratchet_moves`; CI's shrink-only job, against the merge-base).
Two modules' test files at one path would share a line, so the extraction refuses that (`OwnCorpusConformanceTest`).

## 4b. The independent review (2026-12-09) and its fixes

A subagent that wrote none of it reviewed the batch (d2767467): intents 1-3 and 6 held, the aggregator fails closed
correctly. Its findings, all taken in the next commit:
- AGENTS.md said no session runs `//gates:local` while "Pushing to main" requires it: the exception is named.
- `docs/build-inventory/program/START_HERE.md` still sent sessions to push IN_FLIGHT entries to main: rewritten.
- The 2026-11-27 rulings ("run the lanes always when making major changes", "no check twice") were dropped: kept, as
  "a major change takes run-heavy (and run-cloud where it matters) once, on its final commit".
- `unlabeled` added, so removing a label reruns without it; a fork's PR gets no cloud job (it has no secrets).
- A PR's heavy and cloud jobs judge by MAIN's known-red list, never their own copy (a PR could otherwise list its own
  new red), and keep no output (`--remote_download_minimal`).
- The parser test's `matched > 0` let a shrinking corpus or a referee bump pass. First answered with a loose floor,
  which the user rejected; now the exact count by test file (section 4).
- The comments the sort left pointing "above" reworded to name what they mean.
- `repack.sh`: `// empty` on the run id, its temp file cleaned; `lanes_sorted_test` fails on a list it cannot read
  instead of skipping it; the merge queue's shrink-only reads the queue's own base.

Left as named: two PRs that each add a test target still both edit the shard maps (rare, section 2's item 4);
`nightly_verdict.py`'s "passed tonight" notice reads oddly on a PR's cached run.

## 4c. The register split (2026-12-09)

The user, the same day: "fix our original goal first of untangling all the shared docs and files". Measured again
after this batch, the shared files that collide for no reason of their own are two: the register (27 landings) and
AGENTS.md (17). The pin files that remain hot (`JavaEvalLedgerTest`, `CodeShapeGuardrailTest`, `native-claims.tsv`)
are already one line a guarded source file, so two changes meet there only when they change the same source file, a
real conflict.

`docs/SEMANTICS_REGISTER.md` keeps its rules, kinds and renumbering history; its 304 rows are `docs/register/S<n>.md`,
moved word for word (59 rows had more or fewer than the table's seven cells, escaped bars among them, so each was copied
as written, not re-parsed). A new row is a file named by a slug, with no number: the number was what collided, three
renumberings in five weeks. No program reads the register; its citations are prose.

## 5. What is next

1. **The register's pilot**, one topic, five columns, one file a row; shown to the user before the rest.
2. **The revalidation of all 304 rows**, a session of its own, topic by topic, each upstream answer read from the pinned
   sources or asked of the engine runner (AGENTS.md's upstream-fidelity tenet), with an audit.
3. **AGENTS.md's redesign**: about 150 lines of rules, the dated rulings and programs' histories in topic files linked
   from it.
4. **The merge queue switched on** (the user's setting), then main's own push run dropped.
5. The Java pin classes (`JavaEvalLedgerTest`, `ArchitectureTest`): their pins as sorted data files, if they keep
   colliding.
