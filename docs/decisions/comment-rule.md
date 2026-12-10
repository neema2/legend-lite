# The comment rule: a comment says what the code is now, never how it got there

**Signed off:** the user, 2026-12-10: "Yours - history out, three kinds kept"

*The user, 2026-12-10, on a review's finding that the code's comments carry its history: "Are you suggesting taking all
the comments out from code? Honestly I would love that and put agents.md to stop doing that - or different suggestion".
The session's different suggestion was put to them the same day: no comment by default, history out, and three kinds
of comment kept (a contract, a reason the code cannot show, the name of a rule), with "no comments at all" offered as
the other choice. They ruled: "Yours - history out, three kinds kept". Items 1 and 2 and the default are what was
ruled. Items 3 and 4 were not put to the user in those words: item 3 lists what other rules and tools require of a
comment, and item 4 is how the comments already there are cleaned. Both, as worded here, are in force on the user's
word on this text, which is also the word this file lands on (the merge flow: a ruling lands on the user's word). The
check at the end is not built. The review is
`docs/records/clean-sheet-review-2026-12-10/REVIEW.md` ("Comments"). `AGENTS.md` states the rule in brief and links
here. A later ruling is added below as a dated "Amended" section, or as a new file that names this one.*

**The comment rule `[CONVENTION: no guard checks it]`.** Code is written without comments by default. A comment earns
its place only where the code cannot say the thing itself.

1. **What a comment may be.** One of three things:
   - **A contract:** what a type or a member promises to a caller or an implementer in another package. Every
     extension point carries one.
   - **A reason the code cannot show:** a constraint, a database's behaviour, an invariant held somewhere else.
   - **A name:** the rule, the ruling or the register row that makes the code deliberately what it is, cited by its
     name or slug, or by its number where `AGENTS.md` numbers it (an invariant, a common mistake).
2. **What a comment never holds.** A date. A person, or a quote of one. A program, a step, a pull request, a branch or
   a commit. What the code was, where it moved from, or that something was deleted. A note standing where deleted code
   stood. A measurement. A restatement of the next line. All of that is history, and history has homes: the commit
   message, `docs/decisions/`, `docs/register/` and `docs/records/`. `git blame` gives any line its date and commit.
3. **What this rule leaves alone.**
   - **The notes the guard-files rule and its check require** (`AGENTS.md`, "Guard files are load-bearing";
     `tools/guards/shrink_only.py`): the dated note where a pin, a ceiling or an allowlist entry moves; the user's
     word quoted beside a pin of `OneEqualityLedgerTest` or `OneSeamLedgerTest` that goes up; and the dated note the
     check demands on a change to its own text (the two scripts, and its parts of `tools/guards/BUILD.bazel`,
     `.github/workflows/gate.yml` and `gates/BUILD.bazel`). A guard file's other comments follow this rule.
   - **A licence header:** a file's copyright and SPDX lines, and an upstream notice a generated file carries.
   - **A comment a tool reads:** a shebang, a suppression (`# noqa`, `shellcheck disable`, `# type: ignore`,
     `@ts-expect-error`, `eslint-disable`), and a marker a generator or a guard looks for by its text.
4. **Cleaning what is there.** A change rewrites the comments of the members it edits to this rule, and no wider. A
   pull request opened before this rule landed is not held to it. A wider clean-up is its own commit that changes
   comments only, a package at a time, when no open pull request touches the package. Such a commit is proven by its
   code being the same with comments stripped and whitespace normalised outside string literals and text blocks; that
   proof does not see a lost licence header or tool-read comment, so the commit's diff is read for those. Some guards
   see a comments-only change (an exact line count in `OneEqualityLedgerTest`, the comment an empty catch must carry
   for `ErrorShapeGuardrailTest`, one pin of `FallbackLedgerTest`, one anchor of `ParkedWorkLedgerTest`, the
   generated files, the shrink-only check's own text); the review lists them ("What a comments-only commit can fail
   in the guards"). Where a guard pins a file's line count, a rewrite that changes the count moves the pin in the
   same change, and only down. An empty catch's comment is a reason the code cannot show: it is rewritten to this
   rule, never deleted.
5. *Test:* would the comment still be true, and still be needed, by a reader who knows nothing of how the code got
   here? If not, it is history: put it in the commit message.

**Why, and what it is not.** It is not "no comments": a contributor learns what an extension point allows from its
contract, and a reason written beside a surprising line is what stops the next change from undoing it. It is against
history in comments, because history there is read as instruction: a note about a deleted member describes a mechanism
that is not in the code, and a date or a step label means nothing to a reader who was not there. Measured at
`8348b1f9`: 85,257 of the core's 385,943 main-code lines are comment lines, and about 8,300 of those carry a date, a
person, a program label or was-and-moved wording.

**A check, not built:** an added comment line in main code that holds a date, "the user", a pull request number or a
commit hash fails. It would judge only the lines a change adds, by the merge-base, as `tools/guards/shrink_only.py`
does, so it needs no ledger and no pin. Building it is its own step, on the user's word.
