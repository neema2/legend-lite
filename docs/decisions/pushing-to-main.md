# Pushing to main (the section as it stood)

*Moved word for word from `AGENTS.md` on 2026-12-09 (its section "Pushing to main" at `ca100650`), when AGENTS.md
became a short briefing (the user, 2026-12-09: "What's the right expert industry practice", then "Yes"). The same rules
in one order are "Landing a change" (in full, `dev-loop-and-landing-2026-12-09.md`; in brief, AGENTS.md); this file is
the text as it was written.*

## Pushing to main

Sessions may push to `main` directly (decision D17 of `docs/BAZEL_FIRST_CLASS_WORKPLAN_2026_10_03.md`, the
fast loop), on three conditions. `main`'s ruleset (applied with P0-14) blocks direct pushes from everyone
except the repository owner, and sessions run as the owner, so these conditions are kept by convention, not
by GitHub:

1. **The local gate is green.** Rebase onto the latest `origin/main`, then
   `bazel test --lockfile_mode=error //gates:local` (CI's lock check: a `MODULE.bazel` edit without its lock
   fails here, not in CI); push only if it passes. Say so in the commit message ("local gate: //gates:local
   green"). It is lighter than CI: the heavy lanes and `bazel build //...` run there only.
2. **(Retired 2026-12-07, kept so the numbering holds.)** Windows-sensitive changes went through a PR by
   `.github/CODEOWNERS`, suspended since 2026-10-04; the user deleted CODEOWNERS ("we can completely remove that is not a
   real thing", the CI clean sheet, 2026-12-07). The Windows guard is the nightly (above), and `run-platforms` on a PR. A change
   large enough to need an independent review still goes through a PR (`.github/pull_request_template.md`).
3. **Revert on red.** After a push, watch `main`'s CI. If it goes red, revert your own commit at once, then fix
   it in a PR. Tell the user either way.

**The build rebuild program lands without PRs** (the user, 2026-10-06): an audit, the local gate, one full CI run on
the branch, then that exact commit pushed to `main` (`docs/build-inventory/program/START_HERE.md` §4). Whether other
work keeps a PR path is open (`docs/build-inventory/program/PHASE_8.md` OD-9).

**No session pushes to `main` without the user's explicit word, in that session (the user, 2026-10-26, after the
plan path branch's 170-commit landing went straight to `main` on the strength of the rules above, turned 15 CI lanes
red, and was reverted and reset).** The three conditions are necessary, never sufficient: a session that has met them
says so and asks; a ratified plan that names a landing is not the go. A landing of more than one change (a long-lived
branch, a merge of `main` carried back) goes through a PR whatever the rules above say, so CI runs on every OS before
it lands: the local gate does not cover Windows, arm, macOS, the corpus lanes or the product build, and the branch had
never run CI. Decision D17's fast loop stays for one small change the user asked to land. A revert, a reset or a
force push of `main` is likewise the user's call, never a session's own.

A documentation-only PR gets no gate run (`gate.yml`'s `paths-ignore`), so `gates green` never reports on it:
the owner merges it by bypass.

## Since (2026-12-10)

What has changed in the mechanics this ruling describes, as "Landing a change" (`dev-loop-and-landing-2026-12-09.md`)
states them now: a change lands through a pull request merged on the user's word, or by the direct push above for one
small change the user asked to land; PRs run Linux, and macOS, Windows and Linux arm64 only with the label
`run-platforms` (PRs have not read the night since 2026-12-09). The 2026-10-26 rule's "so CI runs on every OS before it
lands" is amended by the user, 2026-12-10: "No PR CI stays fast on Linux, the 2 nightly CI check other platforms": a
landing of more than one change goes through a PR whose CI is Linux, and the nightly checks the other platforms. The
build rebuild program has ended, and its landing without PRs is history.

## Amended (2026-12-10): the merge flow

`merge-flow-2026-12-10.md`. The "Since" section's "a change lands through a pull request merged on the user's word"
becomes: an agent merges its own PR once the merge flow's four conditions hold (its section 3), and someone else's
lands on the user's approving review. "The owner merges it by bypass", for a documentation-only PR, becomes the merge
flow's interim rule (section 6). The direct push to `main` stays on the user's word, under this ruling's conditions;
once the checks ruleset is on (section 6), it means switching that ruleset off for the push and on after. Condition
3's "revert your own commit at once" becomes the merge flow's section 5: roll forward if the fix is simple, else a
revert PR, the exact `git revert` of that commit. "A revert, a reset or a force push of `main` is likewise the user's
call" stands for every other revert, and for every reset and force push.
