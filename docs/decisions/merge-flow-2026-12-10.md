# The merge flow: agents land audited green PRs; the user signs designs off and rules on escalations (2026-12-10)

**Signed off:** the user, 2026-12-10: "Let's wrap at least the first 3 on merge flow now?"

The user, 2026-12-10: "mostly take me out of the merge flow - and make the rule that green PRs can only be merged if
have an independent audit and change maybe from Xhigh to whatever the effort appropriate is for the PR is"; "each piece
of work that needs it has a design doc signed off before the work starts maybe - and then if something serious comes up
in implementation or in audit then flags to me"; "revert on red is first try to roll forward if we think simple fix but
only if simple, if not revert"; "guard some if not all of our docs like agents.md with a review"; "make sure design doc
and audits have real mechanisms to enforce instead of vibes / hope / trust"; "Only idea I would change is that bug
refactor def needs a design" (a big refactor); on approvals at 0, "other contributors don't need any approval from me?
Seems not ideal"; and, of cutting this ruling to one page, "Yes".

## 1. Designs first

Needed for a new mechanism or contract, a change to what the product means, a new difference from upstream, CI or
landing policy, a change to a ruling, or a big refactor (across packages, modules or layers, or of many files) that no
signed-off design describes. Not needed for a bug fix, a test, a small refactor, a revert, a version bump with proof,
or a doc that records what is true. A design is one page in `docs/designs/` (its README says what it holds); a ruling
is its own design. Either is signed off only by the line `**Signed off:** the user, <date>: "<their words>"`. A PR that
adds or amends a design or a ruling lands on the user's word.

## 2. Escalations

An agent never merges, and tells the user, when: what a test expects changes (the values, rows or error; not its SQL
text, a pin going down or a revert) or a test is deleted or skipped; a new difference from upstream appears; a pin of
`OneEqualityLedgerTest` or `OneSeamLedgerTest` would rise, or a test would join a known-red suite; the work drifts from
its design; the author disputes an audit's must-fix; a third audit round is needed; the change is irreversible or
costly.

## 3. Merging

An agent marks its own PR ready and merges it when: (1) `gates green` holds through the merge queue; (2) an independent
audit at the PR's tier passed for the exact head commit, its record line on the PR; (3) its design is signed off, or
the auditor confirmed it needs none; (4) no escalation is open. Someone else's PR needs the same four and the user's
approving review of its head. Agents never approve a PR. A direct push to `main` is on the user's word alone (`pushing-to-main.md`).

## 4. Audits sized by risk

| Tier | Paths | Audit effort |
|---|---|---|
| 2 | `core/`; the build and CI (the root's build files, every `*.bzl`, `.github/`, `gates/`, `tools/`, `third_party/`); the guards (the ArchUnit, ledger, census, ratchet and system guard tests and their lists); the rules (`AGENTS.md`, `docs/decisions/`, `docs/register/`, `docs/designs/`, and every file `AGENTS.md` links) | xhigh, and `run-heavy` once for `core/` and the build |
| 1 | other code | high |
| 0 | other documents | medium |

`tools/ci/tiers.py` holds the exact classes once it lands. The auditor may raise a tier, never lower it. Every audit
starts from the fixed brief, `tools/ci/AUDIT_BRIEF.md`, to which the author adds no conclusion. One round, then fixes;
each later commit is re-audited alone, with the earlier reports, and passes only when every earlier must-fix is fixed
or escalated.

## 5. Red on `main`

Whoever's merge or push turned `main` red rolls forward when the fix is simple (a fix PR through the same gates,
within the hour), else reverts at once by a revert PR, the exact `git revert` of that commit, which needs no audit; and
tells the user either way. Every other revert, reset or force push of `main` is the user's.

## 6. Enforcement

Today every merge bypasses `main`'s ruleset (it asks for an approval that an agent, acting on GitHub as the user,
cannot give), so the agent checks section 3 by hand, reading (1) as `gates green` on the PR's head, or none for a PR
the gate skips (only `**/*.md` and the root's `progress*.txt`; a PR changing a Markdown file a test reads,
`docs/DATACUBE_ONE_API_PLAN_2026_10_21.md`, runs the gate by hand). Until the queue is on, PRs each green alone can
still turn `main` red together (section 5). Then, in order:

1. **The enforcing PR**, whose design is this ruling: `tools/ci/tiers.py`; the commit status `independent audit`
   (`.github/workflows/audit.yml`, `tools/ci/audit_gate.py`), success only with a record line for the head from an
   owner or member, its tier and effort high enough and its design signed off (or `none:<kind>`), and, on a PR not
   authored by the user's account, the user's approving review; an exact revert passes without a record; and
   `gate.yml`: `gates green` on every PR, a change the gate used to skip running no test job, and no test job on
   `main` for a commit the queue already tested.
2. **The user's switches:** a new ruleset on `main` that nobody bypasses, requiring `gates green` and `independent
   audit`, the merge queue, and no force push or deletion; and today's ruleset kept as the approval ruleset, its admin
   bypass skipping the approval alone. A direct push then means switching the checks ruleset off for it and on after.

**Limits.** Agents act as the user on GitHub, so this stops a skipped audit or design, never a forged one. The next
steps, each with its own design: the audit run by CI rather than by the author, and an identity of their own for
agents.

## Amended (2026-12-10): the tier table is a floor

`tools/ci/tiers.py` finds section 4's classes by what can be read mechanically: paths, names, an ArchUnit import, the
lists `tools/guards/shrink_only.py` pins, and ledger, ratchet, census, allowlist and baseline files. That is a floor:
a guard it misses (one known only by reading it) is the auditor's to raise, as section 4 already lets it. Four audit
rounds of the enforcing PR each found more guards a pattern misses; the user, asked how to end it, 2026-12-10: "Pick
something that can choose medium high Xhigh as needed".

## Amended (2026-12-11): the PR's author may post their own audit

The user, 2026-12-11, asked "I want contributors to also be able to post their own audits too right?", then, on the
proposal "a record counts if it's posted by an owner or member, or by the PR's own author; your approving review of
the exact commit is still required on a PR by someone outside the organization": "Yes, author's own audit counts".

A record line counts when its comment is by an owner or member of the repository, or by the PR's own author (section
6.1 named owners and members only); everything else in section 3 holds, so a PR not authored by the user's account
still needs the user's approving review of its head. The cause found on the way: the gate never counted a record,
because the user's membership of the `neems2` organization was private and GitHub showed their comments to the
workflow's token as not a member's; the user made it public, and the gate then read them (run 48753981682, attempt 2).
