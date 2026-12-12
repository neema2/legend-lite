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

## Amended (2026-12-11): an audit carries forward; the go-ahead is the sign-off; asking the user

**Signed off:** the user, 2026-12-11: "Yes do that". On the narrowing below, to Markdown outside the rules, put to them
by round 2 of the PR's audit (#231): "Agents.md rules def need an audit so let's keep it".

The user, 2026-12-11, on the proposal to fix the merge process so that sessions stop spending hours on re-audits and
questions (an audit carrying forward across Markdown commits and clean merges of `main`, checked by the gate; their
go-ahead on a change as the word for the text that records it; asking once): "Yes do that".

**An audit carries forward.** Section 3's (2) becomes: an independent audit at the PR's tier passed for the head
commit, or for an earlier one with only Markdown commits or clean merges of `main` after it; section 6.1's status is
success for such an earlier record too. Section 4's re-audit holds for everything else after an audit (code, a
workflow, a build file, a merge that resolved a conflict): that diff alone. "Markdown" is Markdown outside the rules,
the author's refinement, which narrows the proposal: Markdown `tools/ci/tiers.py` puts at tier 0, so never `AGENTS.md`,
`docs/decisions/`, `docs/designs/`, `docs/register/` or a file `AGENTS.md` links (the rules' text keeps needing an
audit), nor Markdown a test reads or Markdown under `core/`, the build or CI. A clean merge of `main` is a merge whose
second parent is on `main` and whose tree is git's own merge of its two parents (`git merge-tree --write-tree`). The
gate checks both (`tools/ci/audit_gate.py`): with no record for the head, the nearest earlier commit with one, on the
head's first-parent line, decides as a record for the head would, a failing one included. The audit starts the moment
the change's code is final, in parallel with CI and any measurement, and its findings are fixed in one pass.

**The go-ahead is the sign-off.** Section 1's "a PR that adds or amends a design or a ruling lands on the user's word":
the user's go-ahead on a change, as it was described to them, is that word for the plan, design or ruling text that
records it, and its sign-off line quotes it; a new question arises only where the PR departs from what they approved.

**Asking the user.** What the rules already allow is decided and done without asking: opening, pushing and marking a PR
ready; labels; a nightly trial; a timing or probe run; a follow-up PR for a finding; merging when section 3 holds. The
user is asked only for section 2's escalations and for what the rules call their word (a new design or ruling, or a
change to one; a push to `main`; anything irreversible or costly), and once: one message at a natural checkpoint, every
open decision with a recommendation and its reason; never again what was answered, never before the result it depends on
is in, and a PR is never called ready before its audit passed for, or carries to, the commit that will merge. What waits
on CI or an audit runs in parallel, and a report gives results, not progress.

**Why.** On 2026-12-11, PR 6 of CI where Bazel judges (#223) worked by 08:45 and merged at 12:56 (UTC): four audit
rounds (three recorded on the PR, a fourth stopped unfinished), each 10 to 35 minutes, were spent on wording fixes,
merges of `main` and a recorded approval, and the user was asked the same questions repeatedly. A re-audit of a change
that leaves the audited code as it was costs time and buys nothing, and neither does asking again what was answered.

## Amended (2026-12-12): no `run-heavy` in the tier table

**Signed off:** the user, 2026-12-12: "We don't need heavy tests anymore they run as part of CI now, we need to
fix agents.md".

Tier 2's audit effort is xhigh alone: "and `run-heavy` once for `core/` and the build" is struck, as the dev loop's
ruling's amendment of this day says (the user, 2026-12-12: "We don't need heavy tests anymore they run as part of CI
now, we need to fix agents.md"). The heavy correctness tests run on every PR.

## Amended (2026-12-12): an audit proportional to its change

**Signed off:** the user, 2026-12-12: "We don't need a Xhigh audit for single rule change, do simple quick audit /
We should fix that too in agents - audit proportional to its change".

The table's effort is the most a PR of those paths needs, no longer the least: the author runs the audit at an effort
proportional to the change, so a small one takes less (a rule's wording or a few lines: a quick audit, low), and the
auditor, who may raise the tier, says as a must-fix that the effort was too little, naming the effort the change needs.
The tier is unchanged: still the highest of the PR's paths, a floor (the amendment of 2026-12-10). The gate
(`tools/ci/audit_gate.py`) checks that a record's tier is at least the paths' and that its effort is one it knows;
it no longer holds the effort to the tier's.
