# The merge flow: agents land audited green PRs; the user signs designs off and rules on escalations (2026-12-10)

The user, 2026-12-10:
- "I think we should change agents.md and our rules to mostly take me out of the merge flow - and make the rule that
  green PRs can only be merged if have an independent audit and change maybe from Xhigh to whatever the effort
  appropriate is for the PR is";
- "We might want to put some gate upfront like each piece of work that needs it has a design doc signed off before the
  work starts maybe - and then if something serious comes up in implementation or in audit then flags to me?";
- on the proposal: "Would say that revert on red is first try to roll forward if we think simple fix but only if simple,
  if not revert"; "We should definitely at least guard some if not all of our docs like agents.md with a review I
  think"; "I like everything else"; "Would like to make sure design doc and audits have real mechanisms to enforce
  instead of vibes / hope / trust"; "Write it up".

Why (the day it was ruled): one CI change took three audit rounds, mostly over mechanisms nobody had decided were
needed, while the real proof came from runs (a trial night, an arm64 trial). Meanwhile ten PRs landed on `main` in a
few hours from parallel sessions, each green alone. A design gate up front, proof by runs, audits sized to the risk and
a merge queue address each.

## 1. The user's two places

- **Before the work: a design signed off, where one is needed.** Needed for: a new mechanism or contract, a change to
  what the product means, a new difference from upstream (a register row), CI or landing policy, a change to a ruling.
  Not needed for: a bug fix, a test, a refactor within a signed-off design, a revert to known-good, a version bump with
  proof, a doc that records what is true. A design is one page in `docs/designs/` (`docs/designs/README.md` says what
  it holds) and is signed off when the user's words approving it are in it, dated, and it is on `main`.
- **During the work: escalations.** An agent never merges, and tells the user, when:
  - a test's answer moves, or a new difference from upstream appears (the upstream-fidelity tenet; the dev loop,
    step 6);
  - a pin of `OneEqualityLedgerTest` or `OneSeamLedgerTest` would rise, or a test would join a known-red suite;
  - the work drifts from its signed-off design;
  - the author disagrees with an audit's must-fix;
  - a third audit round is needed (it means the design is wrong, not the code);
  - the change is irreversible, or costs beyond the normal runs.

## 2. An agent merges a PR when all of these hold

1. **CI green through the merge queue**, so green means green with everything landing beside it.
2. **An independent audit at the PR's tier**, with a pass verdict, for the exact commit merged (section 3).
3. **Its design**: a signed-off design on `main` named in the PR, or the auditor's confirmation that it needs none.
4. **No escalation open** (section 1).

The direct push to `main` stays the user's alone (`pushing-to-main.md`). Marking a PR ready and merging it, when 1 to 4
hold, are the agent's.

## 3. Tiers: the audit's effort follows the risk

A PR's tier is the highest of its paths' (`tools/ci/tiers.py` holds the table, tested):

| Tier | Paths | Audit effort | Also |
|---|---|---|---|
| 2 | `core/`; the build (`MODULE.bazel*`, `maven_*_install.json`, `.bazelrc`, `.bazelversion`, `REPO.bazel`, the root `BUILD.bazel`, `gates/`); CI (`.github/`, `tools/ci/`, `tools/guards/`); the rules (`AGENTS.md`, `docs/decisions/`, `docs/register/`, `docs/designs/`) | xhigh | `run-heavy` once, on the final commit, for `core/` and the build |
| 1 | every other path that is not a document | high | |
| 0 | every other document (`*.md`, `docs/`, `progress*.txt`) | medium | |

The author does not choose the tier; the auditor may raise it, never lower it.

**One audit round, then fixes.** A fix that changes logic is re-audited, that fix commit alone, at the same tier; a
fix that only changes words is not. A third round is an escalation.

**The audit brief is fixed** (`tools/ci/AUDIT_BRIEF.md`): the PR, the rules, its design, the threat model (honest
authors; every merge is gated), proof by runs over argument, must-fix against nit, and the record line it ends with.
The author fills in the PR's number and tier and never adds a conclusion of its own.

## 4. How it is enforced: mechanisms, not trust

The merge flow lands in two PRs: this ruling, then the code that enforces it (`tools/ci/tiers.py`,
`tools/ci/audit_gate.py` and `.github/workflows/audit.yml`, with their tests), itself built from this ruling as its
design. Until the second lands, the merging agent checks the conditions below by hand.

**GitHub enforces** (the `main` ruleset's required checks, and its merge queue):
- **`gates green`**, as today, on the PR and again on the merge queue's commit.
- **`independent audit`**, a commit status set by the workflow `.github/workflows/audit.yml` from
  `tools/ci/audit_gate.py` (tested), on every push to a PR, every comment on it, and every merge-queue entry. It is
  success only when a comment on the PR by a member of the repository starts with the record line
  `independent-audit sha=<the head commit> tier=<n> effort=<e> verdict=pass design=<docs/designs/....md | none:<kind>>`,
  where:
  - `sha` is the PR's current head: a new push needs a new audit (or, for a words-only fix, a record for the new sha);
  - `tier` is at least the paths' tier, and `effort` at least that tier's;
  - `design` names a file on `main` holding a sign-off line, or `none:` with one of `fix`, `test`, `refactor`,
    `revert`, `bump`, `docs`, which the auditor confirms by writing it.
  On the merge queue's commit it is success when each PR in the group had it on its head.
- **The merge queue** (the user turns it on in the ruleset: merge commits, build concurrency 5, groups of 1 to 5).

**What this does not stop.** On GitHub, agents act as the user (`neema2`): a PR, a merge, a comment or a label by an
agent is the user's by GitHub's account. So these mechanisms make skipping an audit or a design impossible by
omission — a merge is refused until the record exists for that exact commit — but they cannot tell an agent's
sign-off line or audit record from the user's. An agent writing a record no auditor gave, or a sign-off the user did
not give, is a deliberate forgery, outside the threat model of honest agents, and plain in the PR's history. Stopping
that too needs agents on a GitHub identity of their own (a bot account or app); then the ruleset can require the
user's own approval on the rules' paths. That is a later step, the user's to take.

**Left to judgment, written here:** whether work needs a design (the auditor confirms `none:`), whether a fix is
simple enough to roll forward (section 5).

## 5. Red on `main`: roll forward if simple, else revert

The agent whose merge turned `main` red owns it:
- **Roll forward** when the cause is understood and the fix is small and within the design: a fix PR through the same
  gates, landed within the hour.
- **Otherwise revert** at once, and fix in a PR.
- Either way, tell the user.

The merge queue makes this rare: what lands was green with everything ahead of it.

## 6. What changes elsewhere

- `AGENTS.md`'s dev loop (step 5, the audit) and "Landing a change" say this in brief.
- `.github/pull_request_template.md` asks for the tier, the design and the audit record.
- `dev-loop-and-landing-2026-12-09.md`: "a change lands through a pull request merged on the user's word" and
  "Marking it ready and merging are the user's word" become this file's section 2; revert on red becomes section 5.
