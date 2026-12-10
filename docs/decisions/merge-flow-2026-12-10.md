# The merge flow: agents land audited green PRs; the user signs designs off and rules on escalations (2026-12-10)

**Signed off:** not yet signed off. A ruling is its own design (section 1): the user's dated words approving this
text go here before it lands, on the user's word.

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
  it holds) and is signed off when the user's words approving it are in it, dated, and it is on `main`. **A ruling is
  its own design:** a PR that adds or amends a file in `docs/decisions/` holds the user's dated words approving its
  text (its "Signed off" line) and lands only on the user's word.
- **During the work: escalations.** An agent never merges, and tells the user, when:
  - a test's answer moves: what a test expects changes (the values, rows or error it expects; not its SQL text), or a
    test is deleted or skipped. A red test turning green under an unchanged expectation is not a move;
  - a new difference from upstream appears (the upstream-fidelity tenet; the dev loop, step 6);
  - a pin of `OneEqualityLedgerTest` or `OneSeamLedgerTest` would rise, or a test would join a known-red suite;
  - the work drifts from its signed-off design;
  - the author disagrees with an audit's must-fix;
  - a third audit round is needed (it means the design is wrong, not the code);
  - the change is irreversible, or costs beyond the normal runs.

## 2. An agent merges a PR when all of these hold

1. **CI green through the merge queue:** `gates green` on the PR's head and on the queue's commit, so green means green
   with everything landing beside it.
2. **An independent audit at the PR's tier**, with a pass verdict, for the exact head commit (section 3).
3. **Its design**: a signed-off design on `main` named in the PR, or the auditor's confirmation that it needs none.
4. **No escalation open** (section 1).

Marking a PR ready and merging it, when 1 to 4 hold, are the agent's. The direct push to `main` stays the user's alone
(`pushing-to-main.md`), as does every revert but a revert PR (section 5).

**Until the user's switches (section 4) are made,** every merge is a ruleset bypass, and the agent checks 1 to 4 by
hand, with condition 1 read as `gates green` on the PR's head, or none for a PR the gate skips (Markdown only, which no
test reads: `//tools/guards:markdown_inputs_test`).

## 3. Tiers: the audit's effort follows the risk

A PR's tier is the highest of its paths'. This table is the source until `tools/ci/tiers.py` (the second PR, section 4)
holds it, tested:

| Tier | Paths | Audit effort | Also |
|---|---|---|---|
| 2 | `core/`; the build (`MODULE.bazel*`, `*.MODULE.bazel`, `maven_*_install.json`, `.bazelrc`, `.bazelversion`, `REPO.bazel`, the root `BUILD.bazel`, `gates/`); CI (`.github/`, `tools/ci/`); the guards (`tools/guards/`, `tools/deps/`, `PctDisciplineTest`, compatibility's ledgers and system guards: `compatibility/test-runner/src/test/java/com/legend/` `*LedgerTest.java` and `System*Test.java`); the rules (`AGENTS.md`, `docs/decisions/`, `docs/register/`, `docs/designs/`, and the documents `AGENTS.md` defers to: `docs/GOALS_OF_RECORD_2026_11_07.md`, `docs/TENETS.md`, `docs/TENET_CHARTER.md`, `docs/JAVA_EVICTION_PLAN.md`, `docs/SEMANTICS_REGISTER.md`, `docs/WORLD_MAP.md`, `docs/GATES.md`) | xhigh | `run-heavy` once, on the final commit, for `core/` and the build |
| 1 | every other path that is not a document | high | |
| 0 | every other document (`*.md`, `docs/`, `progress*.txt`) | medium | |

The author does not choose the tier; the auditor may raise it, never lower it.

**One audit round, then fixes.** Every commit after an audit is re-audited, its diff alone, at the PR's tier, by an
auditor who wrote none of it; that record names the new head. A third round is an escalation.

**The audit brief is fixed** (`tools/ci/AUDIT_BRIEF.md`): the PR, the rules, its design, the threat model (honest
authors; every merge is gated), proof by runs over argument, must-fix against nit, and the record line it ends with.
The author fills in the PR's number, head, tier, design claim and the effort it runs the auditor at, and never adds a
conclusion of its own.

## 4. How it is enforced: mechanisms, not trust

**Today nothing enforces it.** `main`'s ruleset (id 24454941) requires one approving review and `gates green`, and lets
the admin role bypass it always. Agents act on GitHub as the user (`neema2`, an admin) and cannot approve their own PRs,
so every merge, the user's and an agent's, is a bypass, and a bypass waives every rule, the required checks included.
Making a check required changes nothing while that holds.

**The enforcement lands in three steps:**
1. **This ruling**, on the user's word.
2. **The second PR**, built from this ruling as its design and merged under section 2's hand-checked rule:
   - `tools/ci/tiers.py`: the tier table, tested.
   - `.github/workflows/audit.yml` and `tools/ci/audit_gate.py` (tested): a commit status `independent audit`, set on
     every push to a PR, every comment on it, and every merge-queue entry. It is success only when a comment on the PR
     by a member of the repository starts with the record line
     `independent-audit sha=<the head commit> tier=<n> effort=<e> verdict=pass design=<docs/designs/....md | docs/decisions/....md | none:<kind>>`,
     where:
     - `sha` is the PR's head: a new push needs a new record;
     - `tier` is at least the paths' tier, and `effort` at least that tier's;
     - `design` names a file holding a sign-off line (a design on `main`; a ruling, in the PR itself), or `none:` with
       one of `fix`, `test`, `refactor`, `revert`, `bump`, `docs`, which the auditor confirms by writing it.

     A revert PR, the exact `git revert` of a merge on `main`, passes without a record: the gate checks that its diff
     is that merge's, inverted. On the merge queue's commit the status is success when each PR in the group had it on
     its head.
   - `gate.yml`: `gates green` reports on every PR, a Markdown-only change running no test job, so a documentation PR
     can meet condition 1; and `main`'s own run on a commit the queue already tested green runs no test job (`gates
     green` in a minute or two, and the playground still publishes), so the queue's run replaces it rather than adding
     one. A direct push to `main` still gets the full run.
3. **The user's switches**, in one sitting right after the second PR lands, in this order:
   1. the ruleset's required approvals to 0: the audit takes the approval's place;
   2. `independent audit` added to the required checks, beside `gates green`;
   3. the merge queue on, with GitHub's defaults (merge commits), and auto-merge allowed if the queue needs it. A
      session adds a PR to the queue by turning auto-merge on (the session's `pulls/<n>/ccr/auto_merge`; GraphQL is
      refused in sessions): unproven until the first merge after the switch;
   4. the admin bypass removed.

**Why the bypass goes.** While it stands, an agent's merge call succeeds whatever the checks say, and nobody catches a
missed audit. With it gone, GitHub refuses any merge whose head lacks `gates green` or a passing audit record, and any
merge outside the queue: skipping an audit or a design becomes impossible by omission. The cost: the user's own direct
push (rare: a known red, the user's own fix), and any revert, reset or force push of `main`, means turning the bypass
on for it and off after.

**What this does not stop.** On GitHub, agents act as the user and cannot be told apart from them. An agent writing a
record no auditor gave or a sign-off the user did not give, or editing the ruleset, is a deliberate forgery, outside
the threat model of honest agents, and plain in the PR's history and the ruleset's. Stopping that too needs agents on
a GitHub identity of their own (a bot account or app) without admin; then the ruleset can require the user's own
approval on the rules' paths. That is a later step, the user's to take.

**Left to judgment, written here:** whether work needs a design (the auditor confirms `none:`), whether a fix is
simple enough to roll forward (section 5).

## 5. Red on `main`: roll forward if simple, else revert

The agent whose merge turned `main` red owns it:
- **Roll forward** when the cause is understood and the fix is small and within the design: a fix PR through the same
  gates, landed within the hour.
- **Otherwise revert** at once, by a revert PR: the exact `git revert` of its merge, through the queue, with no audit
  (section 4). Then fix in a PR.
- Either way, tell the user.

Every other revert, and any reset or force push of `main`, is the user's call. The merge queue makes red on `main`
rare: what lands was green with everything ahead of it.

## 6. What changes elsewhere

- `AGENTS.md`'s dev loop (step 5, the audit; step 6, what goes to the user) and "Landing a change" say this in brief.
- `.github/pull_request_template.md` asks for the tier, the design and the audit record.
- `dev-loop-and-landing-2026-12-09.md` and `pushing-to-main.md`, each by a dated "Amended" section: "a change lands
  through a pull request, merged on the user's word" and "Marking it ready for review, and merging, stay the user's
  word" become this file's section 2; "the owner merges it by bypass" (a documentation-only PR) becomes section 2's
  interim rule, then section 4's `gate.yml` change; revert on red becomes section 5; "high effort; xhigh before a
  landing" becomes section 3's tiers.
