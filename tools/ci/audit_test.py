"""THE MERGE FLOW'S MECHANISMS, TESTED (docs/decisions/merge-flow-2026-12-10.md, sections 4 and 6): a PR's tier
(tiers.py) and the commit status `independent audit` (audit_gate.py), against a fake GitHub and real git
repositories made by each test."""

import os
import pathlib
import shutil
import subprocess
import tempfile
import unittest

import audit_gate as gate
import gh
import tiers

HEAD = "a" * 40
OTHER = "b" * 40
AGENTS = ("See [the ruling](docs/decisions/x.md) and `docs/TENETS.md`; programs live under `docs/` and "
          "`docs/records/`; the plan is `docs/records/p/PLAN.md` §3.")
SIGNED = '# A design\n\n**Signed off:** the user, 2026-12-10: "Yes go"\n\n## The problem\n'
SIGNED_WRAPPED = ('# R\n\n**Signed off:** the user, 2026-12-10, on the proposal: "Only idea I would change is\n'
                  'that big refactor def needs a design"; then the word to land it.\n\nText.\n')


# a gate with no git: only a PR whose commits name a reverted commit ever calls it
NOGIT = None


def comment(body, assoc="OWNER", at="2026-12-10T10:00:00Z", cid=None):
    c = {"body": body, "author_association": assoc, "created_at": at}
    if cid is not None:
        c["id"] = cid
    return c


def record(sha=HEAD, tier=2, effort="xhigh", verdict="pass", design="none:fix"):
    return "independent-audit sha=%s tier=%d effort=%s verdict=%s design=%s" % (sha, tier, effort, verdict, design)


class Tiers(unittest.TestCase):
    named = tiers.agents_docs(AGENTS)

    def tier(self, path):
        return tiers.tier(path, self.named)

    def test_agents_md_names_files_never_folders(self):
        self.assertEqual({"docs/decisions/x.md", "docs/TENETS.md", "docs/records/p/PLAN.md"}, set(self.named))

    def test_links_and_code_spans_with_sections_and_anchors(self):
        text = ("[r](docs/decisions/a.md#x) and `docs/FOUNDATIONS_PLAN.md` §0.4; `docs/gates/log/` and "
                "[c](docs/records/c-2026/PLAN.md)")
        self.assertEqual({"docs/decisions/a.md", "docs/FOUNDATIONS_PLAN.md", "docs/records/c-2026/PLAN.md"},
                         set(tiers.agents_docs(text)))

    def test_tier_2(self):
        for p in ("core/src/main/java/com/legend/X.java", "core/README.md", "MODULE.bazel", "release.MODULE.bazel",
                  ".bazelignore", "BUILD.bazel", ".github/workflows/gate.yml", "gates/BUILD.bazel",
                  "tools/junit/defs.bzl", "third_party/p.patch", "AGENTS.md", "docs/decisions/new.md",
                  "docs/register/row.md", "docs/designs/2026-12-10-x.md", "docs/TENETS.md",
                  "compatibility/test-runner/src/test/java/com/legend/OneSeamLedgerTest.java",
                  "compatibility/test-runner/src/test/java/com/legend/SystemArchitectureTest.java",
                  "compatibility/test-runner/src/test/java/com/legend/RefereeAppealsCensusTest.java",
                  "test-runner/src/test/java/com/legend/TestRunnerArchitectureTest.java",
                  "pct/src/test/java/org/finos/legend/lite/pct/PctDisciplineTest.java",
                  "compatibility/test-runner/src/test/java/com/legend/SystemDatabaseOwners.java",
                  "spec/corpus.bzl", "datacube/test_imports.bzl"):
            self.assertEqual(2, self.tier(p), p)

    def test_tier_1_and_0(self):
        for p in ("compatibility/src/main/java/X.java", "test-runner/src/test/java/com/legend/FooTest.java",
                  "docs/BUILD.bazel", "site/index.html", "docs/records/x/probe.py", "docs/timeseries/examples.sql"):
            self.assertEqual(1, self.tier(p), p)
        for p in ("README.md", "docs/records/x/NOTES.md", "compatibility/README.md", "progress.txt",
                  "progress-step9.txt"):
            self.assertEqual(0, self.tier(p), p)

    def test_the_guards_lists_by_name(self):
        # the audit of #205, M1
        for p in ("spec/src/test/resources/ratchets.tsv", "pct/src/test/resources/channelb/ledger.tsv",
                  "pct/src/test/java/PctRatchets.java", "docs/refusal-allowlist.tsv",
                  "docs/parser-surface-exclusions.tsv", "docs/c12-walls.tsv",  # docs/*.tsv: the committed ledgers
                  "spec/src/test/resources/rcorpus/lean-sql-baseline.tsv",  # the SQL size pins (round 3)
                  "docs/DATACUBE_ONE_API_PLAN_2026_10_21.md"):  # a register a test reads (round 3)
            self.assertEqual(2, self.tier(p), p)

    def test_what_shrink_only_watches_and_what_imports_archunit(self):
        src = ('X = 1\nWATCHED = {\n    # a pin\n    "a/src/test/java/PinTest.java": ["P"],\n}\n'
               'GROW_ONLY = {"b/src/test/java/Grow.java": ["G"]}\n')
        watch = tiers.watched(src)
        self.assertEqual({"a/src/test/java/PinTest.java", "b/src/test/java/Grow.java"}, set(watch))
        self.assertEqual(2, tiers.tier("a/src/test/java/PinTest.java", self.named, watch))
        p = "c/src/test/java/com/legend/EdgeOnlyDataTest.java"
        self.assertEqual(1, tiers.tier(p, self.named, watch))
        self.assertEqual(2, tiers.tier(p, self.named, watch, archunit={p}))
        self.assertEqual(frozenset(), tiers.watched(""))

    def test_a_pr_takes_its_highest_tier(self):
        self.assertEqual(2, tiers.pr_tier(["README.md", "site/a.js", "AGENTS.md"], self.named))
        self.assertEqual(0, tiers.pr_tier([], self.named))

    def test_efforts_are_ordered(self):
        self.assertTrue(tiers.effort_at_least("xhigh", "high"))
        self.assertTrue(tiers.effort_at_least("max", "xhigh"))
        self.assertFalse(tiers.effort_at_least("high", "xhigh"))
        self.assertFalse(tiers.effort_at_least("huge", "low"))


class Records(unittest.TestCase):
    def test_only_a_members_first_line_for_this_head_counts(self):
        got = gate.records([comment(record()), comment(record(), assoc="NONE"), comment(record(sha=OTHER)),
                            comment(record(), assoc="COLLABORATOR"),
                            comment("a report\n" + record()), comment("  " + record() + "\n\nthe report")], HEAD)
        self.assertEqual(2, len(got))

    def test_the_last_record_decides(self):
        cs = [comment(record(verdict="fail"), at="2026-12-10T11:00:00Z"), comment(record(), at="2026-12-10T10:00:00Z")]
        self.assertEqual(("failure", "the audit's verdict is fail"), gate.judge(HEAD, cs, 2, lambda p: None))

    def test_no_record_is_pending(self):
        self.assertEqual("pending", gate.judge(HEAD, [], 1, lambda p: None)[0])


class Judge(unittest.TestCase):
    def why(self, paths_tier=2, files=None, **kw):
        return gate.judge_record(gate.records([comment(record(**kw))], HEAD)[0], paths_tier,
                                 lambda p: (files or {}).get(p))

    def test_a_good_record_holds(self):
        self.assertIsNone(self.why())
        self.assertIsNone(self.why(paths_tier=0, tier=0, effort="medium", design="none:docs"))

    def test_a_tier_below_the_paths_fails(self):
        self.assertEqual("tier 1 is below the paths' tier 2", self.why(tier=1, effort="high"))

    def test_an_effort_below_the_tiers_fails(self):
        self.assertEqual("effort high is below tier 2's xhigh", self.why(effort="high"))

    def test_designs(self):
        self.assertEqual("no design kind 'whim'", self.why(design="none:whim"))
        self.assertIn("not a file", self.why(design="docs/records/x.md"))
        d = "docs/designs/2026-12-10-x.md"
        self.assertIsNone(self.why(design=d, files={d: SIGNED}))
        self.assertIn("no sign-off", self.why(design=d, files={d: SIGNED.replace("**Signed off:** the user, 2026-12-10: \"Yes go\"", "**Signed off:** Not yet signed off.")}))
        self.assertIn("no sign-off", self.why(design=d))
        r = "docs/decisions/r.md"
        self.assertIsNone(self.why(design=r, files={r: SIGNED_WRAPPED}))

    def test_the_templates_placeholder_is_no_sign_off(self):
        # docs/designs/README.md's template, and a design not yet signed off (Markdown is never a test input, G17:
        # the texts are copied here)
        self.assertFalse(gate.signed_off('**Signed off:** the user, <date>: "<their words approving it>"'))
        self.assertFalse(gate.signed_off("**Signed off:** Not yet signed off."))
        self.assertFalse(gate.signed_off('**Signed off:** the user, 2026-12-10\n\n"words in another paragraph"'))


def _merge_tree_can_revert():
    """git 2.40 or later: `merge-tree --write-tree --merge-base`, which exact_revert runs. audit.yml runs on Linux, whose
    git has it; a test's PATH under Bazel's strict action env can find an older one (macOS's /usr/bin/git, Xcode 16's
    2.39.5: the round-4 audit of #205), where these tests cannot say anything about the gate."""
    try:
        out = subprocess.run(["git", "version"], capture_output=True, text=True, check=True).stdout
        major, minor = (int(x) for x in out.split()[2].split(".")[:2])
        return (major, minor) >= (2, 40)
    except (OSError, subprocess.CalledProcessError, ValueError, IndexError):
        return False


@unittest.skipUnless(_merge_tree_can_revert(), "git older than 2.40: no merge-tree --merge-base, which the gate needs")
class RevertsByContent(unittest.TestCase):
    """exact_revert and the gate's revert path over real git repositories: an "origin" holding main and the PR's ref
    (refs/pull/5/head), and a shallow clone of it, as audit.yml's checkout is."""

    def git(self, cwd, *args):
        return subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "-c", "init.defaultBranch=main",
                               *args], cwd=cwd, check=True, capture_output=True, text=True, env=self.env).stdout.strip()

    def write(self, rel, text, mode=None):
        path = os.path.join(self.origin, rel)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as f:
            f.write(text.encode() if isinstance(text, str) else text)
        if mode:
            os.chmod(path, mode)

    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        # the machine's own git config never reaches the test (as tools/guards/shrink_only_test.py), on every platform
        self.env = dict(os.environ, GIT_CONFIG_NOSYSTEM="1", HOME=self.tmp, GIT_CONFIG_GLOBAL=os.devnull)
        self._saved = {k: os.environ.get(k) for k in ("GIT_CONFIG_NOSYSTEM", "HOME", "GIT_CONFIG_GLOBAL")}
        os.environ.update(GIT_CONFIG_NOSYSTEM="1", HOME=self.tmp, GIT_CONFIG_GLOBAL=os.devnull)  # for gate.Git too
        self.addCleanup(self._restore)
        self.origin = os.path.join(self.tmp, "origin")
        os.makedirs(self.origin)
        g = lambda *a: self.git(self.origin, *a)
        g("init", "-q")
        g("config", "uploadpack.allowFilter", "true")
        self.write("q.sql", "select 1;\n-- the first query\n")
        self.write("other.sql", "note\n-- keep this note\n")
        self.write("old.txt", "x\n")
        self.write("tool.sh", "run\n")
        self.write("img.bin", bytes(range(256)))
        g("add", "-A")
        g("commit", "-qm", "base")
        # the commit to revert: a SQL comment line, a rename, a mode, an empty file, a binary change
        self.write("q.sql", "select 1;\n-- the first query\n-- the second query\nselect 2;\n")
        g("mv", "old.txt", "new.txt")
        os.chmod(os.path.join(self.origin, "tool.sh"), 0o755)
        self.write("empty.txt", "")
        self.write("img.bin", bytes(reversed(range(256))))
        g("add", "-A")
        g("commit", "-qm", "change")
        self.c = g("rev-parse", "HEAD")
        self.main = self.c

    def _restore(self):
        for k, v in self._saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    def pr(self, *extra):
        """The PR's ref: a branch off main with `git revert` of the commit, then `extra` edits; returns its head."""
        g = lambda *a: self.git(self.origin, *a)
        g("checkout", "-q", "-b", "pr", self.main)
        g("revert", "--no-edit", self.c)
        for rel, text in extra:
            self.write(rel, text)
            g("commit", "-qam", "more")
        head = g("rev-parse", "HEAD")
        g("update-ref", "refs/pull/5/head", head)
        g("checkout", "-q", "main")
        return head

    def clone(self):
        work = os.path.join(self.tmp, "work")
        self.git(self.tmp, "clone", "-q", "--depth", "1", "--no-local", pathlib.Path(self.origin).as_uri(), work)
        return gate.Git(work)

    def judge(self, head):
        git = self.clone()
        head_ref, base_ref = git.fetch(5, "main")
        self.assertEqual(head, git("rev-parse", head_ref).strip())
        return gate.exact_revert(git, head, git("merge-base", head, base_ref).strip(), self.c)

    def test_gits_own_revert_is_exact(self):
        self.assertTrue(self.judge(self.pr()))

    def test_a_revert_that_also_changes_another_file_is_not(self):
        self.assertFalse(self.judge(self.pr(("other.sql", "note\n"))))

    def test_a_revert_that_keeps_part_of_the_commit_is_not(self):
        self.assertFalse(self.judge(self.pr(("q.sql", "select 1;\n-- the first query\n-- the second query\n"))))

    def test_a_merge_reverted_against_its_first_parent_is_exact(self):
        # how a PR's merge on main is reverted: `git revert -m 1` (the round-3 audit's nit 5)
        g = lambda *a: self.git(self.origin, *a)
        g("checkout", "-q", "-b", "side", self.c)
        self.write("side.txt", "from a PR\n")
        g("add", "-A")
        g("commit", "-qm", "side")
        g("checkout", "-q", "main")
        g("merge", "-q", "--no-ff", "-m", "Merge pull request #1", "side")
        self.c = self.main = g("rev-parse", "HEAD")
        g("checkout", "-q", "-b", "pr", self.main)
        g("revert", "--no-edit", "-m", "1", self.c)
        g("update-ref", "refs/pull/5/head", g("rev-parse", "HEAD"))
        g("checkout", "-q", "main")
        self.assertTrue(self.judge(g("rev-parse", "pr")))

    def test_the_commit_itself_is_not_its_revert(self):
        self.git(self.origin, "update-ref", "refs/pull/5/head", self.c)
        git = self.clone()
        git.fetch(5, "main")
        parent = git("rev-parse", self.c + "^1").strip()
        self.assertFalse(gate.exact_revert(git, self.c, parent, self.c))

    def test_the_gate_passes_an_exact_revert_with_no_record(self):
        head = self.pr()
        msg = {"commit": {"message": "Revert \"change\"\n\nThis reverts commit %s.\n" % self.c}}
        repo = FakeRepo(commits=[msg], head=head)
        self.assertEqual((head, "success", "a revert PR: the exact git revert of %s" % self.c[:10]),
                         gate.gate_pr(repo, 5, self.clone()))

    def test_a_revert_the_gate_cannot_read_falls_back_to_its_record(self):
        # the audit of #205, M2: no fetchable PR ref (a read that fails) still writes a status, from the record
        msg = {"commit": {"message": "This reverts commit %s." % self.c}}
        repo = FakeRepo(commits=[msg], comments=[comment(record())])
        gate.run("pull_request", {"pull_request": {"number": 5}}, repo, "u", self.clone())
        self.assertEqual([(HEAD, "success", "audited at tier 2, xhigh")], repo.set)


class FakeRepo:
    """audit_gate.Repo's reads, from tables."""

    def __init__(self, files=("core/X.java",), comments=(), commits=(), contents=None, statuses=None,
                 author=gate.USER, reviews=(), head=HEAD, base_contents=None):
        self._files, self._comments, self._commits = list(files), list(comments), list(commits)
        self._contents, self._statuses = contents or {}, statuses or {}
        self._base_contents = base_contents or {}
        self._author, self._reviews, self._head = author, list(reviews), head
        self.set = []

    def pr(self, n):
        return {"number": n, "head": {"sha": self._head}, "base": {"ref": "main", "sha": OTHER},
                "user": {"login": self._author}}

    def reviews(self, n):
        return self._reviews

    def files(self, n):
        return self._files

    def comments(self, n):
        return self._comments

    def commits(self, n):
        return self._commits

    def file_at(self, path, ref):
        return (self._base_contents if ref == OTHER else self._contents).get(path)

    def status_of(self, sha):
        return self._statuses.get(sha)

    def set_status(self, sha, state, description, url):
        self.set.append((sha, state, description))


class Gate(unittest.TestCase):
    def test_the_paths_tier_comes_from_the_prs_own_agents_md(self):
        repo = FakeRepo(files=["docs/NEW_RULE.md"], comments=[comment(record(tier=0, effort="medium", design="none:docs"))],
                        contents={"AGENTS.md": "the new rule: `docs/NEW_RULE.md`"})
        self.assertEqual(("failure", "tier 0 is below the paths' tier 2"), gate.gate_pr(repo, 5, NOGIT)[1:])

    def test_an_audited_head_succeeds(self):
        repo = FakeRepo(comments=[comment(record())])
        self.assertEqual((HEAD, "success", "audited at tier 2, xhigh"), gate.gate_pr(repo, 5, NOGIT))

    def test_someone_elses_pr_waits_for_the_users_approval_of_its_head(self):
        ok = [comment(record())]
        self.assertEqual("pending", gate.gate_pr(FakeRepo(comments=ok, author="contributor"), 5, NOGIT)[1])

        def review(state, sha=HEAD, who=gate.USER):
            return {"user": {"login": who}, "state": state, "commit_id": sha}
        for reviews, want in (([review("APPROVED")], "success"),
                              ([review("APPROVED", sha=OTHER)], "pending"),  # an older head
                              ([review("APPROVED"), review("CHANGES_REQUESTED")], "pending"),
                              ([review("APPROVED"), review("COMMENTED")], "success"),
                              ([review("APPROVED", who="contributor")], "pending")):
            got = gate.gate_pr(FakeRepo(comments=ok, author="contributor", reviews=reviews), 5, NOGIT)[1]
            self.assertEqual(want, got, reviews)
        # approved, it still needs its audit
        self.assertEqual("pending", gate.gate_pr(FakeRepo(author="contributor", reviews=[review("APPROVED")]), 5, NOGIT)[1])

    def test_a_guard_deleted_or_rewritten_without_archunit_is_still_tier_2(self):
        # the audit of #205's second round: ArchUnit is read at the base too
        p = "spec/src/test/java/com/legend/spec/SpecBoundaryTest.java"
        old = {p: "import com.tngtech.archunit.lang.ArchRule;"}
        for head in ({}, {p: "class SpecBoundaryTest {}"}):  # deleted; rewritten
            repo = FakeRepo(files=[p], comments=[comment(record(tier=1, effort="high"))], contents=head,
                            base_contents=old)
            self.assertEqual(("failure", "tier 1 is below the paths' tier 2"), gate.gate_pr(repo, 5, NOGIT)[1:])

    def test_no_test_text_is_read_when_other_paths_make_it_tier_2(self):
        reads = []

        class Counting(FakeRepo):
            def file_at(self, path, ref):
                reads.append(path)
                return None
        repo = Counting(files=["core/X.java", "x/src/test/java/FooTest.java"], comments=[comment(record())])
        self.assertEqual("success", gate.gate_pr(repo, 5, NOGIT)[1])
        self.assertNotIn("x/src/test/java/FooTest.java", reads)

    def test_a_java_test_importing_archunit_raises_the_tier(self):
        p = "x/src/test/java/com/legend/PlainNameTest.java"
        repo = FakeRepo(files=[p], comments=[comment(record(tier=1, effort="high"))],
                        contents={p: "import com.tngtech.archunit.core.domain.JavaClasses;"})
        self.assertEqual(("failure", "tier 1 is below the paths' tier 2"), gate.gate_pr(repo, 5, NOGIT)[1:])
        repo = FakeRepo(files=[p], comments=[comment(record(tier=1, effort="high"))], contents={p: "class T {}"})
        self.assertEqual("success", gate.gate_pr(repo, 5, NOGIT)[1])

    def test_a_comment_on_an_issue_does_nothing(self):
        repo = FakeRepo()
        self.assertEqual(0, gate.run("issue_comment", {"issue": {"number": 3}}, repo, "u"))
        self.assertEqual([], repo.set)

    def test_a_comment_sets_the_prs_head(self):
        repo = FakeRepo(comments=[comment(record(), cid=1)])
        gate.run("issue_comment", {"action": "created", "issue": {"number": 3, "pull_request": {}},
                                   "comment": comment("thanks", cid=2)}, repo, "u", NOGIT)
        self.assertEqual([(HEAD, "success", "audited at tier 2, xhigh")], repo.set)

    def on_comment(self, listed, action, woke):
        repo = FakeRepo(comments=listed)
        gate.run("issue_comment", {"action": action, "issue": {"number": 5, "pull_request": {}}, "comment": woke},
                 repo, "u", NOGIT)
        return repo.set

    def test_the_comment_that_woke_the_gate_counts_though_the_list_lags(self):
        # 2026-12-11, run 48745167186 on #211: the list, read three seconds after the record was made, lacked it
        listed = [comment("an earlier report", cid=1)]
        woke = comment(record() + "\n\nthe report", assoc="MEMBER", at="2026-12-11T08:28:38Z", cid=2)
        self.assertEqual("pending", gate.gate_pr(FakeRepo(comments=listed), 5, NOGIT)[1])  # the list alone
        self.assertEqual([(HEAD, "success", "audited at tier 2, xhigh")], self.on_comment(listed, "created", woke))

    def test_a_comment_listed_and_in_the_event_counts_once(self):
        woke = comment(record(), cid=2)
        self.assertEqual([woke], gate.with_woken([comment(record(), cid=2)], "created", woke))
        self.assertEqual(1, len(gate.records(gate.with_woken([woke], "created", woke), HEAD)))

    def test_an_edit_is_judged_by_its_new_body(self):
        old, new = comment(record(verdict="fail"), cid=2), comment(record(), cid=2)
        self.assertEqual("success", self.on_comment([old], "edited", new)[0][1])
        self.assertEqual("pending", self.on_comment([new], "edited", comment("withdrawn", cid=2))[0][1])

    def test_a_deleted_comments_record_is_not_counted(self):
        # the list can still hold it, as it can still lack a new one
        gone = comment(record(), cid=2)
        self.assertEqual("pending", self.on_comment([comment("a note", cid=1), gone], "deleted", gone)[0][1])
        self.assertEqual("pending", self.on_comment([comment("a note", cid=1)], "deleted", gone)[0][1])
        # an earlier record still standing decides
        earlier = comment(record(verdict="fail"), at="2026-12-10T09:00:00Z", cid=1)
        self.assertEqual(("failure", "the audit's verdict is fail"),
                         self.on_comment([earlier, gone], "deleted", gone)[0][1:])

    def test_a_push_judges_the_listed_comments(self):
        # a pull_request (synchronize) event carries no comment: the list alone decides, as before
        repo = FakeRepo(comments=[comment(record(), cid=1)])
        gate.run("pull_request", {"action": "synchronize", "pull_request": {"number": 5}}, repo, "u", NOGIT)
        self.assertEqual([(HEAD, "success", "audited at tier 2, xhigh")], repo.set)
        repo = FakeRepo(comments=[comment(record(sha=OTHER), cid=1)])
        gate.run("pull_request", {"action": "synchronize", "pull_request": {"number": 5}}, repo, "u", NOGIT)
        self.assertEqual("pending", repo.set[0][1])

    def test_a_queue_entry_follows_its_prs_head(self):
        mg = {"merge_group": {"head_sha": OTHER, "head_ref": "refs/heads/gh-readonly-queue/main/pr-202-" + "d" * 40}}
        repo = FakeRepo(statuses={HEAD: "success"})
        gate.run("merge_group", mg, repo, "u")
        self.assertEqual([(OTHER, "success", "PR #202 has an audit on its head")], repo.set)
        repo = FakeRepo(statuses={HEAD: "pending"})
        gate.run("merge_group", mg, repo, "u")
        self.assertEqual("failure", repo.set[0][1])

    def test_the_queue_ref_names_its_pr(self):
        self.assertEqual(202, gate.queue_pr("refs/heads/gh-readonly-queue/main/pr-202-" + "d" * 40))
        self.assertIsNone(gate.queue_pr("refs/heads/main"))


class RealRepo(unittest.TestCase):
    """audit_gate.Repo through tools/ci/gh.py, against a fake GitHub."""

    def repo(self, routes):
        self.calls = []

        def transport(method, url, headers, body):
            path = url.split("api.github.com/", 1)[1]
            self.calls.append((method, path, headers.get("Accept")))
            got = routes.get(path, 404)
            if isinstance(got, int):
                return got, {}, b""
            return 200, {}, got if isinstance(got, bytes) else __import__("json").dumps(got).encode()
        return gate.Repo(gh.GitHub("o/r", "t", transport=transport, sleep=lambda s: None))

    def test_a_missing_file_is_none_and_a_status_is_written(self):
        repo = self.repo({"repos/o/r/contents/AGENTS.md?ref=" + HEAD: b"text", "repos/o/r/statuses/" + HEAD: {}})
        self.assertEqual("text", repo.file_at("AGENTS.md", HEAD))
        self.assertIsNone(repo.file_at("docs/designs/none.md", HEAD))
        repo.set_status(HEAD, "success", "x" * 200, "u")
        method, path, _ = self.calls[-1]
        self.assertEqual(("POST", "repos/o/r/statuses/" + HEAD), (method, path))

    def test_renames_count_both_names(self):
        repo = self.repo({"repos/o/r/pulls/5/files?per_page=100&page=1": [{"filename": "a.md", "previous_filename": "core/A.java"}]})
        self.assertEqual(["a.md", "core/A.java"], repo.files(5))

    def test_a_file_is_asked_for_raw(self):
        repo = self.repo({"repos/o/r/contents/AGENTS.md?ref=" + HEAD: b"text"})
        self.assertEqual("text", repo.file_at("AGENTS.md", HEAD))
        self.assertEqual("application/vnd.github.raw", self.calls[-1][2])

if __name__ == "__main__":
    unittest.main()
