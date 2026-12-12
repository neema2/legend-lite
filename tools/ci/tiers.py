"""A PR'S TIER: THE AUDIT'S EFFORT FOLLOWS THE RISK (the merge flow, 2026-12-10:
docs/decisions/merge-flow-2026-12-10.md, section 4, whose table this is).

    python3 tiers.py <path>...    (prints the tier of each path, then the PR's: the highest)

- tier 2 (xhigh):
  - `core/`;
  - the build and CI: every file at the repository's root but Markdown and `progress*.txt`, every `*.bzl`, and
    `.github/`, `gates/`, `tools/`, `third_party/`;
  - the guards and their lists: every file `tools/guards/shrink_only.py` watches (its WATCHED and GROW_ONLY pins);
    the Markdown a test reads as its register (READ_BY_TESTS); every test that
    imports ArchUnit (read from the file); every test whose name says it is a guard (`*Guard*`, `*Ledger*`,
    `*Census*`, `*Ratchet*`, `*Architecture*`, `*Discipline*`); compatibility's system guards and their lists
    (`System*.java`); every file whose name says it is a ratchet, ledger, census, allowlist or baseline
    (`ratchets.tsv`, `PctRatchets.java`, `docs/refusal-allowlist.tsv`, the SQL size pins'
    `lean-sql-baseline.tsv`, ...); the committed ledgers tests compare against, `docs/*.tsv`
    (`docs/BUILD.bazel`: "docs/ is prose, except for the committed LEDGERS some tests compare against");
  - the rules: `AGENTS.md`, `docs/decisions/`, `docs/register/`, `docs/designs/`, and every file `AGENTS.md` links or
    names by its own path;
- tier 1 (high): every other path that is not a document (data under `docs/` included: tests read some of it);
- tier 0 (medium): every other document. A document is Markdown, or the root's `progress*.txt`.

The classes are a FLOOR (the merge flow's "Amended (2026-12-10): the tier table is a floor"): what can be read
mechanically. A guard known only by reading it is the auditor's to raise. A new file in a class is in its tier with no
edit here, but READ_BY_TESTS, a hand list. What `AGENTS.md` names and what
`shrink_only.py` watches are read from the files the PR would land (a file, never a folder: `AGENTS.md` names `docs/`
and `docs/records/` as places, not as rules). The audit of #205 (2026-12-10, M1) found the name pattern alone left
twelve ArchUnit tests and the ratchet lists at tier 1, and `docs/refusal-allowlist.tsv` at tier 0.
"""

import ast
import fnmatch
import os
import re
import sys

EFFORTS = ("low", "medium", "high", "xhigh", "max")
# each tier's effort: the most a change of those paths needs; a smaller change takes less (the merge flow, amended
# 2026-12-12: an audit proportional to its change)
EFFORT = {0: "medium", 1: "high", 2: "xhigh"}

_TIER2_DIRS = ("core/", ".github/", "gates/", "tools/", "third_party/",
               "docs/decisions/", "docs/register/", "docs/designs/")
_GUARD = re.compile(r"^(?:.*(?:Guard|Ledger|Census|Ratchet|Architecture|Discipline).*Test\.(?:java|kt|py)|System\w*\.java)$")
_LIST = re.compile(r"ratchet|ledger|census|allowlist|baseline", re.I)
# Markdown whose text a test reads (//datacube:one_api_ledger_test reads this plan's register through copy_to_bin,
# which //tools/guards:markdown_inputs_test does not see: the merge flow's third audit, 2026-12-10). A hand list, shared
# with tools/ci/pr_plan.py: such a file is a guard's list (tier 2) and its edit is always tested.
READ_BY_TESTS = ("docs/DATACUBE_ONE_API_PLAN_2026_10_21.md",)
_DOCS_LEDGER = re.compile(r"^docs/[^/]+\.tsv$")
# a document named in AGENTS.md: a link's target or a code span, under docs/, ending .md
_NAMED = re.compile(r"(?:\]\(|`)(docs/[^)`\s#]+?\.md)(?:[)`#])")
ARCHUNIT = "com.tngtech.archunit"


def agents_docs(agents_text):
    """The documents AGENTS.md links or names, as repository paths."""
    return frozenset(_NAMED.findall(agents_text))


def watched(shrink_only_text):
    """The files tools/guards/shrink_only.py watches: its WATCHED and GROW_ONLY dicts' keys, read as literals."""
    got = set()
    for node in ast.parse(shrink_only_text or "").body:
        if isinstance(node, ast.Assign) and any(getattr(t, "id", "") in ("WATCHED", "GROW_ONLY") for t in node.targets):
            got |= set(ast.literal_eval(node.value))
    return frozenset(got)


def may_be_archunit(path):
    """A path whose text decides its tier: a Java test not already tier 2 by its path or name."""
    return path.endswith(".java") and "/src/test/" in path


def is_document(path):
    """Markdown anywhere, and a root progress*.txt."""
    return path.endswith(".md") or ("/" not in path and fnmatch.fnmatchcase(path, "progress*.txt"))


def tier(path, named, watch=frozenset(), archunit=frozenset()):
    """One path's tier. `named`: agents_docs() of the AGENTS.md the PR would land; `watch`: watched() of its
    shrink_only.py; `archunit`: the PR's paths whose text imports ArchUnit."""
    base = path.rsplit("/", 1)[-1]
    if path == "AGENTS.md" or path in named or path in watch or path in archunit or path in READ_BY_TESTS or \
            path.startswith(_TIER2_DIRS):
        return 2
    if _GUARD.match(base) or (_LIST.search(base) and not is_document(path)) or _DOCS_LEDGER.match(path):
        return 2
    if base.endswith(".bzl") or ("/" not in path and not is_document(path)):
        return 2
    return 0 if is_document(path) else 1


def pr_tier(paths, named, watch=frozenset(), archunit=frozenset()):
    """The highest tier of a PR's paths (a rename counts both names: the caller passes both)."""
    return max((tier(p, named, watch, archunit) for p in paths), default=0)


def effort_at_least(effort, needed):
    return effort in EFFORTS and EFFORTS.index(effort) >= EFFORTS.index(needed)


def main(argv):
    root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

    def read(rel):
        try:
            with open(os.path.join(root, rel), encoding="utf-8") as f:
                return f.read()
        except OSError:
            return ""
    named, watch = agents_docs(read("AGENTS.md")), watched(read("tools/guards/shrink_only.py"))
    archunit = frozenset(p for p in argv if may_be_archunit(p) and ARCHUNIT in read(p))
    for p in argv:
        print("%d %s" % (tier(p, named, watch, archunit), p))
    t = pr_tier(argv, named, watch, archunit)
    print("tier %d (audit effort up to %s)" % (t, EFFORT[t]))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
