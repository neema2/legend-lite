"""A PR'S TIER: THE AUDIT'S EFFORT FOLLOWS THE RISK (the merge flow, 2026-12-10:
docs/decisions/merge-flow-2026-12-10.md, section 3, whose table this is).

    python3 tiers.py <path>...    (prints the tier of each path, then the PR's: the highest)

- tier 2 (xhigh): `core/`; the build and CI (every file at the repository's root but Markdown and `progress*.txt`,
  every `*.bzl`, and `.github/`, `gates/`, `tools/`, `third_party/`); the guards (every test whose name says it is one,
  and compatibility's system guards and their lists, `System*.java`, wherever they live); the rules (`AGENTS.md`,
  `docs/decisions/`, `docs/register/`, `docs/designs/`, and every file `AGENTS.md` links or names by its own path);
- tier 1 (high): every other path that is not a document;
- tier 0 (medium): every other document (`*.md`, the root's `progress*.txt`, the rest of `docs/` but its build
  files).

The classes are classes: a new file in one is in its tier with no edit here. The documents `AGENTS.md` names are read
from `AGENTS.md` itself (a file, never a folder: `AGENTS.md` names `docs/` and `docs/records/` as places, not as rules).
"""

import fnmatch
import os
import re
import sys

EFFORTS = ("low", "medium", "high", "xhigh", "max")
EFFORT = {0: "medium", 1: "high", 2: "xhigh"}

_TIER2_DIRS = ("core/", ".github/", "gates/", "tools/", "third_party/",
               "docs/decisions/", "docs/register/", "docs/designs/")
_GUARD = re.compile(r"^(?:.*(?:Guard|Ledger|Census|Ratchet|Architecture|Discipline).*Test\.(?:java|kt|py)|System\w*\.java)$")
# a document named in AGENTS.md: a link's target or a code span, under docs/, ending .md
_NAMED = re.compile(r"(?:\]\(|`)(docs/[^)`\s#]+?\.md)(?:[)`#])")


def agents_docs(agents_text):
    """The documents AGENTS.md links or names, as repository paths."""
    return frozenset(_NAMED.findall(agents_text))


def is_document(path):
    """Markdown anywhere, a root progress*.txt, and any other file under docs/ but a build file (docs/BUILD.bazel is
    code: its tests read what it names)."""
    base = path.rsplit("/", 1)[-1]
    if base in ("BUILD", "BUILD.bazel") or base.endswith(".bzl"):
        return False
    return path.endswith(".md") or path.startswith("docs/") or ("/" not in path and fnmatch.fnmatchcase(base, "progress*.txt"))


def tier(path, named):
    """One path's tier; `named` is agents_docs() of the AGENTS.md the PR would land."""
    base = path.rsplit("/", 1)[-1]
    if path == "AGENTS.md" or path in named or path.startswith(_TIER2_DIRS) or _GUARD.match(base):
        return 2
    if base.endswith(".bzl") or ("/" not in path and not is_document(path)):
        return 2
    return 0 if is_document(path) else 1


def pr_tier(paths, named):
    """The highest tier of a PR's paths (a rename counts both names: the caller passes both)."""
    return max((tier(p, named) for p in paths), default=0)


def effort_at_least(effort, needed):
    return effort in EFFORTS and EFFORTS.index(effort) >= EFFORTS.index(needed)


def main(argv):
    root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    with open(os.path.join(root, "AGENTS.md"), encoding="utf-8") as f:
        named = agents_docs(f.read())
    for p in argv:
        print("%d %s" % (tier(p, named), p))
    t = pr_tier(argv, named)
    print("tier %d (audit effort %s)" % (t, EFFORT[t]))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
