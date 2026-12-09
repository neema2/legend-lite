"""THE LANES' LISTS ARE SORTED (2026-12-09, the user, on what makes concurrent contributions painful: "start cheap").

Each `tests = [...]` list of gates/BUILD.bazel is kept in label order, every entry with the comment lines above it, so
two changes that each add a test land on different lines and merge without a conflict (an append at the end made every
such pair conflict). Fix: put the new entry, with its comment, where its label sorts. A list that holds anything but
labels, comments and blank lines fails as unreadable, so the guard cannot be switched off by its shape.
"""

import os
import re
import sys
import unittest

ITEM = re.compile(r'^\s*"([^"]+)",(\s*#.*)?$')


def unsorted_lists(text):
    """(line, the labels in order) of each `tests` list that is not in label order; a line neither a label, a comment
    nor blank raises."""
    out = []
    lines = text.split("\n")
    i = 0
    while i < len(lines):
        if re.match(r"^\s*tests = \[\s*$", lines[i]):
            start, labels = i + 1, []
            i += 1
            while not re.match(r"^\s*\],?\s*$", lines[i]):
                m = ITEM.match(lines[i])
                if m:
                    labels.append(m.group(1))
                elif lines[i].strip() and not lines[i].strip().startswith("#"):
                    raise ValueError("gates/BUILD.bazel line %d: not a label, a comment or blank: %s" % (i + 1, lines[i]))
                i += 1
            if labels != sorted(labels):
                out.append((start, labels))
        i += 1
    return out


class LanesSorted(unittest.TestCase):
    def test_the_gates_lists_are_sorted(self):
        path = os.environ.get("GATES_BUILD") or sys.argv[1]
        with open(path, encoding="utf-8") as f:
            bad = unsorted_lists(f.read())
        self.assertEqual([], [n for n, _ in bad],
                         "gates/BUILD.bazel: a tests list out of label order (at these lines): put each entry, with the"
                         " comment above it, where its label sorts")

    def test_it_bites(self):
        planted = 'x(\n    tests = [\n        "//b:t",\n        # a note\n        "//a:t",\n    ],\n)\n'
        self.assertEqual([2], [n for n, _ in unsorted_lists(planted)])
        self.assertEqual([], unsorted_lists(planted.replace('"//b:t"', '"//c:t"').replace('"//a:t"', '"//d:t"')))
        with self.assertRaises(ValueError):
            unsorted_lists(planted.replace('        # a note\n', '        ] + [\n'))


if __name__ == "__main__":
    if len(sys.argv) > 1:
        os.environ.setdefault("GATES_BUILD", sys.argv.pop(1))
    unittest.main()
