"""//gates:heavy's nightly groups are exactly its members, each in one group (tools/ci/BUILD.bazel; the CI clean sheet,
2026-12-07, phase 1b)."""

import sys
import unittest

ARGS = sys.argv[1:]
sys.argv[1:] = []


def lines(path):
    with open(path, encoding="utf-8") as f:
        return [l.strip() for l in f if l.strip()]


class HeavyGroups(unittest.TestCase):
    def test_the_groups_are_exactly_heavy(self):
        heavy = set(lines(ARGS[0]))
        grouped = [t for path in ARGS[1:] for t in lines(path)]
        self.assertEqual([], sorted(t for t in set(grouped) if grouped.count(t) > 1), "a heavy target in two groups")
        self.assertEqual([], sorted(heavy - set(grouped)), "a heavy target in no group (gates/BUILD.bazel)")
        self.assertEqual([], sorted(set(grouped) - heavy), "a group target not in //gates:heavy")


if __name__ == "__main__":
    unittest.main()
