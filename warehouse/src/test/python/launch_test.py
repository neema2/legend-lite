"""THE WAREHOUSE'S LAUNCH CHECK (the build rebuild's L1c, 2026-10-07: docs/build-inventory/program/PHASE_8.md, U-6 and
OD-2; a Bazel test since 2026-12-10, CI where Bazel judges, PR 3: until then `bazel run //warehouse:serve` and a grep in
gates-run.yml's warehouse job).

//warehouse:serve's executable is the native server itself, with no launcher or script between (warehouse_folder,
warehouse/defs.bzl), so an argument holding '&' and a space reaches it intact on every platform: Windows' command
interpreter, the one thing that would split it at '&', is never in the way. Started here as `bazel run` starts it -- the
executable, its arguments as a list, no shell -- the server's own refusal of a port that is not a number quotes the
argument back whole, and the server exits 2.
"""

import os
import subprocess
import unittest

from python.runfiles import runfiles

ARGUMENT = "x&y z"


class LaunchTest(unittest.TestCase):
    def test_an_argument_with_an_ampersand_and_a_space_reaches_the_server_intact(self):
        server = runfiles.Create().Rlocation(os.environ["WAREHOUSE_SERVE"])
        done = subprocess.run([server, "--port", ARGUMENT], stdin=subprocess.DEVNULL, capture_output=True, text=True,
                              timeout=45)
        said = done.stdout + done.stderr
        self.assertEqual(2, done.returncode, "the server's exit, not its refusal's 2:\n" + said)
        self.assertIn("takes a number, not '%s'" % ARGUMENT, said, "the argument did not reach the server intact")


if __name__ == "__main__":
    unittest.main()
