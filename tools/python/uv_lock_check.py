"""uv.lock holds the resolution `uv lock` would write from pyproject.toml now: uv's own check, `uv lock --check`,
offline (#133, in place of pip-compile's network re-resolution, :requirements.test).

It runs the uv release MODULE.bazel pins, which wrote the lock, on the hermetic Python 3.12 this test runs on, with an
empty cache. It reads the project as `bazel run //:uv_lock.update` does, `[tool.uv]` included. Of the machine's own
uv settings, the environment it gives uv keeps out every `UV_*` variable and the uv.toml under the user's and XDG's
config folders (all of them the test's own); a system-wide one (`/etc/uv/uv.toml`, Windows's under ProgramData) is
still read, as `uv lock` reads it. Not `--no-config`, which would also drop the project's resolver settings. Offline, uv
resolves from the lock alone: a lock that is current passes, and one that is not (a pin, a dependency or a `[tool.uv]`
setting changed without relocking; a version edited by hand) fails, reported by uv as a package "not found in the
cache" or a lock it cannot parse. It checks the resolution, not each file's hash or URL (lock_matches_pyproject checks
that every file has a hash).

    uv_lock_check.py <uv> <pyproject.toml> <uv.lock>   (runfiles paths)
"""

import os
import shutil
import subprocess
import sys
import tempfile

from python.runfiles import runfiles


def main():
    r = runfiles.Create()
    uv, pyproject, lock = (r.Rlocation(path) for path in sys.argv[1:4])
    scratch = os.environ.get("TEST_TMPDIR") or tempfile.mkdtemp()
    # the two files alone, in a folder of their own: uv reads nothing else of the repository
    project = os.path.join(scratch, "project")
    os.makedirs(project, exist_ok=True)
    shutil.copyfile(pyproject, os.path.join(project, "pyproject.toml"))
    shutil.copyfile(lock, os.path.join(project, "uv.lock"))
    command = [
        uv,
        "lock",
        "--check",
        "--offline",
        "--no-python-downloads",
        "--python",
        sys.executable,
        "--project",
        project,
        "--no-progress",
    ]
    # no uv setting from the environment, and no uv.toml under the user's or XDG's config folders (or Windows's
    # APPDATA): all of them the test's own and empty. A system-wide /etc/uv/uv.toml is still read, as `uv lock` reads it
    env = {k: v for k, v in os.environ.items() if not k.startswith("UV_")}
    home = os.path.join(scratch, "home")
    os.makedirs(home, exist_ok=True)
    for name in ("HOME", "USERPROFILE", "XDG_CONFIG_HOME", "XDG_CONFIG_DIRS", "APPDATA"):
        env[name] = home
    env["UV_CACHE_DIR"] = os.path.join(scratch, "uv-cache")
    result = subprocess.run(command, env=env, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        print(
            "uv lock --check failed: most likely uv.lock is stale, not the lock `uv lock` writes from pyproject.toml.\n"
            "Regenerate it: bazel run //:uv_lock.update\n"
            'Offline, uv reports a stale lock as a package "not found in the cache": the lock is at fault, not\n'
            "the cache. If uv's own words below name something else, that is the fault. uv said:\n"
            + result.stdout
            + result.stderr
        )
        sys.exit(1)
    print("ok: uv.lock's resolution is current for pyproject.toml (uv lock --check --offline)")


if __name__ == "__main__":
    main()
