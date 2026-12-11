"""THE NIGHT'S CAPS FROM ONE NUMBER (the nightly redesign, 2026-12-08; the user: "design it for 150 and then we scale it
down to 75 for now until we get to 150 ramp").

    python3 night_caps.py <NIGHT_SLOTS> <tools/ci>

Prints a JSON object: each caller of nightly.yml and its matrix's max-parallel, its share of NIGHT_SLOTS in proportion
to the jobs it holds (read from the maps), at least 1 and at most its jobs. At NIGHT_SLOTS >= the night's jobs every
cap is its job count: nothing queues.
"""

import json
import math
import os
import sys

PLATFORMS = ("linux", "linux-arm", "macos", "windows")
# (the cloud has a fixed cap of its own in nightly.yml, outside NIGHT_SLOTS: its fourteen jobs at once, since 2026-12-11)


def sizes(root):
    with open(os.path.join(root, "builds.json"), encoding="utf-8") as f:
        build = len(json.load(f)["builds"]) + 1  # and the product
    out = {}
    for p in PLATFORMS:
        path = os.path.join(root, "shards-%s.json" % p)
        if not os.path.exists(path):
            path = os.path.join(root, "shards.json")
        with open(path, encoding="utf-8") as f:
            m = json.load(f)
        out[p + "-build"] = build
        out[p + "-early"] = 1 + sum(1 for s in m["shards"] if s["stage"] == "early")  # and product_checks
        out[p] = len(m["whole_lanes"]) + sum(1 for s in m["shards"] if s["stage"] == "late")
    # Linux x86's night also runs the extra lanes' map (NIGHTLY-DESIGN.md §9.5)
    with open(os.path.join(root, "shards-linux-nightly.json"), encoding="utf-8") as f:
        m = json.load(f)
    out["linux-extra-early"] = sum(1 for s in m["shards"] if s["stage"] == "early")
    out["linux-extra"] = len(m["whole_lanes"]) + sum(1 for s in m["shards"] if s["stage"] == "late")
    return out


def caps(slots, size):
    total = sum(size.values())
    return {k: max(1, min(v, math.floor(v * slots / total))) for k, v in size.items()}


if __name__ == "__main__":
    print(json.dumps(caps(int(sys.argv[1]), sizes(sys.argv[2])), sort_keys=True))
