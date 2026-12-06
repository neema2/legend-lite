#!/usr/bin/env python3
"""Round 4 (measure only, 2026-12-06): what the flip of the product's defaults to BOTH moves.
usage: moves.py <dir holding B0/ and F1/ logs>
A body follows a default when its judge differs between B0 (main's defaults) and F1 (flipped): a test naming its own
judge plans the same judge in both runs and is excluded. A move is a body that follows the default AND answers differently."""
import re, glob, os, sys, collections
d = sys.argv[1]
RT = ('test-runner_', 'compatibility_')
def bodies(run):
    out = collections.defaultdict(set)
    for p in glob.glob(os.path.join(d, run, '*.log')):
        if not os.path.basename(p).startswith(RT): continue
        for m in re.finditer(r'\[r3-body\] ([A-Z]+)\t([^\t]*)\t([^\t]*)\t([^\t]*)\t([^\n]*)', open(p, errors='replace').read()):
            mode, db, test, body, res = m.groups()
            out[(test, body, db)].add((mode, re.sub(r'\s+', ' ', res)[:220]))
    return out
b0, f1 = bodies('B0'), bodies('F1')
common = set(b0) & set(f1)
follow = [k for k in common if {m for m, _ in b0[k]} != {m for m, _ in f1[k]}]
moved = [k for k in follow if {r for _, r in b0[k]} != {r for _, r in f1[k]}]
print(f'# bodies in both runs {len(common)}; following a default (judge changed) {len(follow)}; moved {len(moved)}')
print('# by database', dict(collections.Counter(k[2] for k in moved)))
for k in sorted(moved, key=lambda k: (k[2], k[0], k[1])):
    print('\t'.join([k[2], k[0], k[1], 'B0=' + ' | '.join(sorted(f'{m}:{r}' for m, r in b0[k])), 'F1=' + ' | '.join(sorted(f'{m}:{r}' for m, r in f1[k]))]))
