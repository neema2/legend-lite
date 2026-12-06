#!/usr/bin/env python3
"""Round 3, item 1 (measure only, 2026-12-06): every lite-door body whose outcome under BOTH differs from HOST's.
usage: item1_outcomes.py <dir with R1/ and R2/ logs, untarred from logs-R1-R6.tar.gz>
Reads the [r3-body] lines (testing.Program's probe: judge, database, test, body, outcome)."""
import re, glob, collections, os, sys
d = sys.argv[1]
rows = []
for p in glob.glob(os.path.join(d, 'R1/*.log')) + glob.glob(os.path.join(d, 'R2/*.log')):
    for m in re.finditer(r'\[r3-body\] ([A-Z]+)\t([^\t]*)\t([^\t]*)\t([^\t]*)\t([^\n]*)', open(p, errors='replace').read()):
        rows.append(m.groups())
out = collections.defaultdict(lambda: collections.defaultdict(set))
for mode, db, test, body, res in rows:
    out[(test, body, db)][mode].add(re.sub(r'\s+', ' ', res)[:200])
seen = [k for k, v in out.items() if 'HOST' in v and 'BOTH' in v]
diff = [(k, out[k]) for k in seen if out[k]['HOST'] != out[k]['BOTH']]
print(f'# body lines {len(rows)}; (test, body, database) under HOST and BOTH {len(seen)}; differing {len(diff)}')
for (test, body, db), v in sorted(diff, key=lambda x: (x[0][2], x[0][0], x[0][1])):
    print('\t'.join([db, test, body, 'HOST=' + ' | '.join(sorted(v['HOST'])), 'BOTH=' + ' | '.join(sorted(v['BOTH']))]))
