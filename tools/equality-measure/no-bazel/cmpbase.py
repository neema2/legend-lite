#!/usr/bin/env python3
# cmpbase.py <run dir> <db>: cell-by-cell against the committed baseline, for one database
import sys, collections
run, db = sys.argv[1], sys.argv[2]
def load(paths):
    m = {}
    for p in paths:
        try: f = open(p)
        except FileNotFoundError: continue
        for l in f:
            c = l.rstrip('\n').split('\t')
            if len(c) < 10 or c[6] != db: continue
            m[(c[0], c[4], c[5], c[7])] = (c[8], c[9][:160])
    return m
import os
B = os.environ['BASE']
base = load([B + '/positions.tsv', B + '/positions-functions.tsv', B + '/positions-store.tsv'])
now = load([run + '/positions.tsv', run + '/positions-functions.tsv', run + '/positions-store.tsv'])
ok = lambda o: o in ('ANSWER', 'PASS', 'FAIL')
c = collections.Counter(); ex = collections.defaultdict(list)
for k, (o, a) in now.items():
    if k not in base: c['new cell'] += 1; continue
    bo, ba = base[k]
    if ok(bo) and not ok(o): c['answered -> not'] += 1; ex['answered -> not: ' + a[:90]].append(k)
    elif not ok(bo) and ok(o): c['not -> answered'] += 1
    elif ok(bo) and ok(o) and ba != a: c['answer changed'] += 1; ex['answer changed'].append(k)
    else: c['same'] += 1
print(db, dict(c), 'baseline cells', len(base))
for sig, ks in sorted(ex.items(), key=lambda kv: -len(kv[1]))[:int(sys.argv[3]) if len(sys.argv) > 3 else 8]:
    print(f'{len(ks):5d}  {sig[:150]}   e.g. {ks[0][0][:50]} @ {ks[0][1]}')
