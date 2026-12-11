# RECORD (2026-12-11): summarize a V8 .cpuprofile: python3 profsum.py FILE [N_SELF] [N_INCLUSIVE]
import json, sys, collections
p = json.load(open(sys.argv[1]))
nodes = {n['id']: n for n in p['nodes']}
parent = {}
for n in p['nodes']:
    for c in n.get('children', []): parent[c] = n['id']
# self time per node from samples
dt = p['timeDeltas']; samples = p['samples']
selft = collections.Counter()
for s, d in zip(samples, dt): selft[s] += d
total = sum(dt)
def name(n):
    cf = n['callFrame']; return cf['functionName'] or ('(anon %s)' % cf.get('url','')[-30:])
self_by = collections.Counter(); incl_by = collections.Counter()
for nid, t in selft.items():
    self_by[name(nodes[nid])] += t
    seen = set(); x = nid
    while x is not None:
        nm = name(nodes[x])
        if nm not in seen: incl_by[nm] += t; seen.add(nm)
        x = parent.get(x)
N = int(sys.argv[2]) if len(sys.argv) > 2 else 40
print('total ms', total/1000)
print('--- SELF')
for k, v in self_by.most_common(N): print(f'{v/total*100:5.1f}% {v/1000:8.0f}ms  {k[:150]}')
if len(sys.argv) > 3:
    print('--- INCLUSIVE')
    for k, v in incl_by.most_common(int(sys.argv[3])): print(f'{v/total*100:5.1f}% {v/1000:8.0f}ms  {k[:150]}')
