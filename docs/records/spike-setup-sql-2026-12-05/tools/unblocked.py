# tests unblocked, approximated: each corpus test (run order, corpus2-elapsed.txt) takes the setup segment it ran under:
# the latest segment captured at or before it in its own package, else the latest one before it in the run.
import sys
order=[l.rstrip('\n').split('\t')[1] for l in open(sys.argv[1]) if '\t' in l]
seg={}
for l in open(sys.argv[2]):
    p=l.rstrip('\n').split('\t')
    seg[p[0]]=(p[1], p[2] if len(p)>2 else '')
def pkg(t): return t.rsplit('::',1)[0]
last_in_pkg={}; last=None
counts={'no setup before it':0,'ok':0,'setup-failed':0,'rows-differ (only the boolean-as-text cell)':0,'rows-differ':0}
for t in order:
    if t in seg:
        last_in_pkg[pkg(t)]=t; last=t
    src=last_in_pkg.get(pkg(t), last)
    if src is None: counts['no setup before it']+=1; continue
    v,why=seg[src]
    if v=='rows-differ':
        parts=[x.strip() for x in why.split('|')]
        if all(x.startswith('PERSONNAMEPARAMETER:') for x in parts): v='rows-differ (only the boolean-as-text cell)'
    counts[v]=counts.get(v,0)+1
print('\t'.join(f'{k}={v}' for k,v in counts.items()), 'of', len(order))
