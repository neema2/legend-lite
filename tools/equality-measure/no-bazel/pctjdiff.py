#!/usr/bin/env python3
import sys
S='/tmp/claude-0/-home-user-legend-lite/37e604d0-f16d-5c80-a65e-84a7c2121e8e/scratchpad'
s=sys.argv[1]
def load(lab):
    out={}; n={}
    for l in open(S+'/pctj-%s-%s.log'%(lab,s),encoding='utf-8',errors='replace'):
        if l.startswith('@@J\t'):
            c=l.rstrip('\n').split('\t'); k=c[1]; n[k]=n.get(k,0)+1; k2=(k,n[k]); out[k2]=tuple(int(x) for x in c[2:5])
    return out
a=load('base'); b=load('head')
print('bodies base',len(a),'head',len(b),'| sums base',[sum(v[i] for v in a.values()) for i in range(3)],'head',[sum(v[i] for v in b.values()) for i in range(3)])
for k in sorted(set(a)|set(b), key=lambda k: -abs((b.get(k,(0,0,0))[2]-a.get(k,(0,0,0))[2]))):
    x=a.get(k); y=b.get(k)
    if x!=y: print('  ',k[0][-90:], '#%d'%k[1], 'statements,chars,plan', x,'->',y)
