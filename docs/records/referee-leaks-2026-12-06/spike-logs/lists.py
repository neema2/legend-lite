import re,sys,collections
S='/tmp/claude-0/s/556149567185/scratchpad'; lane=sys.argv[1]
f=collections.defaultdict(set)
for l in open(f'{S}/base-{lane}.log',errors='replace'):
    m=re.match(r'\[spike4\] fire (L\d+) (\S+) x',l)
    if m: f[m.group(1)].add(m.group(2))
allt=set()
for c,ts in f.items():
    open(f'{S}/list-{lane}-{c}.txt','w').write('\n'.join(sorted(ts))+'\n'); allt|=ts
    print(c,len(ts))
open(f'{S}/list-{lane}-ALL.txt','w').write('\n'.join(sorted(allt))+'\n'); print('ALL',len(allt))
