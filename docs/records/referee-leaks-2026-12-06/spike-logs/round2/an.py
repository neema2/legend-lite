import re,collections,glob
S='/tmp/claude-0/s/556149567185/scratchpad/r2'
def status(path):
    st={}
    for l in open(path,errors='replace'):
        m=re.match(r'\[corpus2\] (FAIL|UNWITNESSED) (\S+)',l)
        if m: st[m.group(2)]=m.group(1)
    return st
def keyed(path,prefix):
    d=collections.defaultdict(set)
    for l in open(path,errors='replace'):
        if l.startswith('[spike4] '+prefix):
            parts=l.split(); d[parts[-2]].add(' '.join(parts[1:-2]))
    return d
for lane in ['duckdb','h2']:
    b=status(f'{S}/base-{lane}.log')
    print(f'##### {lane}: base fail={sum(1 for v in b.values() if v=="FAIL")} unw={sum(1 for v in b.values() if v=="UNWITNESSED")}')
    for c in ['L4a','L4n']:
        s=status(f'{S}/strict-{c}-{lane}.log')
        fires=keyed(f'{S}/base-{lane}.log',c+'-')
        mv=sorted(t for t in set(b)|set(s) if b.get(t,'PASS')!=s.get(t,'PASS'))
        print(f'{c}: tests firing {len(fires)}; moved {len(mv)}')
        kinds=collections.Counter(k for t in mv for k in fires.get(t,{'NOFIRE'}))
        print('   kinds of moved:',dict(kinds))
        for t in mv: print('     ',t,b.get(t,'PASS'),'->',s.get(t,'PASS'),sorted(fires.get(t,[])))
    shapes=keyed(f'{S}/base-{lane}.log','L9-shape')
    print('L9 shapes:',len(shapes),'tests', collections.Counter(' '.join(sorted(x.split()[1] for x in v)) for v in shapes.values()))
    for i in range(1,6):
        s=status(f'{S}/strict-L9-{i}-{lane}.log')
        mv=[t for t in set(b)|set(s) if b.get(t,'PASS')!=s.get(t,'PASS')]
        print(f'  L9 strict run {i}: moved {len(mv)}', mv[:5])
