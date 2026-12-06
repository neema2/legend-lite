import re,collections
S='/tmp/claude-0/s/556149567185/scratchpad'
def status(path):
    st={}
    for l in open(path,errors='replace'):
        m=re.match(r'\[corpus2\] (FAIL|UNWITNESSED) (\S+)',l)
        if m: st[m.group(2)]=m.group(1)
    return st
for lane in ['duckdb','h2']:
    full=status(f'{S}/base-{lane}.log'); st=status(f'{S}/sub-{lane}-L4.log')
    kinds=collections.defaultdict(set)
    for l in open(f'{S}/base-{lane}.log',errors='replace'):
        m=re.match(r'\[spike4\] (L4-(?:tab|graph)-kind) (\S+) (\S+) x',l)
        if m: kinds[m.group(3)].add(m.group(1)+' '+m.group(2))
    ts=open(f'{S}/list-{lane}-L4.txt').read().split()
    mv=[t for t in ts if full.get(t,'PASS')!=st.get(t,'PASS')]
    c=collections.Counter(' + '.join(sorted(k for k in kinds[t] if 'Integer/golden-Decimal' not in k)) for t in mv)
    pk=collections.Counter(t.rsplit('::',1)[0] for t in mv)
    print('##',lane,len(mv)); [print('  ',n,k) for k,n in c.most_common()]
    print('  packages:',pk.most_common(8))
    nm=[t for t in ts if t not in mv]; print('  fired, not moved:', [(t,full.get(t,'PASS')) for t in nm][:14])
