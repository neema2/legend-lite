import re,sys,collections
S='/tmp/claude-0/s/556149567185/scratchpad'
def status(path):
    st={}
    for l in open(path,errors='replace'):
        m=re.match(r'\[corpus2\] (FAIL|UNWITNESSED) (\S+)',l)
        if m: st[m.group(2)]=m.group(1)
    return st
for lane in ['duckdb','h2']:
    full=status(f'{S}/base-{lane}.log'); sb=status(f'{S}/sub-{lane}-base.log')
    allt=open(f'{S}/list-{lane}-ALL.txt').read().split()
    inc=[t for t in allt if full.get(t,'PASS')!=sb.get(t,'PASS')]
    print(f'## {lane}: subset base vs full base disagreements: {len(inc)}', inc[:5])
    for c in ['L2','L3','L4','L5','L6','L7','L8','L9','L12']:
        ts=open(f'{S}/list-{lane}-{c}.txt').read().split(); st=status(f'{S}/sub-{lane}-{c}.log')
        mv=[(t,full.get(t,'PASS'),st.get(t,'PASS')) for t in ts if full.get(t,'PASS')!=st.get(t,'PASS')]
        print(f'{c}: fired {len(ts)}; moved {len(mv)} {dict(collections.Counter(f"{a}->{b}" for _,a,b in mv))}')
        if '-v' in sys.argv or len(mv)<=12:
            for t,a,b in mv: print('    ',t,a,'->',b)
