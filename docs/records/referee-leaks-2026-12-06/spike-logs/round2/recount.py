# Recount every move with four outcomes: PASS, FAIL, UNWITNESSED, ACCEPTED (from the committed accepted roster).
import re,collections,sys
S='/tmp/claude-0/s/556149567185/scratchpad'; R='/home/user/legend-lite/spec/src/test/resources/rcorpus'
acc={l:{x.split(' ||| ')[0].strip() for x in open(f'{R}/{l}-accepted-roster.txt') if x.strip()} for l in ['duckdb','h2']}
def status(path,lane):
    st={}
    for l in open(path,errors='replace'):
        m=re.match(r'\[corpus2\] (FAIL|UNWITNESSED) (\S+)',l)
        if m: st[m.group(2)]=m.group(1)
    return lambda t: st.get(t) or ('ACCEPTED' if t in acc[lane] else 'PASS')
def moves(base,strict,lane,tests=None):
    b=status(base,lane); s=status(strict,lane)
    if tests is None:
        tests=set()
        for p in (base,strict):
            for l in open(p,errors='replace'):
                m=re.match(r'\[corpus2\] (FAIL|UNWITNESSED) (\S+)',l)
                if m: tests.add(m.group(2))
        tests|=acc[lane]
    mv={t:(b(t),s(t)) for t in tests if b(t)!=s(t)}
    return mv
def c(mv): return dict(collections.Counter(f'{a}->{b}' for a,b in mv.values()))
for lane in ['duckdb','h2']:
    print('#####',lane)
    print('round1 all-strict:',c(moves(f'{S}/base-{lane}.log',f'{S}/strict-{lane}.log',lane)))
    for L in ['L2','L3','L4','L5','L6','L7','L8','L9','L12']:
        ts=open(f'{S}/list-{lane}-{L}.txt').read().split()
        print(f'round1 {L}:',c(moves(f'{S}/base-{lane}.log',f'{S}/sub-{lane}-{L}.log',lane,ts)))
    for L in ['L4a','L4n']:
        mv=moves(f'{S}/r2/base-{lane}.log',f'{S}/r2/strict-{L}-{lane}.log',lane)
        print(f'round2 {L}:',c(mv),'accepted:',sorted(t for t,(a,b) in mv.items() if a=='ACCEPTED'))
    for i in range(1,6):
        print(f'round2 L9 run{i}:',c(moves(f'{S}/r2/base-{lane}.log',f'{S}/r2/strict-L9-{i}-{lane}.log',lane)))
    ts=open(f'{S}/list-spike5.txt').read().split()
    b=status(f'{S}/base-{lane}.log',lane); mv=moves(f'{S}/base-{lane}.log',f'{S}/spike5off-{lane}.log',lane,ts)
    print('spike5 off:',c(mv),'others:',len(ts)-len(mv),dict(collections.Counter(b(t) for t in ts if t not in mv)))
    l9=open(f'{S}/list-{lane}-L9.txt').read().split()
    allmv=moves(f'{S}/base-{lane}.log',f'{S}/strict-{lane}.log',lane)
    print('L9 tests moved by all-strict:',len([t for t in l9 if t in allmv]))
