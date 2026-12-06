import re,sys,collections
S='/tmp/claude-0/s/556149567185/scratchpad'
lane=sys.argv[1]; strictlog=sys.argv[2] if len(sys.argv)>2 else f'{S}/strict-{lane}.log'
def status(path):
    st={}
    for l in open(path,errors='replace'):
        m=re.match(r'\[corpus2\] (FAIL|UNWITNESSED) (\S+)',l)
        if m: st[m.group(2)]=m.group(1)
    return st
def fires(path):
    f=collections.defaultdict(set)
    for l in open(path,errors='replace'):
        m=re.match(r'\[spike4\] fire (L\d+) (\S+) x',l)
        if m: f[m.group(2)].add(m.group(1))
    return f
b=status(f'{S}/base-{lane}.log'); s=status(strictlog); fb=fires(f'{S}/base-{lane}.log')
moved={t:(b.get(t,'PASS'),s.get(t,'PASS')) for t in set(b)|set(s) if b.get(t,'PASS')!=s.get(t,'PASS')}
by=collections.defaultdict(list)
for t,(x,y) in sorted(moved.items()):
    by[','.join(sorted(fb.get(t,[]))) or 'NONE'].append((t,x,y))
print('moved',len(moved), collections.Counter(f'{x}->{y}' for x,y in moved.values()))
for k,v in sorted(by.items(), key=lambda kv:-len(kv[1])):
    print(f'== fired[{k}] {len(v)}', collections.Counter(f'{x}->{y}' for _,x,y in v))
    if '-v' in sys.argv:
        for t,x,y in v: print('   ',t,x,'->',y)
# fire counts per code
c=collections.Counter(code for t in fb for code in fb[t])
print('tests firing per code',dict(sorted(c.items())))
