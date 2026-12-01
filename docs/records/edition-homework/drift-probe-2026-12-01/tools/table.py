import sys, collections, re, os
def rows(path):
    with open(path, encoding='utf-8') as f:
        for line in f:
            p = line.rstrip('\n').split('\t')
            if len(p) >= 11 and p[0] != 'body': yield p
def bucket(o):
    o = re.sub(r'\(cols.*', '', o)
    if o == 'same': return 'same'
    if o.startswith('same'): return 'same~'
    if o.startswith('both-raised(same'): return 'both-raised='
    if o in ('product-refused','skipped-target'): return 'prod-refused'
    if o.startswith('skipped'): return 'skipped'
    if o.startswith('bound-un'): return 'unsupported'
    if o == 'lane-unplanned': return 'unsupported'
    return o
cols = ['same','same~','both-raised=','different','product-raised','lane-raised','prod-refused','skipped','unsupported']
print('%-22s %-9s %-6s %6s ' % ('lane','judge','role','total') + ' '.join('%12s' % c for c in cols))
for path in sys.argv[1:]:
    name = os.path.basename(os.path.dirname(path)) + '/' + os.path.basename(path)[:-4]
    c = collections.defaultdict(collections.Counter)
    for r in rows(path):
        if not re.match(r'^(side|bound)', r[3]): continue
        role = 'bound' if r[3].startswith('bound') else 'side'
        c[(r[1], role)][bucket(r[5])] += 1
    for k in sorted(c):
        t = sum(c[k].values())
        print('%-22s %-9s %-6s %6d ' % (name, k[0], k[1], t) + ' '.join('%12d' % c[k][x] for x in cols) + ('  other=' + str({x:v for x,v in c[k].items() if x not in cols}) if any(x not in cols for x in c[k]) else ''))
