import sys, csv, collections, re
csv.field_size_limit(10**9)
def rows(path):
    with open(path, encoding='utf-8') as f:
        for line in f:
            p = line.rstrip('\n').split('\t')
            if len(p) < 11 or p[0] == 'body': continue
            yield p
def outcome(o): return re.sub(r'\(cols.*', '', o)
for path in sys.argv[1:]:
    R = list(rows(path))
    print('=====', path, len(R), 'rows')
    side = [r for r in R if re.match(r'^(side|bound)', r[3])]
    c = collections.Counter()
    for r in side:
        role = re.sub(r'\d+$', '', r[3])
        c[(r[1], role, outcome(r[5]))] += 1
    for k, v in sorted(c.items(), key=lambda kv: (kv[0][0], kv[0][1], -kv[1])):
        print('  %-9s %-8s %-32s %6d' % (k[0], k[1], k[2], v))
    # static
    s = collections.Counter()
    for r in side:
        if r[8] == '': continue
        role = re.sub(r'\d+$', '', r[3])
        lk = 'const' if r[6].startswith('const') else 'stmt'
        pk = 'const' if r[7].startswith('const') else 'stmt'
        s[(r[1], role, lk + '/' + pk, r[8])] += 1
    print('  -- static: lane/product kind, sqlEqual')
    for k, v in sorted(s.items()):
        print('  %-9s %-8s %-12s %-6s %6d' % (k + (v,)))
    # planning rows deduped
    plan = set()
    for r in R:
        if r[3] in ('assert', 'skip'):
            key = (r[0], r[1], r[2], r[3], r[4], r[6]) if r[2] and r[2][0].isdigit() else None
            plan.add(key if key else (r[0], r[1], r[2], r[3], r[4], r[6], id(r)))
    a = collections.Counter()
    for k in plan:
        if k[3] == 'assert': a[(k[1], 'asserts', k[4] if k[1] == 'host' else k[5])] += 1
        else: a[(k[1], 'skip', k[4] + ' ' + k[5])] += 1
    print('  -- planning rows (deduped by body+assert)')
    for k, v in sorted(a.items()):
        print('  %-9s %-8s %-45s %6d' % (k + (v,)))
