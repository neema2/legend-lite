import sys, re, collections
import os; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from unread import scan
from guards import keywords, enclosing_case
RAISE = re.compile(r"THEN CAST\(CHR\(31\) \|\| \('.LG#")
c = collections.Counter(); files = collections.defaultdict(set)
for p in sys.argv[1:]:
    sql = open(p, encoding='utf-8', errors='replace').read()
    depth = scan(sql); kws = keywords(sql, depth)
    thenidx = {pos: i for i, (pos, k, d) in enumerate(kws) if k == 'THEN'}
    for m in RAISE.finditer(sql):
        cs, el, en = enclosing_case(kws, thenidx[m.start()])
        cond = sql[cs + 10:m.start()].strip()
        val = sql[el+5:el+20] if el else ''
        key = re.sub(r'"t\d+"', '"tN"', cond)
        key = re.sub(r'_\d+"', '_N"', key)
        c[(key[:200], val[:6])] += 1; files[(key[:200], val[:6])].add(p.split('/')[-1].split('__')[-1].rsplit('_',1)[0])
for (k, v), n in c.most_common(40):
    print(n, '|', v, '|', k, '|', sorted(files[(k, v)])[:6])
