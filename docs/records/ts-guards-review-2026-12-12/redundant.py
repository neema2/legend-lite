import sys, re, collections
import os; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from unread import scan
KW = re.compile(r'\b(CASE|END|WHEN|THEN|ELSE)\b')
RAISE = re.compile(r"THEN CAST\(CHR\(31\) \|\| \('.LG#")
COL = re.compile(r'"t\d+"\."[^"]+"')
def cases(sql, depth):
    kws = [(m.start(), m.group(1), depth[m.start()]) for m in KW.finditer(sql) if depth[m.start()] >= 0]
    stack = []; out = []  # (case_pos, end_pos, [(when_pos, then_pos)], else_pos)
    for p, k, d in kws:
        if k == 'CASE': stack.append({'pos': p, 'd': d, 'whens': [], 'else': None, 'cur': None})
        elif k == 'WHEN' and stack and stack[-1]['d'] == d: stack[-1]['cur'] = p
        elif k == 'THEN' and stack and stack[-1]['d'] == d and stack[-1]['cur'] is not None:
            stack[-1]['whens'].append((stack[-1]['cur'], p)); stack[-1]['cur'] = None
        elif k == 'ELSE' and stack and stack[-1]['d'] == d: stack[-1]['else'] = p
        elif k == 'END' and stack and stack[-1]['d'] == d:
            c = stack.pop(); c['end'] = p; out.append(c)
    return out
tot = collections.Counter(); red = collections.Counter()
for path in sys.argv[1:]:
    sql = open(path, encoding='utf-8', errors='replace').read()
    depth = scan(sql); cs = cases(sql, depth)
    for m in RAISE.finditer(sql):
        g = [c for c in cs if any(t == m.start() for _, t in c['whens'])]
        if not g: continue
        g = g[0]
        idx = [i for i, (_, t) in enumerate(g['whens']) if t == m.start()][0]
        w0, t0 = g['whens'][idx]
        cond = sql[w0+5:t0].strip()
        earlier = [sql[w+5:t] for w, t in g['whens'][:idx]]
        kind = 'sqrt' if cond.endswith('< 0') else ('zero' if cond.endswith('= 0') else 'other')
        cols = set(COL.findall(cond))
        tot[kind] += 1
        if not cols: continue
        found = False
        for ctext in earlier:
            for col in cols:
                esc = re.escape(col)
                if kind == 'sqrt' and re.search(esc + r' (<=|<) 0\b', ctext): found = True
                if kind == 'zero' and re.search(esc + r' = 0\b', ctext): found = True
        for c in cs:
            if c is g or not (c['pos'] < g['pos'] and c['end'] > g['pos']): continue
            if c['else'] is None or c['else'] > g['pos']: continue  # guard must be in ELSE region
            for w, t in c['whens']:
                ctext = sql[w+5:t]
                for col in cols:
                    esc = re.escape(col)
                    if kind == 'sqrt' and re.search(esc + r' (<=|<) 0\b', ctext): found = True
                    if kind == 'zero' and re.search(esc + r' = 0\b', ctext): found = True
        if found: red[kind] += 1
print('guards', dict(tot), 'already excluded by an enclosing CASE branch', dict(red))
