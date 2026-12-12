import sys, re, collections
import os; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from unread import scan, proj_start
A = re.compile(r' AS "([^"]+)"')
c = collections.Counter()
for p in sys.argv[1:]:
    s = open(p, encoding='utf-8', errors='replace').read(); depth = scan(s)
    for m in A.finditer(s):
        if depth[m.start()] < 0 or re.fullmatch(r"t\d+|__let\d+", m.group(1)): continue
        st = proj_start(s, depth, m.start())
        pre = s[max(0, st-8):st]
        e = s[st:m.start()]
        # a projection: preceded by SELECT or a comma at its depth; skip CAST(... AS "x") (never quoted) and table aliases
        if not (pre.rstrip().endswith(',') or pre.rstrip().endswith('SELECT') or pre.rstrip().endswith('DISTINCT')): continue
        c['projections'] += 1
        if 'CHR(31)' in e: c['holding a raise'] += 1
        if 'LG#' in e: c['holding an LG# guard'] += 1
        if "CHR(31) || '" in e: c['holding a TS check (fail)'] += 1
        if 'DATEADD(' in e: c['holding DATEADD'] += 1
        if 'DATEADD(' in e and 'CHR(31)' not in e: c['holding DATEADD and no raise'] += 1
print(dict(c))
