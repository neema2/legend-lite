import sys, re, collections
import os; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from unread import scan, proj_start
G = re.compile(r'CASE WHEN CAST\("t\d+"\."([^"]+)" AS DOUBLE\) < 0 THEN CAST\(CHR\(31\)')
c = collections.Counter()
for p in sys.argv[1:]:
    s = open(p, encoding='utf-8', errors='replace').read()
    depth = scan(s)
    for m in G.finditer(s):
        name = m.group(1)
        defs = [d for d in re.finditer(r' AS "' + re.escape(name) + '"', s) if depth[d.start()] >= 0]
        verdict = 'no def found'
        for d in defs:
            e = s[proj_start(s, depth, d.start()):d.start()].strip()
            if re.fullmatch(r'"t\d+"\."[^"]+"', e):
                continue  # pass-through
            thens = re.findall(r'THEN (\S+)', e); elses = re.findall(r'ELSE (\S+)', e)
            if e.startswith('CASE') and thens and all(re.fullmatch(r'\d+(\.\d+)?|NULL', t) for t in thens + elses):
                verdict = 'defined as a CASE of non-negative literals'
            else:
                verdict = 'other definition'
            break
        c[(name if not re.search(r'_\d+$', name) else re.sub(r'_\d+$', '_N', name), verdict)] += 1
for k, v in c.most_common(): print(v, k)
