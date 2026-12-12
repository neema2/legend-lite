import sys, re, collections
pat = re.compile(r"CASE WHEN (\"t\d+\"\.\"[^\"]+\" > 1) THEN CAST\(CHR\(31\) \|\| '(\d+:\d+)'")
pat2 = re.compile(r"CASE WHEN (.{0,160}?) THEN CAST\(CHR\(31\) \|\| '(\d+:\d+)'")
occ = collections.Counter(); uniq = collections.Counter(); stm = collections.Counter()
for p in sys.argv[1:]:
    s = open(p, encoding='utf-8', errors='replace').read()
    seen = set()
    for m in pat2.finditer(s):
        cond = m.group(1)
        cond = cond[cond.rfind('CASE WHEN ')+10:] if 'CASE WHEN ' in cond else cond
        key = m.group(2)
        occ[key] += 1
        if (key, cond) not in seen:
            seen.add((key, cond)); uniq[key] += 1
    for k in {k for k, _ in seen}: stm[k] += 1
for k in occ: print(k, 'occurrences', occ[k], 'distinct (statement, condition)', uniq[k], 'statements', stm[k])
