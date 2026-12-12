import sys, re, collections
import os; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from unread import scan

KW = re.compile(r'\b(CASE|END|WHEN|THEN|ELSE)\b')

def keywords(sql, depth):
    out = []
    for m in KW.finditer(sql):
        if depth[m.start()] >= 0:
            out.append((m.start(), m.group(1), depth[m.start()]))
    return out

def enclosing_case(kws, idx_then):
    """kws index of a THEN; return (case_pos, else_pos, end_pos_after) of its CASE"""
    pos, kw, d = kws[idx_then]
    bal = 0; i = idx_then - 1
    while i >= 0:
        p, k, dd = kws[i]
        if dd == d:
            if k == 'END': bal += 1
            elif k == 'CASE':
                if bal == 0: break
                bal -= 1
        i -= 1
    case_pos = kws[i][0]
    # forward to matching END
    bal = 0; j = idx_then + 1; else_pos = None
    while j < len(kws):
        p, k, dd = kws[j]
        if dd == d:
            if k == 'CASE': bal += 1
            elif k == 'END':
                if bal == 0: break
                bal -= 1
            elif k == 'ELSE' and bal == 0: else_pos = p
        j += 1
    end_pos = kws[j][0] + 3
    return case_pos, else_pos, end_pos

RAISE = re.compile(r"THEN CAST\(CHR\(31\) \|\| ")

def analyse(paths):
    c = collections.Counter(); b = collections.Counter()
    total_bytes = 0
    for p in paths:
        sql = open(p, encoding='utf-8', errors='replace').read()
        total_bytes += len(sql)
        depth = scan(sql)
        kws = keywords(sql, depth)
        thenidx = {pos: i for i, (pos, k, d) in enumerate(kws) if k == 'THEN'}
        for m in RAISE.finditer(sql):
            if depth[m.start()] < 0: continue
            i = thenidx[m.start()]
            cs, el, en = enclosing_case(kws, i)
            guard = sql[cs:en]
            cond = sql[cs + len('CASE WHEN '):m.start()].strip()
            # the raise text: from CAST( to its closing paren
            rs = m.start() + 5
            dr = depth[rs]
            k = rs + 5
            while not (sql[k] == ')' and depth[k] == dr): k += 1
            raise_txt = sql[rs:k+1]
            value = sql[el + 5:en - 3].strip() if el else ''
            overhead = len(guard) - len(value)
            if 'LG#' in raise_txt:
                ty = re.search(r' AS ([A-Z_]+)\)$', raise_txt).group(1)
                if cond.endswith('< 0') and value.startswith('sqrt'):
                    kind = 'LG# sqrt<0'
                elif cond.endswith('= 0') and value.startswith('MOD'):
                    kind = 'LG# mod/rem by 0'
                elif cond.endswith('= 0'):
                    kind = 'LG# divide by 0'
                else:
                    kind = 'LG# other: ' + cond[-30:]
                const = '"' not in cond
                c[kind] += 1; b[kind] += overhead; b[kind + ' raise-text'] += len(raise_txt)
                if const:
                    c[kind + ' [divisor/operand has no column read]'] += 1
            else:
                msg = re.search(r"\(\'([^']{0,40})", raise_txt)
                kind = 'user ' + (msg.group(1) if msg else '?')
                c[kind] += 1; b[kind] += overhead; b[kind + ' raise-text'] += len(raise_txt)
        c['DATEADD('] += sql.count('DATEADD(')
        c['COUNT(*) OVER (PARTITION BY'] += sql.count('COUNT(*) OVER (PARTITION BY')
        c['sqrt( (any case)'] += len(re.findall(r'(?i)\bsqrt\(', sql))
        c['NULLIF('] += sql.count('NULLIF(')
    print('files', len(paths), 'bytes', total_bytes)
    for k in sorted(c):
        extra = f'  guard-overhead-bytes={b[k]}  raise-text-bytes={b[k + " raise-text"]}' if k in b else ''
        print(f'{c[k]:7d}  {k}{extra}')

analyse(sys.argv[1:])
