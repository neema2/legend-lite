import sys, re, glob, collections

def scan(sql):
    """depth per index; -1 for chars inside string literals or quoted identifiers"""
    n = len(sql); depth = [0]*n; d = 0; i = 0
    while i < n:
        c = sql[i]
        if c == "'":
            j = i + 1
            while j < n:
                if sql[j] == "'" and j + 1 < n and sql[j+1] == "'":
                    j += 2; continue
                if sql[j] == "'":
                    break
                j += 1
            for k in range(i, min(j+1, n)): depth[k] = -1
            i = j + 1; continue
        if c == '"':
            j = sql.index('"', i+1)
            for k in range(i, j+1): depth[k] = -2
            i = j + 1; continue
        if c == '(':
            depth[i] = d; d += 1
        elif c == ')':
            d -= 1; depth[i] = d
        else:
            depth[i] = d
        i += 1
    return depth

def proj_start(sql, depth, pos):
    """walk back from pos (start of ' AS "name"') to the projection start"""
    d0 = depth[pos]
    i = pos - 1
    while i >= 0:
        if depth[i] == d0:
            c = sql[i]
            if c == ',':
                return i + 1
            if sql[i-6:i+1].upper() == 'SELECT ' or sql[i-8:i+1] == 'DISTINCT ':
                return i + 1
        elif depth[i] >= 0 and depth[i] < d0:
            return i + 1
        i -= 1
    return 0

GEN = re.compile(r' AS "([A-Za-z_]+_\d+)"')

def classify(e):
    tags = []
    if 'DATEADD(' in e: tags.append('DATEADD')
    if 'CHR(31)' in e:
        tags.append('LG#raise' if 'LG#' in e else 'user-raise')
    if ' OVER (' in e: tags.append('window')
    if re.search(r'\b(MIN|MAX|SUM|COUNT|AVG|STDDEV_SAMP|VAR_SAMP|LISTAGG|ARRAY_AGG)\(', e) and ' OVER (' not in e: tags.append('aggregate?')
    if re.fullmatch(r'\s*-?\d+(\.\d+)?\s*', e) or re.fullmatch(r"\s*'[^']*'\s*", e): tags.append('literal')
    if 'CAST(' in e and not tags: tags.append('cast')
    if not tags: tags.append('other')
    return '+'.join(tags)

def main(paths, verbose=False):
    tot = collections.Counter(); files = collections.Counter(); ex = {}
    nfiles = 0
    for p in paths:
        sql = open(p, encoding='utf-8', errors='replace').read()
        nfiles += 1
        depth = scan(sql)
        for m in GEN.finditer(sql):
            name = m.group(1)
            if depth[m.start()] < 0: continue
            if sql.count('"' + name + '"') != 1: continue
            s = proj_start(sql, depth, m.start())
            e = sql[s:m.start()].strip()
            if e.startswith('"t') and re.fullmatch(r'"[^"]+"\."[^"]+"', e):
                k = 'plain-column'
            else:
                k = classify(e)
            tot[k] += 1; files[k] += len(e)
            ex.setdefault(k, (p.split('/')[-1], name, e[:220]))
    print('files', nfiles)
    for k, v in tot.most_common():
        print(f'{v:6d}  {k}  expr-bytes={files[k]}')
    if verbose:
        for k, (f, n, e) in ex.items():
            print('--', k, f, n, '::', e)

if __name__ == '__main__':
    v = sys.argv[1] == '-v'
    main(sys.argv[2:] if v else sys.argv[1:], v)
