import re,collections,sys
W='/tmp/claude-0/s/698947322181/scratchpad/work'
FAM={'Integer':'exact','Decimal':'exact','Float':'float','Number':'number','StrictDate':'date','Date':'anydate','DateTime':'datetime','String':'string','Boolean':'bool'}
def rows(s):
    out=[]
    for r in re.split(r', (?=(?:bool|exact|float|date|datetime|string|<null>)[:|]?)', s):
        out.append(r.split('|'))
    return out
def split(c):
    if c=='<null>': return (None,None)
    m=re.match(r'(bool|exact|float|date|datetime|string):(.*)',c,re.S)
    return (m.group(1),m.group(2)) if m else ('?',c)
cnt=collections.Counter(); out=open(W+'/t1classified.tsv','w')
for l in open(W+'/t1movers.tsv'):
    n,m=l.rstrip('\n').split('\t',1)
    g=re.search(r'golden-only \[(.*?)\], ours-only \[(.*?)\](?: \[honest-t1|$)',m)
    types=re.search(r'ourTypes=\[(.*?)\]',m)
    decl=[t.strip().split('::')[-1] for t in types.group(1).split(',')] if types else None
    if not g:
        cls=('UNSURE','no golden-only/ours-only pair (page or other path)'); 
    else:
        G=rows(g.group(1)); O=rows(g.group(2))
        diffs=set(); valdiff=False
        if len(G)!=len(O): valdiff=True
        for a,b in zip(sorted(G,key=lambda r:[split(c)[1] or '' for c in r]),sorted(O,key=lambda r:[split(c)[1] or '' for c in r])):
            if len(a)!=len(b): valdiff=True; continue
            for i,(x,y) in enumerate(zip(a,b)):
                fx,vx=split(x); fy,vy=split(y)
                if vx!=vy: valdiff=True
                elif fx!=fy:
                    d=FAM.get(decl[i],decl[i]) if decl and i<len(decl) else '?'
                    diffs.add((i,fx,fy,decl[i] if decl and i<len(decl) else '?',d))
        if valdiff and not diffs: cls=('UNSURE','values differ, not only types (a value divergence the loose norm hid?)')
        elif not diffs: cls=('UNSURE','no per-column family difference found')
        else:
            oursRight=all(d[4] in (d[2],'number') or (d[4]=='anydate' and d[2] in('date','datetime')) for d in diffs)
            oursWrong=any(d[4] not in ('?','number','anydate') and d[4]!=d[2] for d in diffs)
            kinds=';'.join(f'col{d[0]} golden={d[1]} ours={d[2]} declared={d[3]}' for d in sorted(diffs))
            if oursWrong: cls=('PRODUCT DEFECT?','our value family disagrees with our declared Pure type: '+kinds)
            elif all(d[4]=='?' for d in diffs): cls=('UNSURE','no declared types printed: '+kinds)
            elif oursRight and all(d[4]!='number' for d in diffs): cls=('HARNESS ARTIFACT','H2 JDBC class != Pure type; ours matches declared: '+kinds)
            else: cls=('UNSURE','declared Number/Date (a type only the column gives): '+kinds)
    cnt[cls[0]]+=1
    out.write('\t'.join(['corpus_duckdb','T1',n,cls[0],cls[1][:400]])+'\n')
print(cnt)
