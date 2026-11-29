#!/usr/bin/env python3
"""sqlcmp.py <base dump dir> <head dump dir> [db]: per (set, database) the SQL characters, and every query whose SQL
text differs, largest growth first."""
import sys,csv,collections
csv.field_size_limit(10**9)
def load(d):
    out={}
    with open(d+'/sql.tsv',encoding='utf-8') as f:
        r=csv.reader(f,delimiter='\t',quoting=csv.QUOTE_NONE); next(r)
        for row in r:
            if len(row)<6: continue
            out[(row[0],row[2],row[1])]=(row[3],row[4],row[5])
    return out
a=load(sys.argv[1]); b=load(sys.argv[2]); only=sys.argv[3] if len(sys.argv)>3 else None
tot=collections.Counter(); grew=[]; shrank=0; refused=[]
for k in b:
    if only and k[1]!=only: continue
    if k not in a: continue
    qa,oa,ta=a[k]; qb,ob,tb=b[k]
    la=len(ta) if oa=='SQL' else 0; lb=len(tb) if ob=='SQL' else 0
    tot[(k[0],k[1],'base')]+=la; tot[(k[0],k[1],'head')]+=lb
    if oa!=ob: refused.append((k,oa,ob,qb,ta[:150],tb[:150]))
    elif lb>la: grew.append((lb-la,k,la,lb,qb))
    elif lb<la: shrank+=1
print('outcome kinds seen:', collections.Counter(v[1] for v in b.values()).most_common(5))
for s in sorted(set((x[0],x[1]) for x in tot)):
    print('%-10s %-10s base %9d head %9d  %+d' % (s[0],s[1],tot[(s[0],s[1],'base')],tot[(s[0],s[1],'head')],tot[(s[0],s[1],'head')]-tot[(s[0],s[1],'base')]))
print('queries grown:',len(grew),' shrunk:',shrank,' outcome changed:',len(refused))
for g in sorted(grew,reverse=True)[:int(sys.argv[4]) if len(sys.argv)>4 else 40]:
    print('  %+6d %s %s #%s  %d -> %d | %s' % (g[0],g[1][0],g[1][1],g[1][2],g[2],g[3],g[4][:230].replace('\n',' ')))
for r in refused[:30]:
    print('  OUTCOME %s %s #%s: %s -> %s | %s | %s' % (r[0][0],r[0][1],r[0][2],r[1],r[2],r[3][:160].replace('\n',' '),r[5][:140]))
