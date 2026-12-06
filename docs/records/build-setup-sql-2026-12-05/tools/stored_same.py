# Every table a test touched that is not stored as H2 stores it, by table and verdict, with the first sample: the
# setup replay's tables.tsv (test, table, verdict).
import sys,collections
rows=[l.rstrip('\n').split('\t',2) for l in open(sys.argv[1],encoding='utf-8')]
by=collections.OrderedDict(); n=collections.Counter()
for t,table,v in rows:
    if v in ('equal','gone on both'): continue
    kind=v.split(':',1)[0]
    k=(table,kind)
    n[k]+=1
    by.setdefault(k,v[:300])
tables=collections.Counter(k[1] for k in n)
print('tables (distinct) not stored the same, by verdict:',dict(tables))
for k,c in sorted(n.items(),key=lambda x:-x[1])[:int(sys.argv[2]) if len(sys.argv)>2 else 40]:
    print(f"{c:5d}  {k[0]}  {by[k]}")
