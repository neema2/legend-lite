#!/usr/bin/env python3
"""sqlshow.py <base dump> <head dump> <set> <db> <index>...: a query's SQL on both, and where they first differ"""
import sys,csv
csv.field_size_limit(10**9)
def load(d):
    out={}
    with open(d+'/sql.tsv',encoding='utf-8') as f:
        r=csv.reader(f,delimiter='\t',quoting=csv.QUOTE_NONE); next(r)
        for row in r:
            if len(row)>=6: out[(row[0],row[2],row[1])]=(row[3],row[4],row[5])
    return out
a=load(sys.argv[1]); b=load(sys.argv[2])
for ix in sys.argv[5:]:
    k=(sys.argv[3],sys.argv[4],ix); qa,oa,ta=a[k]; qb,ob,tb=b[k]
    print('=====',ix,qb[:200]); print('--- base',len(ta)); print(ta[:int(1400)]); print('--- head',len(tb)); print(tb[:1400])
