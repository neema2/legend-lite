#!/usr/bin/env python3
"""sqlmid.py <base dump> <head dump> <set> <db> <index>...: where a query's two SQL texts differ (word-level diff)"""
import sys,csv,difflib,re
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
    print('=====',ix,qb[:160],'|',len(ta),'->',len(tb))
    wa=re.findall(r'\w+|\W',ta); wb=re.findall(r'\w+|\W',tb)
    sm=difflib.SequenceMatcher(None,wa,wb,autojunk=False)
    for tag,i1,i2,j1,j2 in sm.get_opcodes():
        if tag=='equal': continue
        ctx=''.join(wa[max(0,i1-12):i1])
        print('  @ ...%s' % ctx[-70:].replace('\n',' '))
        print('     - %s' % ''.join(wa[i1:i2])[:420].replace('\n',' '))
        print('     + %s' % ''.join(wb[j1:j2])[:420].replace('\n',' '))
