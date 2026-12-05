# rule 2: each test's seed rows as INLINE CSV on a leading read's runtime (one per database), lines "fqn TAB PURE:<stmt>"
import re,collections,sys,csv,io
W='/tmp/claude-0/s/698947322181/scratchpad/work'
seeds=[l.rstrip('\n').split('\t',1) for l in open('/home/user/legend-lite/docs/records/spike-private-seeds-2026-12-05/seeds.tsv')]
tab={}
for l in list(open(W+'/seedtables.tsv'))[1:]:
    p=l.rstrip('\n').split('\t')
    m=re.search(r'test mapping runtime db: (\S+?),',p[6]); db=m.group(1) if m else p[4]
    tab[(p[0],p[1].lower())]=(p[2] or 'default',p[3],db)
def vals(s):
    out=[];i=0;cur='';inq=False
    while i<len(s):
        ch=s[i]
        if inq:
            if ch=="'" and i+1<len(s) and s[i+1]=="'": cur+="'";i+=2;continue
            if ch=="'": inq=False
            else: cur+=ch
        elif ch=="'": inq=True; cur+='\x00'
        elif ch==',': out.append(cur.strip()); cur=''
        else: cur+=ch
        i+=1
    out.append(cur.strip()); return out
ins=re.compile(r'(?is)insert\s+into\s+(\S+)\s*\(([^)]*)\)\s*values\s*\((.*)\)\s*;?\s*$')
per=collections.OrderedDict()
for fqn,sql in seeds:
    m=ins.match(sql); assert m, sql
    t=m.group(1); cols=[c.strip() for c in m.group(2).split(',')]; vs=vals(m.group(3))
    sch,bare,db=tab[(fqn,t.lower())]
    per.setdefault(fqn,collections.OrderedDict()).setdefault(db,collections.OrderedDict()).setdefault((sch,bare),[]).append(dict(zip(cols,vs)))
def cell(v):
    if v.upper()=='NULL': return ''
    v=v.replace('\x00','')
    return '"'+v.replace('"','""')+'"' if (',' in v or '"' in v or v=='') else v
out=open(W+'/rule2.seeds','w'); n=0
for fqn,dbs in per.items():
    for db,tables in dbs.items():
        blocks=[]
        for (sch,bare),rows in tables.items():
            cols=list(collections.OrderedDict((c,1) for r in rows for c in r))
            blocks.append('\n'.join([sch,bare,','.join(cols)]+[','.join(cell(r.get(c,'NULL')) for c in cols) for r in rows]))
        csvtext='\n-----\n'.join(blocks)
        lit="'"+csvtext.replace('\\','\\\\').replace("'","\\'").replace('\n','\\n')+"'"
        sch,bare=next(iter(tables))
        acc=db+'.'+(sch+'.' if sch!='default' else '')+bare
        stmt=("#>{"+acc+"}#->meta::pure::functions::relation::limit(0)->meta::pure::mapping::from("
              "^meta::core::runtime::Runtime(connectionStores=^meta::core::runtime::ConnectionStore(element="+db+
              ", connection=^meta::external::store::relational::runtime::TestDatabaseConnection("
              "type=meta::relational::runtime::DatabaseType.H2, testDataSetupCsv="+lit+"))))")
        out.write(fqn+"\tPURE:let __seedRows"+str(n)+" = "+stmt+"\n"); n+=1
print(len(per),'tests',n,'statements')
