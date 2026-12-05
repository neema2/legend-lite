import os,re,sys,collections,json
E=sys.argv[1]; corpus=set(l.split('\t')[0] for l in open(sys.argv[2]))
files=[]
for r,d,fs in os.walk(E):
    if '/target/' in r or '/.git' in r: continue
    for f in fs:
        if f.endswith('.pure'): files.append(os.path.join(r,f))
def strip_comments(s): return re.sub(r'//[^\n]*','',s)
tables=collections.defaultdict(list)  # table -> [(db,file,line,{col:type})]
classes=collections.defaultdict(list) # simple -> [(fqn,file,{prop:(type,line)})]
mappings=[] # (file, mappingfqn, classname, prop, table, col, line)
tests={} # fqn -> (file, body)
def lineno(s,i): return s.count('\n',0,i)+1
def match_paren(s,i):
    d=0
    for j in range(i,len(s)):
        if s[j]=='(':d+=1
        elif s[j]==')':
            d-=1
            if d==0: return j
    return len(s)
rawddl=collections.defaultdict(list)
for f in files:
    try: raw=open(f,encoding='utf-8',errors='replace').read()
    except: continue
    s=raw
    for m in re.finditer(r"(?i)create\s+table\s+(?:if\s+not\s+exists\s+)?(?:\w+\.)?(\w+)\s*\(",s):
        e=match_paren(s,m.end()-1); body=s[m.end():e]; cols={}
        for it in re.split(r',(?![^()]*\))',body):
            mm=re.match(r'\s*"?(\w+)"?\s+([A-Za-z]+)',it)
            if mm: cols[mm.group(1).lower()]=mm.group(2).upper()
        rawddl[m.group(1).lower()].append((f,lineno(s,m.start()),cols))
    # sections
    secs=re.split(r'(?m)^###(\w+)',s)
    # reconstruct offsets
    pos=0; cur='Pure'; parts=[]
    for m in re.finditer(r'(?m)^###(\w+)',s):
        parts.append((cur,pos,m.start())); cur=m.group(1); pos=m.end()
    parts.append((cur,pos,len(s)))
    for kind,a,b in parts:
        seg=s[a:b]
        if kind=='Relational':
            dbs=[(m.start(),m.group(1)) for m in re.finditer(r'Database\s+([\w:]+)',seg)]
            for m in re.finditer(r'\bTable\s+(\w+)\s*\(',seg):
                db=[n for p,n in dbs if p<m.start()]; db=db[-1] if db else '?'
                e=match_paren(seg,m.end()-1); body=seg[m.end():e]
                cols={}
                depth=0;cur_='';items=[]
                for ch in body:
                    if ch=='(':depth+=1
                    if ch==')':depth-=1
                    if ch==',' and depth==0: items.append(cur_);cur_=''
                    else: cur_+=ch
                items.append(cur_)
                for it in items:
                    it=strip_comments(it).strip()
                    mm=re.match(r'"?([\w ]+?)"?\s+([A-Za-z]+)',it)
                    if mm: cols[mm.group(1).lower()]=mm.group(2).upper()
                tables[m.group(1).lower()].append((db,f,lineno(s,a+m.start()),cols))
        elif kind=='Pure':
            for m in re.finditer(r'\bClass\s+(?:<<[^>]*>>\s*)?(?:\{[^}]*\}\s*)?([\w:]+)[^{]*\{',seg):
                fq=m.group(1); st=m.end(); e=seg.find('\n}',st); body=seg[st:e]
                props={}
                for pm in re.finditer(r'(?m)^\s*(?:<<[^>]*>>\s*)?(?:\{[^}]*\}\s*)?(\w+)\s*:\s*([\w:]+)\s*\[',body):
                    props[pm.group(1)]=(pm.group(2),lineno(s,a+st+pm.start()))
                classes[fq.split('::')[-1]].append((fq,f,props))
            for m in re.finditer(r'function\s+(<<[^>]*>>)\s*([\w:]+)\s*\(',seg):
                if 'Test' not in m.group(1): continue
                nxt=re.search(r'\nfunction\s',seg[m.end():]); e=m.end()+(nxt.start() if nxt else len(seg)-m.end())
                tests[m.group(2)]=(f,seg[m.end():e])
        elif kind=='Mapping':
            for mm in re.finditer(r'Mapping\s+([\w:]+)',seg):
                st=mm.end(); nm=re.search(r'\nMapping\s',seg[st:]); e=st+(nm.start() if nm else len(seg)-st)
                mb=seg[st:e]
                for cm in re.finditer(r'(?m)^\s*\*?([\w:]+)(?:\[[\w ]+\])?\s*(?:extends\s*\[\w+\]\s*)?:\s*Relational\s*\{',mb):
                    cst=cm.end(); # find matching brace
                    d=1;j=cst
                    while j<len(mb) and d>0:
                        if mb[j]=='{':d+=1
                        elif mb[j]=='}':d-=1
                        j+=1
                    cb=mb[cst:j]
                    for pm in re.finditer(r'(?m)^\s*(?:\+)?(\w+)(?:\s*\[[\w ]+\])?\s*:\s*(?:\w+\s*\[[^\]]*\]\s*)?(?:\[[\w:]+\]\s*)?(.+?),?\s*$',cb):
                        prop,rhs=pm.group(1),pm.group(2).strip().rstrip(',')
                        if prop in('~mainTable','~primaryKey','~filter'):continue
                        if 'EnumerationMapping' in rhs or rhs.startswith('[') and '(' in rhs: pass
                        if 'EnumerationMapping' in rhs: continue
                        r2=rhs.split('|')[-1].strip()
                        r2=re.sub(r'^\[[\w:]+\]\s*','',r2)
                        if '(' in r2 or '@' in r2: continue
                        tm=re.fullmatch(r'(?:\w+\.)?(\w+)\.("?[\w ]+"?)',r2)
                        if not tm: continue
                        mappings.append((f,mm.group(1),cm.group(1),prop,tm.group(1).lower(),tm.group(2).strip('"').lower(),lineno(s,a+st+cst+pm.start())))
STR={'VARCHAR','CHAR','TEXT','CLOB','NVARCHAR'}
INT={'INT','INTEGER','BIGINT','SMALLINT','TINYINT'}
FLT={'FLOAT','DOUBLE','REAL'}
DEC={'DECIMAL','NUMERIC'}
DATE={'DATE'}; TS={'TIMESTAMP','DATETIME'}; BOOL={'BIT','BOOLEAN'}
okmap={'String':STR,'Integer':INT,'Float':FLT|DEC,'Decimal':DEC,'Number':INT|FLT|DEC,'Boolean':BOOL|INT,'StrictDate':DATE,'DateTime':TS,'Date':DATE|TS}
out=[]
for (f,mfq,cl,prop,t,c,ln) in mappings:
    cs=classes.get(cl.split('::')[-1],[])
    if '::' in cl: cs=[x for x in cs if x[0]==cl]
    else:
        txt=open(f,errors='replace').read()
        imps=set(re.findall(r'import\s+([\w:]+)::\*',txt))
        loc=[x for x in cs if x[1]==f] 
        imp=[x for x in cs if '::'.join(x[0].split('::')[:-1]) in imps]
        cs=loc or imp
    cand=[x for x in cs if prop in x[2]]
    ptypes={x[2][prop] for x in cand}
    if len(ptypes)!=1: continue
    ptype,pline=list(ptypes)[0]
    if ptype not in okmap: continue
    tl=tables.get(t,[])
    # prefer same file
    tl2=[x for x in tl if x[0]==f] or [x for x in tl if x[1]==f] or tl
    ctypes={x[3].get(c) for x in tl2 if c in x[3]}
    if len(ctypes)!=1: continue
    ct=list(ctypes)[0]
    tdef=[x for x in tl2 if c in x[3]][0]
    rd=rawddl.get(t,[]); rd2=[x for x in rd if x[0]==f] or [x for x in rd if os.path.dirname(x[0])==os.path.dirname(f)]
    rts={x[2].get(c) for x in rd2 if c in x[2]}
    rt=('/'.join(sorted(rts))) if rts else None
    rloc=[x for x in rd2 if c in x[2]]
    rloc=(rloc[0][0].split('/resources/')[-1]+':'+str(rloc[0][1])) if rloc else None
    declbad = ct not in okmap[ptype]
    rawbad = rt is not None and any(r not in okmap[ptype] for r in rts)
    if not declbad and not rawbad: continue
    msimple=mfq.split('::')[-1]
    users=sorted(k for k,(tf,b) in tests.items() if k in corpus and re.search(r'\b'+re.escape(msimple)+r'\b',b) and re.search(r'\.'+re.escape(prop)+r'\b',b))
    out.append(dict(prop=f'{cand[0][0]}.{prop}',ptype=ptype,pfile=cand[0][1].split('core_relational/')[-1]+':'+str(pline),col=f'{t}.{c}',ctype=ct,tfile=tdef[1].split('/resources/')[-1]+':'+str(tdef[2]),mapping=mfq,decl_bad=declbad,raw=rt,raw_bad=rawbad,rawloc=rloc,mfile=f.split('/resources/')[-1]+':'+str(ln),tests=users))
json.dump(out,open(sys.argv[3],'w'),indent=1)
print(len(mappings),'mapped props;',len(out),'mismatches;',sum(1 for o in out if o['tests']),'with corpus tests')
