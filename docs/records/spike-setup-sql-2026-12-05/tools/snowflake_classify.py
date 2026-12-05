# Snowflake distinct replay: each failing raw statement put in a class by what made it fail (the capture tells which
# tables the product's DDL made and which raw CREATEs failed).
import sys,re,json,collections
cap,stm=sys.argv[1],sys.argv[2]
RES=set(json.load(open(sys.argv[3]))['Snowflake'])
def unesc(s):
    out=[];i=0
    while i<len(s):
        c=s[i]
        if c=='\\' and i+1<len(s):
            d=s[i+1]; out.append({'n':'\n','t':'\t'}.get(d,d)); i+=2
        else: out.append(c); i+=1
    return ''.join(out)
def tname(s):
    m=re.match(r'(?is)\s*(?:create\s+(?:temporary\s+)?table|insert\s+into|drop\s+table\s+(?:if\s+exists\s+)?)\s*("?[\w]+"?(?:\."?\w+"?)?)',s)
    return m.group(1).replace('"','').upper() if m else None
prod=set()
for l in open(cap,encoding='utf-8'):
    p=l.rstrip('\n').split('\t',3)
    if len(p)==4 and p[1]=='productDdl':
        s=unesc(p[3])
        if re.match(r'(?is)\s*create\s',s) and tname(s): prod.add(tname(s))
rows=[l.rstrip('\n').split('\t') for l in open(stm,encoding='utf-8')]
failed_creates=set()
for r in rows:
    s=unesc(r[1])
    if r[0].startswith('fail') and re.match(r'(?is)\s*create\s+table',s): failed_creates.add(tname(s))
cls=collections.Counter(); ex={}
for r in rows:
    if not r[0].startswith('fail'): continue
    s=unesc(r[1]); k=s.split()[0].lower(); t=tname(s)
    if k=='create':
        body=s[s.find('(')+1:]
        names=[m.group(1).lower() for m in re.finditer(r'(?:^|,)\s*([A-Za-z_]\w*)\s',body)]
        c='T2 a bare column name Snowflake reserves' if any(n in RES for n in names) else 'CREATE TABLE, other'
    elif k=='insert':
        if t in failed_creates: c='its table\'s CREATE failed (T2 cascade)'
        elif t in prod: c='T1 a table the product\'s DDL made (quoted, case kept), filled by a bare-name insert'
        elif '[ref failed too]' in r[0]: c='distinct-mode artefact (H2 failed too)'
        else: c='INSERT, other'
    else: c=k.upper()+', other'
    cls[c]+=1; ex.setdefault(c,s[:200])
for c,n in cls.most_common(): print(f"{n:5d}  {c}\n       e.g. {ex[c]}")
