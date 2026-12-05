import sys, re, collections
cap = sys.argv[1]
def unesc(s):
    out=[];i=0
    while i<len(s):
        c=s[i]
        if c=='\\' and i+1<len(s):
            d=s[i+1]; out.append({'n':'\n','r':'\r','t':'\t'}.get(d,d)); i+=2
        else: out.append(c); i+=1
    return ''.join(out)
rows=[]
for line in open(cap,encoding='utf-8'):
    p=line.rstrip('\n').split('\t',3)
    if len(p)<4: continue
    rows.append((p[0],p[1],p[2],unesc(p[3])))
raw=[r for r in rows if not r[1].startswith('product')]
prod=[r for r in rows if r[1].startswith('product')]
print("captured lines", len(rows), "raw", len(raw), "product (DDL/rows written by the product)", len(prod))
print("tests with any setup line", len({r[0] for r in rows}), "tests with a raw line", len({r[0] for r in raw}))
print("raw by site", collections.Counter(r[1] for r in raw))
print("raw by declared database", collections.Counter(r[2] for r in raw))
distinct=collections.Counter(r[3] for r in raw)
print("raw distinct", len(distinct), "total", sum(distinct.values()))
def kind(s):
    t=s.strip().split()
    w=' '.join(t[:2]).lower() if t else ''
    w=re.sub(r'\(.*','',w)
    return w
kd=collections.Counter(); kt=collections.Counter()
for s,n in distinct.items():
    kd[kind(s)]+=1; kt[kind(s)]+=n
print("\nkind\tdistinct\ttotal")
for k,v in kd.most_common(): print(f"{k}\t{v}\t{kt[k]}")
# H2 features
import json
RES=json.load(open("/tmp/claude-0/s/532843817493/scratchpad/tools/reserved.json"))
KW=set().union(*[set(v) for k,v in RES.items() if k!="H2"])
_OLD=set("""all alter and any array as asc between both by case cast check class column constraint create cross current_date current_time current_timestamp current_user default delete desc distinct do double drop else end enum except exists false fetch for foreign from full grant group having if ilike in inner insert intersect interval into is join key lateral leading left like limit localtime localtimestamp minus natural not null of offset on only or order outer primary qualify regexp revoke right row rownum rows select session_user set some start sysdate table then to top trailing true union unique unknown update user using values when where window with abstract boolean byte char catch const continue final finally float goto implements import instanceof int interface long native new package private protected public return short static super switch synchronized this throw throws transient try void volatile while date time timestamp type level value name position comment""".split())
feat=collections.Counter(); featTot=collections.Counter()
ident=re.compile(r'"[^"]*"|\b[A-Za-z_][A-Za-z0-9_]*\b')
for s,n in distinct.items():
    f=set(); low=s.lower()
    k=kind(s)
    if re.search(r'current_timestamp\s*\(\s*\)',low): f.add('CURRENT_TIMESTAMP()')
    if re.search(r'\bh2version\s*\(',low): f.add('H2VERSION()')
    if k=='create table':
        body=s[s.find('(')+1:]
        if re.search(r'\bfloat\b',body,re.I): f.add('type FLOAT (H2: a double)')
        if re.search(r'\bbit\b',body,re.I): f.add('type BIT')
        if re.search(r'\bclob\b',body,re.I): f.add('type CLOB')
        if re.search(r'timestamp\s*\(\s*[789]\s*\)',body,re.I): f.add('type TIMESTAMP(7-9)')
        if re.search(r'\btinyint\b',body,re.I): f.add('type TINYINT')
        if re.search(r'\bdouble\b',body,re.I): f.add('type DOUBLE')
        if re.search(r'\b(decimal|numeric)\b',body,re.I): f.add('type DECIMAL/NUMERIC')
        if re.search(r'primary\s+key',body,re.I): f.add('PRIMARY KEY')
        if re.search(r'\bnot\s+null\b',body,re.I): f.add('NOT NULL')
        # unquoted column names that are keywords
        parts=re.split(r',(?![^(]*\))',body)
        for p in parts:
            m=re.match(r'\s*([A-Za-z_][A-Za-z0-9_]*)\s',p)
            if m and m.group(1).lower() in KW and m.group(1).lower() not in ('primary','constraint','foreign','unique','check'):
                f.add('bare keyword column name'); break
    if k in ('insert into',):
        m=re.match(r'(?is)\s*insert\s+into\s+[^(]*\(([^)]*)\)',s)
        if m and any(c.strip().lower() in KW for c in m.group(1).split(',')): f.add('bare keyword column name')
        if re.search(r'\)\s*,\s*\(',s): f.add('multi-row VALUES')
        if re.search(r"(?i)\b(parsedatetime|to_date|to_timestamp|dateadd|now|concat|cast)\s*\(",s): f.add('function in VALUES')
        if re.search(r"(?i)values\s*\(.*\b(date|timestamp)\s*'",s): f.add('typed DATE/TIMESTAMP literal')
        if re.search(r"(?i)\binsert\s+into\s+\S+\s+select\b",s): f.add('INSERT ... SELECT')
    if '"' in s: f.add('a quoted name')
    if re.search(r'(?i)^\s*(create|drop)\s+table\s+(if\s+(not\s+)?exists\s+)?"?\w+"?\.',s) or re.search(r'(?i)^\s*insert\s+into\s+"?\w+"?\.',s): f.add('schema-qualified table')
    if re.search(r'(?i)drop\s+schema\s+\w+\s+if\s+exists',s): f.add('DROP SCHEMA x IF EXISTS (H2 word order)')
    if re.search(r'(?i)create\s+schema\s+(?!if\b)',s): f.add('CREATE SCHEMA without IF NOT EXISTS')
    if re.search(r'(?i)count\(\s*\*\s*\)',s): f.add('count(*)')
    for x in f: feat[x]+=1; featTot[x]+=n
print("\nH2-specific or notable feature\tdistinct\ttotal")
for k,v in feat.most_common(): print(f"{k}\t{v}\t{featTot[k]}")
# mixed quoting: a table created quoted, referenced bare (and vice versa)
created_q=set(); created_b=set()
for r in rows:
    m=re.match(r'(?is)\s*create\s+table\s+(?:if\s+not\s+exists\s+)?("?)([\w.]+)"?',r[3])
    if m: (created_q if m.group(1) else created_b).add(m.group(2))
ins_bare=collections.Counter()
for s,n in distinct.items():
    m=re.match(r'(?is)\s*insert\s+into\s+("?)([\w]+)"?\s*\(',s)
    if m and not m.group(1) and m.group(2) in created_q and m.group(2).upper()!=m.group(2): ins_bare[m.group(2)]+=n
print("\nmixed quoting: tables created quoted (mixed case) and filled by a bare-name raw insert:", len(ins_bare), "tables,", sum(ins_bare.values()), "inserts; e.g.", list(ins_bare)[:8])
others=[s for s in distinct if kind(s) not in ('insert into','create table','drop table','create schema','drop schema')]
# per database: distinct raw statements naming a bare column a database reserves
for db,words in RES.items():
    ws=set(words); c=0; t=0
    for s_,n in distinct.items():
        k_=kind(s_)
        names=[]
        if k_=='create table':
            body=s_[s_.find('(')+1:]
            for p_ in re.split(r',(?![^(]*\))',body):
                m_=re.match(r'\s*([A-Za-z_][A-Za-z0-9_]*)\s',p_)
                if m_: names.append(m_.group(1))
        elif k_=='insert into':
            m_=re.match(r'(?is)\s*insert\s+into\s+[^(]*\(([^)]*)\)',s_)
            if m_: names=[x.strip() for x in m_.group(1).split(',') if not x.strip().startswith('"')]
        if any(x.lower() in ws for x in names if x.lower() not in ('primary','constraint','foreign','unique','check')): c+=1; t+=n
    print(f"bare column names reserved on {db}: {c} distinct, {t} total")
print("\nother statements (distinct):")
for s in others[:60]: print("  ", s[:220].replace('\n',' '))
