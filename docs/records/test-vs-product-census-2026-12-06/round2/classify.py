import sys,re,collections
log=open(sys.argv[1],errors='replace').read()
# split JUnit console tree blocks
blocks=re.split(r'\n  JUnit Jupiter:', log)
res={}
for b in blocks[1:]:
    head=b.split('\n',1)[0]
    if '=>' not in b: continue
    name=head.strip()
    txt=b[:6000]
    if "door allows [HOST]" in txt or "AppealRun) opened on a test plan the DATABAS" in txt or "compat.AppealRun" in txt: c="compat door refuses BOTH (tenet 5)"
    elif "took a print off" in txt or "under TypedPrinted" in txt: c="compat print side, host-only by the print rule"
    elif "session per judge" in txt: c="harness: a given session cannot hold two isolated judges"
    elif "judges disagree" in txt: c="JUDGES DISAGREE"
    else: c="OTHER: "+re.search(r'=> (.*)',txt).group(1)[:200]
    res[name]=c
cnt=collections.Counter(res.values())
for k,v in cnt.most_common(): print(v,k)
