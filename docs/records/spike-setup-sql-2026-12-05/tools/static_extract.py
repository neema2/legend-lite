import re,sys,os,collections
root=sys.argv[1]
pat=re.compile(r"executeInDb\(\s*'((?:[^'\\]|\\.)*)'\s*(\+)?")
total=0; concat=0; stmts=collections.Counter(); files=collections.Counter()
for dp,_,fs in os.walk(root):
  for f in fs:
    if not f.endswith('.pure'): continue
    t=open(os.path.join(dp,f),encoding='utf-8',errors='replace').read()
    for m in pat.finditer(t):
      total+=1
      if m.group(2): concat+=1; continue
      s=m.group(1).replace("\\'","'")
      for st in [x.strip() for x in s.split(';') if x.strip()]:
        stmts[st]+=1
      files[f]+=1
print('executeInDb literal calls',total,'concatenated',concat,'distinct stmts',len(stmts),'stmt occurrences',sum(stmts.values()))
kinds=collections.Counter()
for s in stmts:
  w=' '.join(s.split()[:2]).lower()
  kinds[w]+=1
for k,v in kinds.most_common(40): print(v,k)
print(files.most_common(15))
