#!/usr/bin/env python3
"""pins.py [tree]: the two source ratchets measured as their tests measure them, against their pins.
JavaEvalLedgerTest.EVICT_SIZE (stripped code lines of each listed file, may not exceed its pin) and
CarrierPurityRatchetTest (matches of each pattern across lowering/resolver/plan sources)."""
import re,sys,glob,os
T=sys.argv[1] if len(sys.argv)>1 else '/home/user/ll-grid'
j=open(T+'/core/src/test/java/com/legend/JavaEvalLedgerTest.java').read()
a=j.index('EVICT_SIZE = Map.ofEntries'); b=re.search(r'\n    (?:private|static|@|/\*\*)', j[a+10:]); seg=j[a:a+10+b.start()]
for m in re.finditer(r'Map\.entry\("(core/src/main/java/[^"]+)", (\d[\d_]*)\)', seg):
    f,pin=m.group(1),int(m.group(2).replace('_',''))
    if not os.path.exists(T+'/'+f): print("GONE  ",f); continue
    s=open(T+'/'+f).read(); s=re.sub(r'(?s)/\*.*?\*/','',s); s=re.sub(r'//.*','',s)
    n=sum(1 for l in s.split('\n') if l.strip())
    if n!=pin: print(("OVER  " if n>pin else "under ")+f.split('com/legend/')[1], pin,'->',n)
c=open(T+'/core/src/test/java/com/legend/CarrierPurityRatchetTest.java').read()
files=[f for f in glob.glob(T+'/core/src/main/java/com/legend/**/*.java',recursive=True)
       if any(('/'+d+'/') in f.split('com/legend')[1] for d in ('lowering','resolver','plan')) and '/sql/dialect/' not in f]
texts=[open(f).read() for f in files]
for m in re.finditer(r'^\s+"((?:[^"\\]|\\.)+)", (\d+),\s*$', c, re.M):
    pat=m.group(1).encode().decode('unicode_escape'); pin=int(m.group(2))
    try: n=sum(len(re.findall(pat,t)) for t in texts)
    except re.error as e: print("regex?",pat,e); continue
    if n!=pin: print(("OVER  " if n>pin else "under ")+"carrier "+pat, pin,'->',n)
print("measured", len(files), "pre-dialect sources")
