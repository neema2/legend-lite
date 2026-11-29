#!/usr/bin/env python3
"""sqlfn.py [tree]: SqlFnSortedTest's pinned writer lists (BOTH_WRITERS, BOTH_AGG) against the lowering sources: for each
pinned function, the lowering classes whose code names it (comments stripped) and the pin's lowering classes."""
import re,sys,glob,os
T=sys.argv[1] if len(sys.argv)>1 else '/home/user/ll-grid'
t=open(T+'/core/src/test/java/com/legend/SqlFnSortedTest.java').read()
def pins(name):
    a=t.index('static final Map<String, Set<String>> %s = Map.ofEntries(' % name)
    b=re.search(r'\n    (?:/\*\*|@Test|static|private)', t[a+20:]).start()+a+20
    out={}
    for m in re.finditer(r'Map\.entry\("(\w+)", Set\.of\((.*?)\)\)', t[a:b], re.S):
        out[m.group(1)]=set(re.findall(r'"com\.legend\.lowering\.(\w+)"', m.group(2)))
    return out
src={}
for f in glob.glob(T+'/core/src/main/java/com/legend/lowering/*.java'):
    s=open(f).read(); s=re.sub(r'(?s)/\*.*?\*/','',s); s=re.sub(r'//.*','',s)
    src[os.path.basename(f)[:-5]]=s
bad=0
for name,pat in (('BOTH_WRITERS', r'SqlFn\.%s\b'),('BOTH_AGG', r'(?:SqlAgg\.)?Fn\.%s\b')):
    for fn,pinned in sorted(pins(name).items()):
        have={c for c,s in src.items() if re.search(pat % fn, s)}
        if have!=pinned:
            bad+=1; print(name, fn, ' +'+' +'.join(sorted(have-pinned)) if have-pinned else '', ' -'+' -'.join(sorted(pinned-have)) if pinned-have else '')
print('lowering classes differing from the pins:', bad)
