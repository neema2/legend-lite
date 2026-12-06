import re,os,sys
E=sys.argv[1]; S='/tmp/claude-0/s/556149567185/scratchpad'
tests=open(f'{S}/list-spike5.txt').read().split()
files={}
for root,_,fs in os.walk(E):
    for f in fs:
        if f.endswith('.pure'):
            p=os.path.join(root,f)
            try: files[p]=open(p,errors='replace').read()
            except: pass
def body(fqn):
    parts=fqn.split('::'); name=parts[-1]; pkg='::'.join(parts[:-1])
    for p,t in files.items():
        for m in re.finditer(r'function\s+(?:<<[^>]*>>\s*)?(?:\{[^}]*\}\s*)?'+re.escape(pkg)+'::'+re.escape(name)+r'\s*\(',t):
            i=t.index('{',m.end()); d=0
            for j in range(i,len(t)):
                if t[j]=='{': d+=1
                elif t[j]=='}':
                    d-=1
                    if d==0: return p,t[m.start():j+1]
    return None,None
for fqn in tests:
    p,b=body(fqn)
    print('=====',fqn, (p or 'NOT FOUND').split('/src/main/resources/')[-1])
    if b:
        for l in b.splitlines():
            if re.search(r'sql|assert',l): print('   ',l.strip()[:260])
