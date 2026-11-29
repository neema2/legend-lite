#!/usr/bin/env python3
"""overlay.py <launcher under bazel-bin, e.g. core/guardrails> <edit tree> -> prints an overlay runfiles dir.
The launcher's runfiles tree with every WORKSPACE SOURCE file read from the edit tree instead of the build tree, and
the declared source lists (*.files) following the edit tree's added and deleted files. Generated files and jars stay
the build's. Run the launcher with JAVA_RUNFILES=<dir> TEST_SRCDIR=<dir>."""
import os,sys,subprocess,shutil
B='/home/user/legend-lite'; BB=os.path.realpath(B+'/bazel-bin')
L=sys.argv[1]; T=sys.argv[2].rstrip('/')
S='/tmp/claude-0/-home-user-legend-lite/37e604d0-f16d-5c80-a65e-84a7c2121e8e/scratchpad'
RF=B+'/bazel-bin/'+L+'.runfiles'
O=S+'/rf/'+L.replace('/','_')+'-'+os.path.basename(T)
shutil.rmtree(O,ignore_errors=True); os.makedirs(O)
base=subprocess.run(['git','-C',B,'rev-parse','HEAD'],capture_output=True,text=True).stdout.strip()
def git(*a): return [x for x in subprocess.run(['git','-C',T]+list(a),capture_output=True,text=True).stdout.split('\n') if x]
added=set(git('diff','--name-only','--diff-filter=A',base))|set(git('ls-files','-o','--exclude-standard'))
deleted=set(git('diff','--name-only','--diff-filter=D',base))
entries=[]
for line in open(RF+'/MANIFEST',encoding='utf-8'):
    line=line.rstrip('\n')
    if not line: continue
    rloc,_,target=line.partition(' ')
    if target.startswith(B+'/') and not target.startswith(BB):
        rel=target[len(B)+1:]
        if rel in deleted: continue
        if os.path.exists(T+'/'+rel): target=T+'/'+rel
    entries.append([rloc,target])
have={e[0] for e in entries}
# the declared source lists: a generated text file of runfiles paths, one a line
extra=[]
for e in entries:
    if e[0].endswith('.files') and e[1] and os.path.isfile(e[1]):
        lines=[x for x in open(e[1],encoding='utf-8').read().split('\n') if x]
        if not lines or not all(x.startswith('_main/') or '/' in x for x in lines): continue
        dirs={os.path.dirname(x[len('_main/'):]) for x in lines if x.startswith('_main/')}
        roots={d.split('/src/')[0]+'/src/'+d.split('/src/')[1].split('/')[0]+'/'+d.split('/src/')[1].split('/')[1] for d in dirs if '/src/' in d and len(d.split('/src/')[1].split('/'))>1}
        keep=[x for x in lines if not (x.startswith('_main/') and x[len('_main/'):] in deleted)]
        for a in sorted(added):
            if any(a.startswith(r+'/') for r in roots) and '_main/'+a not in keep:
                keep.append('_main/'+a)
                if '_main/'+a not in have: extra.append(['_main/'+a,T+'/'+a]); have.add('_main/'+a)
        new=O+'/.lists/'+e[0].replace('/','_'); os.makedirs(os.path.dirname(new),exist_ok=True)
        open(new,'w',encoding='utf-8').write('\n'.join(sorted(keep))+'\n'); e[1]=new
entries+=extra
with open(O+'/MANIFEST','w',encoding='utf-8') as m:
    for rloc,target in entries:
        m.write(rloc+(' '+target if target else '')+'\n')
        p=O+'/'+rloc; os.makedirs(os.path.dirname(p),exist_ok=True)
        if target: os.symlink(target,p)
        else: open(p,'w').close()
print(O)
