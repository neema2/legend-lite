import sys, collections
b=collections.defaultdict(set)
for p in sys.argv[1:]:
    for line in open(p, errors='replace'):
        i=line.find('[g1-probe]\t')
        if i<0: continue
        f=line[i:].rstrip('\n').split('\t')
        if len(f)<5: continue
        b[f[1]].add((f[2],f[3]))
kb={t for t,s in b.items() if any(x!='written' for x,_ in s)}
kn={t for t,s in b.items() if any(y!='written' for _,y in s)}
print(f"bodies {len(b)}; kept (any side) before {len(kb)} now {len(kn)}; moved wholly to the product's road {len(kb-kn)}; newly kept {len(kn-kb)}")
