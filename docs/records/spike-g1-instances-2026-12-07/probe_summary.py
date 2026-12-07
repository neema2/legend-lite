import sys, collections
# usage: probe_summary.py <log>... ; prints per-body movement counts
bodies = collections.defaultdict(set)
for path in sys.argv[1:]:
    for line in open(path, errors='replace'):
        i = line.find('[g1-probe]\t')
        if i < 0: continue
        parts = line[i:].rstrip('\n').split('\t')
        if len(parts) < 5: continue
        _, test, before, now, typ = parts[:5]
        bodies[test].add((before, now, typ))
inst = ('instances', 'identity (instances)')
moved = {t for t, s in bodies.items() if any(b in inst and n == 'written' for b, n, _ in s)}
moved_all = {t for t in moved if not any(n != 'written' for b, n, _ in bodies[t])}
had_inst = {t for t, s in bodies.items() if any(b in inst for b, n, _ in s)}
had_inst_id = {t for t, s in bodies.items() if any(b == 'identity (instances)' for b, n, _ in s)}
still = collections.Counter()
for t, s in bodies.items():
    for b, n, _ in s:
        if b in inst and n != 'written':
            still[n] += 1
stillb = collections.defaultdict(set)
for t, s in bodies.items():
    for b, n, _ in s:
        if b in inst and n != 'written':
            stillb[n].add(t)
print('bodies with a side', len(bodies))
print('bodies with an instance side (before)', len(had_inst), 'of them identity', len(had_inst_id))
print('bodies with an instance side now written', len(moved), '; every side of the body written now', len(moved_all))
print('instance-side bodies still kept, by new cause:', {k: len(v) for k, v in stillb.items()})
with open(sys.argv[1] + '.moved.txt', 'w') as f:
    for t in sorted(moved): f.write(t + '\n')
with open(sys.argv[1] + '.kept.tsv', 'w') as f:
    for k, v in sorted(stillb.items()):
        for t in sorted(v): f.write(k + '\t' + t + '\n')
