#!/usr/bin/env python3
"""Counts the round-2 spikes' probe lines from the committed logs (measure only, 2026-12-06).

usage: count_spikes.py <logs dir> pairs|disagree|failures|hits|f1all|f1b|se
Each log is a test.log copied from bazel-testlogs (named lane path with '__'), or a corpus host.log.
A probe line is '[spike-TAG] detail<TAB>...<TAB>test'. Counts are of distinct (lane, test[, detail])."""
import collections, glob, os, re, sys

d, what = sys.argv[1], sys.argv[2]
logs = sorted(glob.glob(os.path.join(d, '*.log')))


def lane(path):
    return os.path.basename(path)[:-4]


def lines(tag):
    for p in logs:
        for m in re.finditer(r'\[spike-' + tag + r'\] ([^\n]*)', open(p, errors='replace').read()):
            yield lane(p), m.group(1).split('\t')


if what == 'pairs':
    c = collections.Counter()
    for ln, f in lines('pair'):
        c[(ln, f[0])] += 1
    for (ln, db), n in sorted(c.items()):
        print(f'{n}\t{db}\t{ln}')
elif what == 'disagree':
    seen = collections.Counter()
    for ln, f in lines('disagree'):
        seen[(f[0], f[1], f[2][:160])] += 1
    for (db, test, msg), n in sorted(seen.items()):
        print(f'{n}\t{db}\t{test}\t{msg}')
elif what == 'failures':
    for p in logs:
        t = open(p, errors='replace').read()
        for b in re.split(r'\n  JUnit Jupiter:', t)[1:]:
            if '=>' in b[:4000]:
                m = re.search(r'=> (.*)', b)
                print(f'{lane(p)}\t{b.split(chr(10), 1)[0].strip()[:140]}\t{m.group(1)[:220]}')
elif what in ('hits', 'f1all', 'f1b', 'se'):
    tags = {'hits': r'F\w+', 'f1all': 'F1all', 'f1b': 'F1b', 'se': r'SE\d+'}[what]
    c = collections.defaultdict(set)
    for p in logs:
        for m in re.finditer(r'\[spike-(' + tags + r')\] ([^\n]*)', open(p, errors='replace').read()):
            f = m.group(2).split('\t')
            c[(m.group(1), f[0][:100], lane(p))].add(f[-1])
    for (tag, detail, ln), tests in sorted(c.items()):
        print(f'{len(tests)}\t{tag}\t{detail}\t{ln}')
