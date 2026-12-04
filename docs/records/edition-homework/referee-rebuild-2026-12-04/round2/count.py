#!/usr/bin/env python3
"""Round 2's counts, from a lane's extracted [referee-spike] lines (spike-<lane>.txt beside this script).

usage: python3 -I count.py spike-duckdb.txt [spike-h2.txt ...]

Each judged assert prints one `outcome2` line (sequence, assert, the door's features, the referee's verdict); each golden
the referee compared on its flat path prints one `new2` line with the same sequence (the product's read of the golden
on legend-engine's H2 2.1.214, and each verdict form); a plan's replay prints `new2 ... UNMEASURED`. Joined by sequence.
"""
import sys, collections

def load(path):
    outcome, new = {}, collections.defaultdict(list)
    for line in open(path, encoding='utf-8', errors='replace'):
        line = line.rstrip('\n')
        i = line.find('[referee-spike] ')
        if i < 0:
            continue
        f = line[i + len('[referee-spike] '):].split('\t')
        if f[0] == 'outcome2':
            # outcome2, test, seq, name, features, OUTCOME
            outcome[f[2]] = dict(test=f[1], name=f[3], features=set(f[4].split(',')), outcome=f[5].split(' ')[0].split(':')[0])
        elif f[0] == 'new2':
            if f[-1].startswith('UNMEASURED'):
                new[f[2]].append(dict(unmeasured=True))
                continue
            # new2, test, seq, name, features, old, READ|REFUSED|SETUP, extras, names, decoded, lite, eng, engU, engS, engND, engC, engPC, label
            r = dict(unmeasured=False, old=f[5], read=f[6] if len(f) > 6 else '')
            if len(f) > 16:
                r.update(extras=f[7], names=f[8], decoded=f[9],
                         **{k.split('=', 1)[0]: k.split('=', 1)[1] for k in f[10:17]}, label=f[17] if len(f) > 17 else '')
            elif len(f) > 7:
                r.update(extras=f[7])
            new[f[2]].append(r)
    return outcome, new

def kind(o, news):
    """Which path the referee judged it on."""
    if news and all(n['unmeasured'] for n in news):
        return 'plan-replay'
    if news:
        return 'flat'
    return 'graph-or-none'

def main(paths):
    for p in paths:
        outcome, new = load(p)
        print(f'== {p}: judged asserts {len(outcome)}')
        print('  referee verdicts:', dict(collections.Counter(o['outcome'] for o in outcome.values()).most_common()))
        matches = {s: o for s, o in outcome.items() if o['outcome'] == 'MATCH'}
        paths_ = collections.Counter(kind(o, new.get(s)) for s, o in matches.items())
        print('  matches by path:', dict(paths_))
        # the honest number: every match, each declined BY NAME in this order, the rest judged by the form that plans
        steps = collections.OrderedDict()
        left = dict(matches)
        def decline(label, pred):
            hit = [s for s, o in left.items() if pred(s, o)]
            steps[label] = len(hit)
            for s in hit:
                del left[s]
        F = lambda name: (lambda s, o: name in o['features'])
        decline('computed golden (no literal to read)', F('golden-computed'))
        decline('a plan text (holes, bindings, a single-SQL or multi-node replay)',
                lambda s, o: o['features'] & {'plan-replay', 'plan-single-sql', 'plan-text-holes', 'plan-bindings',
                                              'golden-has-holes'})
        decline('a paged chain', F('paged-population'))
        decline('the referee\'s in-list temp tables', lambda s, o: o['features'] & {'numbered-inlist-temp', 'inlist-seed'}
                or any(n.get('extras') == 'needs-extras' for n in new.get(s, [])))
        decline('a graph fetch (not measured)', lambda s, o: kind(o, new.get(s)) == 'graph-or-none')
        decline('an enum decode changed a cell', lambda s, o: any(n.get('decoded') == 'decoded' for n in new.get(s, [])))
        decline('the product refused to read the golden', lambda s, o: any(n.get('read', '').startswith(('REFUSED', 'SETUP'))
                                                                       for n in new.get(s, [])))
        for k, v in steps.items():
            print(f'  declined, {k}: {v}')
        print(f'  measured by the form that plans: {len(left)}')
        def form(n, cast):
            if cast == 'product':
                return n.get('engProductCast')
            if cast:
                return n.get('engCast')
            return n.get('engSorted') if n.get('engSorted') not in (None, 'n/a') else n.get('engUnordered')
        for cast in (False, 'product', True):
            ok = [s for s in left if new.get(s) and all(form(n, cast) == 'MATCH' for n in new[s])]
            what = {False: 'strict, corpus equality, the form that plans', 'product': 'the product\'s own cast, unordered',
                    True: 'the Java stand-in for the cast, unordered'}[cast]
            print(f'  ... still MATCH ({what}): {len(ok)} = {100*len(ok)/max(1,len(matches)):.1f}% of all {len(matches)} matches')
        lab = collections.Counter()
        for s in left:
            for n in new.get(s, []):
                if form(n, False) != 'MATCH':
                    l = n.get('label', '')
                    lab[l[:90]] += 1
        print('  why the rest diverge (strict, first diverging column):')
        for l, c in lab.most_common(25):
            print(f'    {c:4d}  {l}')
        # every form, over every flat-judged match measured (for the comparison with round 1)
        for key in ('liteAsNow', 'engAsNow', 'engUnordered', 'engSorted', 'engNoDecode', 'engCast', 'engProductCast'):
            c = collections.Counter(n.get(key) for s in matches for n in new.get(s, []) if not n['unmeasured'] and key in n)
            print(f'  every flat match, {key}: {dict(c)}')

if __name__ == '__main__':
    main(sys.argv[1:])
