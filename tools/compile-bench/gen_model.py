#!/usr/bin/env python3
"""Writes model-2401: 2,000 classes and 400 functions full of the constructs that make a Pure parser and compiler
work hard, with the profile and three enumerations they use (tools/compile-bench/README.md).

  gen_model.py OUT.pure [--flavor common|pure] [--drop c7,f11,...]

Every class and every function is one of 20 shapes, by its index modulo 20. `common` (the default) is the model
legend-pure, legend-engine and legend-lite all compile; `pure` adds what only legend-pure accepts whole: generic
classes and functions, function types in signatures and properties, and the copy form `^$x(...)`. `--drop` leaves
shapes out (`c<n>` a class shape, `f<n>` a function shape). The same arguments always write the same bytes.
"""
import argparse

N_CLASSES = 2000
N_FUNCTIONS = 400
ROOT = 'stress::m2401'
PROFILE = f'{ROOT}::meta::Tags'
COLOR = f'{ROOT}::enums::Color'
SHADE = f'{ROOT}::enums::Shade'
WEIRD = f'{ROOT}::enums::Weird'
OVER = f'{ROOT}::overloads::over'

_cli = argparse.ArgumentParser(description=__doc__.splitlines()[0])
_cli.add_argument('out')
_cli.add_argument('--flavor', choices=['common', 'pure'], default='common')
_cli.add_argument('--drop', default='', help='shapes to leave out, comma-separated: c0..c19, f0..f19')
ARGS = _cli.parse_args()
PURE = ARGS.flavor == 'pure'
DROP = set(filter(None, ARGS.drop.split(',')))


# ---------------------------------------------------------------------------------------------------------------
# classes
# ---------------------------------------------------------------------------------------------------------------

def cpkg(i):
    base = f'{ROOT}::domain{i // 50:02d}'
    if i % 7 == 0:
        return base + f'::deep::nested::lvl{i % 3}'
    return base


NAMES = ['Entity', 'Derived', 'Mixed', 'Box', 'KV', 'Bag', 'Constrained', 'Qualified', 'Linked', 'Enumy',
         'FnProp', 'GenericUser', 'Quoted', 'Temporal', 'Chain', 'QualOnly', 'Empty', 'Wide', 'Doc', 'Overloaded']


def kind(i):
    return i % 20


def cname(i):
    return f'{NAMES[kind(i)]}{i}'


def cfqn(i):
    return f'{cpkg(i)}::{cname(i)}'


GENERIC_KINDS = {3, 4, 5} if PURE else set()


def concrete(j):
    """The nearest class at or after j (wrapping) that takes no type arguments and is not temporal."""
    j %= N_CLASSES
    while kind(j) in GENERIC_KINDS or kind(j) == 13:
        j = (j + 1) % N_CLASSES
    return j


def entity_of(i):
    """The Entity of i's block of 20."""
    return (i // 20) * 20


PRIMS = [('String', "'s{n}'"), ('Integer', '{n}'), ('Float', '{n}.5'), ('Decimal', '{n}.25D'),
         ('Boolean', 'true'), ('StrictDate', '%2024-02-{d:02d}'), ('DateTime', '%2024-03-01T10:{d:02d}:00'),
         ('Date', '%2023-12-{d:02d}'), ('Number', '{n}')]
MULTS = ['1', '0..1', '*', '1..*', '1', '0..1', '2..5', '*']


def class_header(i, extends='', type_params='', stereo='', constraints=''):
    head = f'Class {stereo}{cfqn(i)}{type_params}'
    if extends:
        head += f' extends {extends}'
    if constraints:
        head += '\n' + constraints
    return head


def _apply_to():
    """A qualified property taking a function: as a parameter of function type (pure), else a lambda in the body."""
    if PURE:
        return 'applyTo(fn: Function<{Integer[1]->Integer[1]}>[1]) { $this.nums->map(n | $fn->eval($n)) }: Integer[*];'
    return 'applyOffset(k: Integer[1]) { let fn = {x: Integer[1] | $x + $k}; $this.nums->map(n | $fn->eval($n)); }: Integer[*];'


def gen_class(i):
    k = kind(i)
    e = entity_of(i)
    tags = f"<<{PROFILE}.critical>> {{{PROFILE}.owner = 'team{i % 7}', {PROFILE}.since = '20{i % 30:02d}'}} "
    if k == 0:
        return f"""{class_header(i, stereo=tags)}
{{
  id: Integer[1];
  name: String[1] = 'entity{i}';
  alias: String[0..1];
  tags: String[*];
  score: Float[1] = 0.5;
  amount: Decimal[0..1];
  active: Boolean[1] = true;
  created: StrictDate[1];
  updated: DateTime[0..1];
  anyDate: Date[*];
  measure: Number[1..*];
  {{{PROFILE}.note = 'kept for the old feed'}} legacyCode: String[0..1];
  label() {{ $this.name + '#' + $this.id->toString() }}: String[1];
  isRecent(asOf: StrictDate[1]) {{ $this.created > $asOf }}: Boolean[1];
}}
"""
    if k == 1:
        return f"""{class_header(i, extends=cfqn(e))}
{{
  extra{i}: String[1];
  ratio: Float[0..1];
  summary() {{ $this.label() + ':' + $this.extra{i} }}: String[1];
  twice(n: Integer[1]) {{ $this.id * $n }}: Integer[1];
  ratioOr(d: Float[1]) {{ if($this.ratio->isEmpty(), | $d, | $this.ratio->toOne()) }}: Float[1];
}}
"""
    if k == 2:
        parents = cfqn(e) + (f', {cfqn(i - 6)}' if i >= 6 else '')
        return f"""{class_header(i, extends=parents)}
{{
  mix{i}: Integer[*];
  mixTotal() {{ $this.mix{i}->fold({{x, acc | $x + $acc}}, 0) }}: Integer[1];
}}
"""
    if k == 3 and not PURE:
        return f"""{class_header(i)}
{{
  value: String[1];
  values: String[*];
  label: String[0..1];
  everything() {{ $this.values->concatenate($this.value) }}: String[*];
  count() {{ $this.values->size() + 1 }}: Integer[1];
}}
"""
    if k == 4 and not PURE:
        return f"""{class_header(i)}
{{
  key: String[1];
  value: Integer[0..1];
  children: {cfqn(i)}[*];
  hasValue() {{ $this.value->isNotEmpty() }}: Boolean[1];
  width() {{ $this.children->size() }}: Integer[1];
  keys() {{ $this.children->map(c | $c.key)->concatenate($this.key) }}: String[*];
}}
"""
    if k == 5 and not PURE:
        return f"""{class_header(i)}
{{
  items: Integer[*];
  name: String[1];
  n() {{ $this.items->size() }}: Integer[1];
}}
"""
    if k == 3:
        return f"""{class_header(i, type_params='<T>')}
{{
  value: T[1];
  values: T[*];
  label: String[0..1];
  everything() {{ $this.values->concatenate($this.value) }}: T[*];
  count() {{ $this.values->size() + 1 }}: Integer[1];
}}
"""
    if k == 4:
        return f"""{class_header(i, type_params='<K,V>')}
{{
  key: K[1];
  value: V[0..1];
  children: {cfqn(i)}<K,V>[*];
  hasValue() {{ $this.value->isNotEmpty() }}: Boolean[1];
  width() {{ $this.children->size() }}: Integer[1];
  keys() {{ $this.children->map(c | $c.key)->concatenate($this.key) }}: K[*];
}}
"""
    if k == 5:
        return f"""{class_header(i, type_params='<T|m>')}
{{
  items: T[m];
  name: String[1];
  n() {{ $this.items->size() }}: Integer[1];
}}
"""
    if k == 6:
        cons = f"""[
  $this.low <= $this.high,
  codeLen: $this.code->length() < 20,
  emailCheck: $this.email->isEmpty() || $this.email->toOne()->contains('@'),
  rangeWidth
  (
    ~externalId: 'EXT{i}'
    ~function: $this.high - $this.low < 1000
    ~enforcementLevel: Warn
    ~message: 'range too wide: ' + $this.low->toString() + '..' + $this.high->toString()
  )
]"""
        return f"""{class_header(i, constraints=cons)}
{{
  low: Integer[1];
  high: Integer[1];
  code: String[1];
  email: String[0..1];
}}
"""
    if k == 7:
        return f"""{class_header(i)}
{{
  base: Integer[1];
  factor: Float[1];
  words: String[*];
  nums: Integer[*];
  scaled(f: Float[1]) {{ $this.base->toFloat() * $f * $this.factor }}: Float[1];
  matching(prefix: String[1]) {{ $this.words->filter(w | $w->startsWith($prefix)) }}: String[*];
  total() {{ $this.nums->sum() }}: Integer[1];
  between(lo: Integer[1], hi: Integer[0..1]) {{ $this.nums->filter(n | ($n >= $lo) && ($hi->isEmpty() || ($n <= $hi->toOne()))) }}: Integer[*];
  describe(sep: String[1], extra: String[*]) {{ $this.words->concatenate($extra)->joinStrings($sep) }}: String[1];
  {_apply_to()}
}}
"""
    if k == 8:
        nxt = cfqn(concrete(i + 7))
        peer = cfqn(concrete(i + 300))
        return f"""{class_header(i)}
{{
  next: {nxt}[0..1];
  parent: {cfqn(i)}[0..1];
  peers: {peer}[*];
  owner: {cfqn(e)}[1];
  chainLength() {{ if($this.parent->isEmpty(), | 1, | 1 + $this.parent->toOne().chainLength()) }}: Integer[1];
  ownerName() {{ $this.owner.name }}: String[1];
}}
"""
    if k == 9:
        return f"""{class_header(i)}
{{
  color: {COLOR}[1] = {COLOR}.RED;
  shade: {SHADE}[0..1];
  colors: {COLOR}[*];
  oddity: {WEIRD}[0..1];
  isWarm() {{ ($this.color == {COLOR}.RED) || $this.colors->contains({COLOR}.ORANGE) }}: Boolean[1];
  isOdd() {{ $this.oddity == {WEIRD}._under }}: Boolean[1];
}}
"""
    if k == 10 and not PURE:
        return f"""{class_header(i)}
{{
  code: Integer[1];
  patterns: String[*];
  apply(x: Integer[1]) {{ let f = {{i: Integer[1] | 'v' + $i->toString()}}; $f->eval($x + $this.code); }}: String[1];
  check(s: String[1]) {{ let pred = {{p: String[1] | $s->contains($p)}}; $this.patterns->forAll(p | $pred->eval($p)); }}: Boolean[1];
}}
"""
    if k == 10:
        return f"""{class_header(i)}
{{
  transform: Function<{{Integer[1]->String[1]}}>[0..1];
  preds: Function<{{String[1]->Boolean[1]}}>[*];
  apply(x: Integer[1]) {{ $this.transform->toOne()->eval($x) }}: String[1];
  check(s: String[1]) {{ $this.preds->forAll(p | $p->eval($s)) }}: Boolean[1];
}}
"""
    if k == 11:
        b = (i // 20) * 20 + 3
        kv = (i // 20) * 20 + 4
        if not PURE:
            return f"""{class_header(i)}
{{
  box: {cfqn(b)}[1];
  kv: {cfqn(kv)}[0..1];
  boxes: {cfqn(b)}[*];
  pair: Pair<String, Float>[0..1];
  boxVal() {{ $this.box.value }}: String[1];
  boxCount() {{ $this.boxes->map(x | $x.values->size())->sum() }}: Integer[1];
  kvKeys() {{ $this.kv->map(x | $x.keys()) }}: String[*];
}}
"""
        return f"""{class_header(i)}
{{
  box: {cfqn(b)}<String>[1];
  kv: {cfqn(kv)}<String, Integer>[0..1];
  boxes: {cfqn(b)}<Integer>[*];
  pair: Pair<String, Float>[0..1];
  boxVal() {{ $this.box.value }}: String[1];
  boxCount() {{ $this.boxes->map(x | $x.values->size())->sum() }}: Integer[1];
  kvKeys() {{ $this.kv->map(x | $x.keys()) }}: String[*];
}}
"""
    if k == 12:
        return f"""{class_header(i)}
{{
  'first name': String[1];
  'last-name': String[0..1];
  (composite) children: {cfqn(e)}[*];
  (shared) friend: {cfqn(e)}[0..1];
  (none) other: {cfqn(e)}[0..1];
  <<{PROFILE}.legacy>> {{{PROFILE}.note = 'old'}} oldField: Integer[0..1];
  fullName() {{ $this.'first name' + ' ' + if($this.'last-name'->isEmpty(), | '', | $this.'last-name'->toOne()) }}: String[1];
}}
"""
    if k == 13:
        stereo = ['businesstemporal', 'processingtemporal', 'bitemporal'][(i // 20) % 3]
        prev = f'\n  prev: {cfqn(i - 60)}[0..1];' if i >= 60 else ''
        return f"""Class <<temporal.{stereo}>> {cfqn(i)}
{{
  value: Integer[1];
  note: String[0..1];{prev}
}}
"""
    if k == 14:
        parent = f' extends {cfqn(i - 20)}' if i >= 20 else ''
        return f"""Class {cfqn(i)}{parent}
{{
  level{i}: Integer[1] = {i};
  depth{i}() {{ $this.level{i} + 1 }}: Integer[1];
}}
"""
    if k == 15:
        return f"""{class_header(i)}
{{
  constant() {{ 42 }}: Integer[1];
  greet(n: String[1]) {{ 'hi ' + $n }}: String[1];
  nothing() {{ [] }}: String[*];
  mix(a: Integer[1], b: Float[1], c: String[*]) {{ $c->size() + $a }}: Integer[1];
}}
"""
    if k == 16:
        return f"Class {cfqn(i)}\n{{\n}}\n" if i % 40 else f"Class {cfqn(i)} {{}}\n"
    if k == 17:
        lines = []
        for p in range(60):
            t = PRIMS[p % len(PRIMS)][0]
            m = MULTS[p % len(MULTS)]
            lines.append(f'  f{p}_{t.lower()}: {t}[{m}];')
        return f"Class {cfqn(i)}\n{{\n" + '\n'.join(lines) + '\n}\n'
    if k == 18:
        return f"""Class <<meta::pure::profiles::doc.deprecated>> {{meta::pure::profiles::doc.doc = 'It\\'s a "test" with a \\\\ backslash,\\na newline and\\ta tab'}} {cfqn(i)}
{{
  {{meta::pure::profiles::doc.doc = 'the note, which may be empty'}} note: String[0..1];
  /* a block comment
     across lines */
  count: Integer[1]; // and a line comment
}}
"""
    if k == 19:
        return f"""{class_header(i)}
{{
  seed: Integer[1];
  value() {{ $this.seed }}: Integer[1];
  value(x: Integer[1]) {{ $this.seed + $x }}: Integer[1];
  value(x: Integer[1], y: Integer[1]) {{ $this.seed + $x + $y }}: Integer[1];
}}
"""
    raise AssertionError(k)


def entity_new(e, n_expr):
    """An expression making an Entity e (every required property given)."""
    return (f"^{cfqn(e)}(id = {n_expr}, name = 'e' + {n_expr}->toString(), created = %2024-01-01, "
            f"measure = [1, 2.5], tags = ['a', 'b'], score = 1.5, active = true)")


# ---------------------------------------------------------------------------------------------------------------
# functions
# ---------------------------------------------------------------------------------------------------------------

def fpkg(f):
    return f'{ROOT}::fn{f // 40:02d}'


def nested_arith(depth, var):
    if depth == 0:
        return f'(${var} + 1)'
    op = ['+', '-', '*'][depth % 3]
    return f'({nested_arith(depth - 1, var)} {op} {depth})'


def gen_function(f):
    k = f % 20
    p = fpkg(f)
    blk = (f * 5) % (N_CLASSES // 20)          # a block of classes this function reads
    e = blk * 20
    if k == 0:
        return f"""function {p}::arith{f}(a: Integer[1], b: Integer[0..1], c: Float[1], d: Decimal[1], xs: Integer[*], ys: Float[1..*]): Float[1]
{{
  let bb = if($b->isEmpty(), | 0, | $b->toOne());
  let i1 = ($a * 3 + $bb - (-$a) * (2 + 3 * (4 - $a)) + $xs->sum())->mod(7);
  let f1 = $c * 2.0 + $ys->sum() - ($i1->toFloat() / 3);
  let d1 = $d * 2.5D + 1.0D;
  let n = $a + $c;
  let mx = max($a, $bb);
  let ab = abs(-$c);
  let r = round($f1);
  $f1 + $ab + $r->toFloat() + $d1->toFloat() + $n->toFloat() + $mx->toFloat();
}}
"""
    if k == 1:
        return f"""function {p}::str{f}(s: String[1], parts: String[*], sep: String[0..1], n: Integer[1]): String[1]
{{
  let up = $s->toUpper();
  let joined = $parts->joinStrings(if($sep->isEmpty(), | ',', | $sep->toOne()));
  let pieces = $joined->split(',');
  let first = $pieces->first();
  let lenSum = $pieces->map(x | $x->length())->sum();
  let sub = if($s->length() > 3, | $s->substring(1, 3), | $s);
  let fmt = format('%s-%d-%s', [$up, $n, $sub]);
  let quoted = 'it\\'s ' + $fmt + '\\n\\t' + $lenSum->toString();
  if($first->isEmpty(), | $quoted, | $quoted + $first->toOne()->toLower()) + if($s->startsWith('a') && $s->endsWith('z'), | '!', | '?');
}}
"""
    if k == 2 and not PURE:
        return f"""function {p}::gen{f}(xs: Integer[*], dflt: String[1]): String[*]
{{
  let fn = {{i: Integer[1] | $i->toString() + '!'}};
  let mapped = $xs->map(x | $fn->eval($x));
  if($mapped->isEmpty(), | $dflt, | $mapped);
}}
"""
    if k == 2:
        return f"""function {p}::gen{f}<T,U>(xs: T[*], fn: Function<{{T[1]->U[1]}}>[1], dflt: U[1]): U[*]
{{
  let mapped = $xs->map(x | $fn->eval($x));
  if($mapped->isEmpty(), | $dflt, | $mapped);
}}
"""
    if k == 3 and not PURE:
        return f"""function {p}::mult{f}(xs: Any[*], label: String[1]): Any[*]
{{
  let size = $xs->size();
  let note = $label + $size->toString();
  $xs;
}}
"""
    if k == 3:
        return f"""function {p}::mult{f}<T|m>(xs: T[m], label: String[1]): T[m]
{{
  let size = $xs->size();
  let note = $label + $size->toString();
  $xs;
}}
"""
    if k == 4 and not PURE:
        return f"""function {p}::lam{f}(k: Integer[1]): Integer[1]
{{
  let add = {{x: Integer[1] | $x + $k}};
  let twice = {{x: Integer[1] | $add->eval($add->eval($x))}};
  let both = {{x: Integer[1], y: Integer[1] | $x * $y + $k}};
  $twice->eval(1) + $add->eval(2) + $both->eval(3, 4);
}}
"""
    if k == 4:
        if (f // 20) % 2 == 0:
            return f"""function {p}::adder{f}(k: Integer[1]): Function<{{Integer[1]->Integer[1]}}>[1]
{{
  {{x: Integer[1] | $x + $k}}
}}
"""
        return f"""function {p}::compose{f}(f: Function<{{Integer[1]->Integer[1]}}>[1], g: Function<{{Integer[1]->Integer[1]}}>[1], h: Function<{{Function<{{Integer[1]->Integer[1]}}>[1]->Integer[1]}}>[0..1]): Function<{{Integer[1]->Integer[1]}}>[1]
{{
  {{x: Integer[1] | $g->eval($f->eval($x))}}
}}
"""
    if k == 5:
        body = '$n'
        for lvl in range(10):
            body = f'if($n > {lvl * 10}, | {body} + {lvl}, | {lvl} - $n)'
        return f"""function {p}::nest{f}(n: Integer[1]): Integer[1]
{{
  let a = $n * 2;
  let b = $a + 1;
  let c = {{y: Integer[1] | $y + $a + $b}};
  let d = $c->eval($b);
  {body} + $d;
}}
"""
    if k == 6:
        return f"""function {p}::pipe{f}(n: Integer[1]): Integer[1]
{{
  let es = range(1, $n + 1)->map(i | {entity_new(e, '$i')});
  $es->filter(x | $x.active && ($x.id > 2))->map(x | $x.label()->length())->fold({{a, b | $a + $b}}, 0);
}}
"""
    if k == 7:
        partner = f + 20 if (f // 20) % 2 == 0 else f - 20
        if (f // 20) % 2 == 0:
            target = f'{fpkg(partner)}::odd{partner}' if partner < N_FUNCTIONS else f'{p}::even{f}'
            return f"""function {p}::even{f}(n: Integer[1]): Boolean[1]
{{
  if($n == 0, | true, | {target}($n - 1))
}}
"""
        return f"""function {p}::odd{f}(n: Integer[1]): Boolean[1]
{{
  if($n == 0, | false, | {fpkg(partner)}::even{partner}($n - 1))
}}
"""
    if k == 8:
        variant = (f // 20) % 3
        name = f'{OVER}{f // 60}'
        if variant == 0:
            return f"function {name}(x: Integer[1]): String[1]\n{{\n  'int ' + $x->toString()\n}}\n"
        if variant == 1:
            return f"function {name}(x: String[1]): String[1]\n{{\n  'str ' + $x\n}}\n"
        return f"function {name}(x: Integer[1], ys: String[*]): String[1]\n{{\n  $ys->joinStrings('+') + $x->toString()\n}}\n"
    if k == 9:
        return f"""function {p}::matcher{f}(x: Any[*]): String[1]
{{
  $x->match([
    i: Integer[1] | 'int:' + $i->toString(),
    s: String[1] | 'str:' + $s,
    en: {cfqn(e)}[1] | 'entity:' + $en.name,
    many: Any[*] | 'many:' + $many->size()->toString()
  ])
}}
"""
    if k == 10:
        return f"""function {p}::dates{f}(d: StrictDate[1], dt: DateTime[0..1], days: Integer[1]): Boolean[1]
{{
  let later = $d->adjust($days, DurationUnit.DAYS);
  let diff = dateDiff($d, $later, DurationUnit.DAYS);
  let y = $later->year() + $later->monthNumber();
  let ts = if($dt->isEmpty(), | %2024-01-01T00:00:00, | $dt->toOne());
  ($diff == $days) && ($y > 2000) && ($ts->hour() >= 0) && ($d < %2030-12-31);
}}
"""
    if k == 11:
        d = e + 1
        if PURE:
            copy = f"^$x(extra{d} = 'changed', name = 'copy')"
        else:
            copy = f"^{cfqn(d)}(id = $x.id, name = 'copy', created = $x.created, measure = $x.measure, extra{d} = 'changed')"
        return f"""function {p}::nav{f}(x: {cfqn(d)}[1], k: Integer[1]): String[1]
{{
  let copy = {copy};
  $copy.summary() + $copy.twice($k)->toString() + $x.label() + $x.ratioOr(0.5)->toString();
}}
"""
    if k == 12:
        return f"""function {p}::enums{f}(c: {COLOR}[1], cs: {COLOR}[*]): Integer[1]
{{
  let warm = [{COLOR}.RED, {COLOR}.ORANGE];
  if($c->in($warm), | 1, | if($cs->contains({COLOR}.BLUE), | 2, | $cs->size())) + {COLOR}->enumValues()->size();
}}
"""
    if k == 13:
        return f"""function {p}::coll{f}(xs: Integer[*], ws: String[*]): String[*]
{{
  let sorted = $xs->sort();
  let desc = $xs->sort({{a, b | $b->compare($a)}});
  let uniq = $xs->removeDuplicates();
  let firstThree = $sorted->take(3);
  let rest = $sorted->drop(3);
  let rev = $ws->reverse();
  let z = $ws->zip($xs);
  let any = $xs->exists(x | $x > 10);
  let all = $xs->forAll(x | $x >= 0);
  let byLen = $ws->sortBy(w | $w->length());
  let idx = $ws->indexOf('x');
  let sl = $xs->slice(1, 2);
  $z->map(pr | $pr.first + ':' + $pr.second->toString())->concatenate($rev)->concatenate(if($any && $all, | 'yes', | 'no'))->concatenate($idx->toString());
}}
"""
    if k == 14:
        d = e + 1
        return f"""function {p}::caster{f}(x: {cfqn(e)}[1], ys: Any[*]): Integer[1]
{{
  let asAny = $x->cast(@Any);
  let back = $asAny->cast(@{cfqn(e)});
  let isD = $x->instanceOf({cfqn(d)});
  let subs = $ys->filter(y | $y->instanceOf({cfqn(e)}))->cast(@{cfqn(e)});
  let empty = []->cast(@String);
  if($isD, | $subs->size() + $empty->size(), | $back.id);
}}
"""
    if k == 15:
        boolean = ' && '.join(f'(($a > {j}) || !($a == {j * 2}))' for j in range(25))
        return f"""function {p}::deep{f}(a: Integer[1]): Boolean[1]
{{
  let x = {nested_arith(40, 'a')};
  ($x > 0) && {boolean};
}}
"""
    if k == 16:
        # a function calling the others, backwards and forwards (across packages)
        calls = [
            f"{fpkg(f - 16)}::arith{f - 16}(1, [], 2.0, 3.0D, [1, 2], [1.5])",
            f"{fpkg(f - 15)}::str{f - 15}('abc', ['x', 'y'], ',', 3)->length()->toFloat()",
            f"{fpkg(f - 14)}::gen{f - 14}([1, 2, 3], {{i: Integer[1] | $i->toString()}}, 'none')->size()->toFloat()" if PURE else f"{fpkg(f - 14)}::gen{f - 14}([1, 2, 3], 'none')->size()->toFloat()",
            f"{OVER}{f // 60}(7)->length()->toFloat()" if (f // 60) * 60 + 8 <= f else "0.0",
        ]
        fwd = ((f + 20) // 20) * 20 + 7
        if fwd < N_FUNCTIONS:
            name = f'even{fwd}' if (fwd // 20) % 2 == 0 else f'odd{fwd}'
            calls.append(f"if({fpkg(fwd)}::{name}(4), | 1.0, | 0.0)")
        return f"""function {p}::caller{f}(): Float[1]
{{
  {' + '.join(calls)};
}}
"""
    if k == 17:
        return f"""function <<{PROFILE}.critical, meta::pure::profiles::doc.deprecated>> {{{PROFILE}.owner = 'o{f}', meta::pure::profiles::doc.doc = 'a \\'quoted\\' doc with \\\\ backslash\\nand a newline'}} {p}::tagged{f}(x: String[0..1], y: String[*]): String[1]
{{
  // a comment inside a body
  /* and a block one */
  if($x->isEmpty(), | 'none', | $x->toOne()) + $y->size()->toString();
}}
"""
    if k == 18:
        return f"""function {p}::maps{f}(keys: String[*]): Integer[1]
{{
  let m = $keys->map(k | pair($k, $k->length()))->newMap();
  let m2 = $m->put('extra', 99);
  $m2->keys()->size() + if($m2->get('extra')->isEmpty(), | 0, | $m2->get('extra')->toOne());
}}
"""
    if k == 19:
        lines = ['  let v0 = $seed;']
        for j in range(1, 60):
            form = j % 4
            if form == 0:
                lines.append(f'  let v{j} = $v{j - 1} + {j};')
            elif form == 1:
                lines.append(f'  let v{j} = $v{j - 1} * 2 - $v{j // 2};')
            elif form == 2:
                lines.append(f'  let v{j} = if($v{j - 1} > {j * 3}, | $v{j - 1} - {j}, | $v{j - 1} + $v0);')
            else:
                lines.append(f'  let v{j} = [$v{j - 1}, $v{j - 2}, {j}]->max();')
        lines.append("  'result ' + $v59->toString();")
        return f"function {p}::long{f}(seed: Integer[1]): String[1]\n{{\n" + '\n'.join(lines) + '\n}\n'
    raise AssertionError(k)


# ---------------------------------------------------------------------------------------------------------------
# the file
# ---------------------------------------------------------------------------------------------------------------

out = []
out.append(f"""// model-2401: {N_CLASSES} classes and {N_FUNCTIONS} functions (+ a profile and 3 enumerations), generated by
// tools/compile-bench/gen_model.py. Every class and function is one of 20 shapes, by its index modulo 20.

###Pure
import {ROOT}::enums::*;

Profile {PROFILE}
{{
  stereotypes: [critical, legacy, experimental];
  tags: [owner, since, note];
}}

Enum {COLOR}
{{
  RED, ORANGE, GREEN, BLUE
}}

Enum <<{PROFILE}.experimental>> {SHADE}
{{
  <<{PROFILE}.legacy>> LIGHT,
  {{{PROFILE}.note = 'the usual one'}} MEDIUM,
  DARK
}}

Enum {WEIRD}
{{
  _under, CamelCase, lower_case, X1
}}
""")

per_section = 250
for start in range(0, N_CLASSES, per_section):
    out.append(f'\n###Pure\nimport {ROOT}::enums::*;\nimport {ROOT}::meta::*;\n')
    for i in range(start, min(N_CLASSES, start + per_section)):
        if f'c{kind(i)}' in DROP:
            continue
        out.append(gen_class(i))

for start in range(0, N_FUNCTIONS, 100):
    out.append(f'\n###Pure\nimport {ROOT}::enums::*;\n')
    for f in range(start, min(N_FUNCTIONS, start + 100)):
        if f'f{f % 20}' in DROP:
            continue
        out.append(gen_function(f))

with open(ARGS.out, 'w', encoding='utf-8', newline='\n') as fh:
    fh.write('\n'.join(out))
