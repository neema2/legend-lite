// A ROW'S VALUES THAT MAY BE EMPTY, READ WITH PURE'S MAP (2026-12-06; the user: a blank is Pure's map). `toOne` of an
// empty value raises Pure's error on lite's door, as legend-pure's does, so a column a writer reads with `toOne`
// (`$x.notional->toOne() * 1.1`, `$x.d->toOne()->firstDayOfMonth()`) is read with Pure's map instead:
// `$x.notional->map(notional | $notional * 1.1)` -- empty where the value is, which the compiler writes as plain SQL.
// The timeseries library holds to the same rule (projects/timeseries/model.pure, its header).
//
// One rule for every writer: each builds its lambda as it reads (`toOne` where it takes one value) and hands it here.
//
// PURE: no DOM, no planner.

import { fn, lambda, property, variable, type AppliedFunction, type Lambda, type ValueSpecification } from '../../pure-protocol/src/index.ts';

type Node = ValueSpecification;
const isFn = (n: Node | undefined, name?: string): n is AppliedFunction =>
  n?._type === 'func' && (name === undefined || (n as AppliedFunction).function === name);

/**
 * The lambda with each `$x.c->toOne()` of its row (`x`, its first parameter) read as Pure's map:
 * `$x.c->map(c | <the body, each such read as $c>)`, nested in the order first read. Each map stands at the innermost
 * scope holding every read of its column, a scope being the body or a branch of an `if` reached from the body through
 * `if`s alone (so a map's empty never meets a function that takes one value). A read a guard proves is one --
 * in an `if`'s then-branch under `isNotEmpty($x.c)`, its else-branch under `isEmpty($x.c)`, after
 * `$x.c->isNotEmpty() &&` or `$x.c->isEmpty() ||` -- is left as it is. A lambda with no such read is itself.
 */
export function mapEmptyReads(l: Lambda): Lambda {
  const row = l.parameters[0]?.name;
  if (row === undefined || l.body.length !== 1) return l;
  const columnOf = (n: Node | undefined): string | undefined => {
    if (!isFn(n, 'toOne') || n.parameters.length !== 1) return undefined;
    const p = n.parameters[0]!;
    if (p._type !== 'property' || p.parameters.length !== 1) return undefined;
    const owner = p.parameters[0]!;
    return owner._type === 'var' && owner.name === row ? p.property : undefined;
  };

  // every unguarded read: its column and the path of nodes above it
  const reads: { column: string; path: Node[] }[] = [];
  const walk = (n: Node, path: Node[]): void => {
    const c = columnOf(n);
    if (c !== undefined) {
      if (!guarded(c, n, path, row)) reads.push({ column: c, path });
      return;
    }
    for (const child of childrenOf(n)) walk(child, [...path, n]);
  };
  const body = l.body[0]!;
  walk(body, []);
  if (reads.length === 0) return l;

  // the scopes: the body, and each if's branch body reached from it through ifs alone
  const scopes = new Set<Node>();
  const scopesOf = (n: Node): void => {
    scopes.add(n);
    if (isFn(n, 'if') && n.parameters.length === 3) {
      for (const b of [n.parameters[1], n.parameters[2]]) {
        if (b?._type === 'lambda' && b.parameters.length === 0 && b.body.length === 1) scopesOf(b.body[0]!);
      }
    }
  };
  scopesOf(body);

  // each column's scope: the deepest scope above every read of it
  const order: string[] = [];
  const target = new Map<string, Node>();
  for (const r of reads) {
    if (!order.includes(r.column)) order.push(r.column);
  }
  for (const c of order) {
    const paths = reads.filter((r) => r.column === c).map((r) => r.path);
    let at: Node = body;
    for (const s of paths[0]!) {
      if (scopes.has(s) && paths.every((p) => p.includes(s))) at = s;
    }
    target.set(c, at);
  }

  // names: the column's, unless the lambda already uses it
  const taken = new Set<string>();
  const names = (n: Node): void => {
    if (n._type === 'var') taken.add((n as { name: string }).name);
    if (n._type === 'lambda') for (const p of n.parameters) taken.add(p.name);
    for (const child of childrenOf(n)) names(child);
  };
  names(l);
  const name = new Map<string, string>();
  for (const c of order) {
    const base = /^[A-Za-z_][A-Za-z0-9_]*$/.test(c) ? c : `v_${c.replace(/[^A-Za-z0-9_]/g, '_')}`;
    let nm = base;
    for (let k = 2; taken.has(nm); k++) nm = `${base}${k}`;
    taken.add(nm);
    name.set(c, nm);
  }

  const rewrite = (n: Node, bound: ReadonlyMap<string, string>): Node => {
    const here = order.filter((c) => target.get(c) === n);
    const inner = new Map(bound);
    for (const c of here) inner.set(c, name.get(c)!);
    const c = columnOf(n);
    let out: Node = c !== undefined && inner.has(c) ? variable(inner.get(c)!) : withChildren(n, (child) => rewrite(child, inner));
    for (const col of [...here].reverse()) {
      const source = property(variable(row), col);
      out = out._type === 'var' && (out as { name: string }).name === name.get(col)
        ? source : fn('map', source, lambda([name.get(col)!], out));
    }
    return out;
  };
  return { ...l, body: [rewrite(body, new Map())] };
}

/** Whether the read `n` of `column` is one a guard above it proves. */
function guarded(column: string, n: Node, path: readonly Node[], row: string): boolean {
  const is = (g: Node | undefined, test: 'isEmpty' | 'isNotEmpty'): boolean => {
    if (!isFn(g, test) || g.parameters.length !== 1) return false;
    const p = g.parameters[0]!;
    return p._type === 'property' && p.property === column && p.parameters[0]?._type === 'var'
      && (p.parameters[0] as { name: string }).name === row;
  };
  const terms = (g: Node, op: 'and' | 'or'): Node[] =>
    isFn(g, op) ? g.parameters.flatMap((p) => terms(p, op)) : [g];
  const chain = [...path, n];
  for (let i = 0; i < path.length; i++) {
    const a = path[i]!;
    const below = chain[i + 1]!;
    if (isFn(a, 'if') && a.parameters.length === 3) {
      const [cond, then, els] = a.parameters;
      if (below === then && terms(cond!, 'and').some((t) => is(t, 'isNotEmpty'))) return true;
      if (below === els && terms(cond!, 'or').some((t) => is(t, 'isEmpty'))) return true;
    }
    if (isFn(a, 'and') || isFn(a, 'or')) {
      const k = a.parameters.indexOf(below as never);
      const test = isFn(a, 'and') ? 'isNotEmpty' : 'isEmpty';
      if (a.parameters.slice(0, Math.max(k, 0)).some((t) => terms(t, isFn(a, 'and') ? 'and' : 'or').some((u) => is(u, test)))) return true;
    }
  }
  return false;
}

function childrenOf(n: Node): Node[] {
  switch (n._type) {
    case 'lambda': return [...n.body];
    case 'func': case 'property': return [...(n.parameters as Node[])];
    case 'collection': return [...n.values];
    default: return [];
  }
}

function withChildren(n: Node, g: (c: Node) => Node): Node {
  switch (n._type) {
    case 'lambda': return { ...n, body: n.body.map(g) };
    case 'func': case 'property': return { ...n, parameters: n.parameters.map(g) } as Node;
    case 'collection': return { ...n, values: n.values.map(g) };
    default: return n;
  }
}

/**
 * The inverse, for a reader of a writer's shape: each `$x.c->map(c | body)` over the row read back as the body with
 * `$x.c->toOne()` for `$c` -- so a reader that knows the `toOne` shape (a grain, a retype, a text tool's chain) reads
 * the map that mapEmptyReads wrote, and a saved one written with `toOne`, alike.
 */
export function toOneReads(l: Lambda): Lambda {
  const row = l.parameters[0]?.name;
  if (row === undefined) return l;
  const back = (n: Node, as: ReadonlyMap<string, Node>): Node => {
    if (n._type === 'var' && as.has((n as { name: string }).name)) return as.get((n as { name: string }).name)!;
    if (isFn(n, 'map') && n.parameters.length === 2) {
      const [source, f] = n.parameters;
      if (source?._type === 'property' && source.parameters.length === 1 && source.parameters[0]?._type === 'var'
        && (source.parameters[0] as { name: string }).name === row
        && f?._type === 'lambda' && f.parameters.length === 1 && f.body.length === 1) {
        const inner = new Map(as);
        inner.set(f.parameters[0]!.name, fn('toOne', source));
        return back(f.body[0]!, inner);
      }
    }
    return withChildren(n, (c) => back(c, as));
  };
  return { ...l, body: l.body.map((b) => back(b, new Map())) };
}
