// A calculated column refused for ARITHMETIC OVER A POSSIBLY-EMPTY COLUMN, and the two ways to say
// what an empty row should give -- offered to the person, never applied for them.
//
// `$x.notional * 1.1` is `times([$x.notional, 1.1])`, and a literal of more than one value takes
// each element exactly [1]: legend-engine, legend-pure and legend-lite all refuse a nullable
// column there ("Collection element must have a multiplicity [1]"). The person means one of:
//   - a blank where the column is empty: Pure's map, `$x.notional->map(notional|$notional * 1.1)`
//     (an empty value maps to nothing, so an empty row's result is empty; the compiler writes it as
//     plain `notional * 1.1`); two such columns nest, one map inside the other;
//   - the empty column read as zero: `$x.notional->coalesce(0.0) * 1.1`.
// The rewrite is on the lambda's tree; the editor prints it with the compiler (E4) and compiles
// it again, so the compiler -- not this file -- judges the result.

import {
  fn, lambda, lit, rewrite, transform, variable, walk, type AppliedFunction, type AppliedProperty, type Collection,
  type Lambda, type ValueSpecification, type Variable,
} from '../../pure-protocol/src/index.ts';
import { isNumeric, plainType } from '../../engine-client/src/types.ts';

/** The refusal, in each compiler's words (legend-lite's and legend-engine's begin alike). */
export function isEmptyOperandRefusal(message: string): boolean {
  return message.includes('Collection element must have a multiplicity [1]');
}

/** Pure's arithmetic runs: the parser's `a + b`, `a - b`, `a * b` are one call over a collection. */
const RUNS: ReadonlySet<string> = new Set(['plus', 'minus', 'times']);

function runOperands(n: ValueSpecification): readonly ValueSpecification[] | undefined {
  if (n._type !== 'func' || !RUNS.has((n as AppliedFunction).function)) return undefined;
  const [only, ...rest] = (n as AppliedFunction).parameters;
  if (only?._type !== 'collection' || rest.length > 0) return undefined;
  const values = (only as Collection).values;
  return values.length > 1 ? values : undefined;
}

/** `$x.column`: a column read straight off the row. */
function columnRead(n: ValueSpecification): string | undefined {
  if (n._type !== 'property') return undefined;
  const [owner] = (n as AppliedProperty).parameters;
  return owner?._type === 'var' ? (n as AppliedProperty).property : undefined;
}

/** The columns read bare inside an arithmetic run: the operands the refusal can be about. */
export function emptyOperands(l: Lambda): string[] {
  const found: string[] = [];
  transform(l, (n) => {
    for (const v of runOperands(n) ?? []) {
      const c = columnRead(v);
      if (c !== undefined && !found.includes(c)) found.push(c);
    }
    return n;
  });
  return found;
}

/** How an empty operand reads: a blank result, or zero. */
export type EmptyAs = 'blank' | 'zero';

/**
 * The lambda with each bare column operand of an arithmetic run said. Zero: `->coalesce(<zero of
 * the column's type>)` in place. Blank: the outermost run that reads the column is Pure's map over
 * it, `$x.notional->map(notional|<the run, the column read as $notional>)`, one map per column,
 * nested in the order they are first read -- an empty value maps to nothing, so the result is empty
 * (the user, 2026-12-06: "blank" is Pure's map; `toOne` raises on an empty value). `typeOf` gives a
 * column's compiler type.
 */
export function sayEmpty(l: Lambda, as: EmptyAs, typeOf: (column: string) => string | undefined): Lambda {
  if (as === 'blank') return mapEmpty(l);
  const said = (v: ValueSpecification): ValueSpecification => {
    const c = columnRead(v);
    return c === undefined ? v : fn('coalesce', v, zeroOf(typeOf(c)));
  };
  return transform(l, (n) => {
    const values = runOperands(n);
    if (values === undefined) return n;
    const f = n as AppliedFunction;
    const coll = f.parameters[0] as Collection;
    return { ...f, parameters: [{ ...coll, values: values.map(said) }] };
  }) as Lambda;
}

/** Each outermost arithmetic run, its bare column operands (in its own runs and the runs nested in
 *  them) read as the parameters of maps around it. */
function mapEmpty(l: Lambda): Lambda {
  const taken = new Set<string>();
  walk(l, (n) => {
    if (n._type === 'var') taken.add((n as Variable).name);
  });
  const named = new Map<string, string>();
  const nameOf = (key: string, column: string): string => {
    let n = named.get(key);
    if (n !== undefined) return n;
    const base = /^[A-Za-z_][A-Za-z0-9_]*$/.test(column) ? column : `v_${column.replace(/[^A-Za-z0-9_]/g, '_')}`;
    n = base;
    for (let i = 2; taken.has(n); i++) n = `${base}${i}`;
    taken.add(n);
    named.set(key, n);
    return n;
  };
  return rewrite(l, (n) => {
    if (runOperands(n) === undefined) return undefined;
    const read: { key: string; at: ValueSpecification; as: string }[] = [];
    // the run with each bare column operand of it and of its nested runs read as its map's parameter
    const said = (r: ValueSpecification): ValueSpecification => {
      const values = runOperands(r);
      if (values === undefined) return r;
      const f = r as AppliedFunction;
      const coll = f.parameters[0] as Collection;
      return {
        ...f,
        parameters: [{
          ...coll,
          values: values.map((v) => {
            const c = columnRead(v);
            if (c === undefined) return said(v);
            const owner = ((v as AppliedProperty).parameters[0] as Variable).name;
            const key = `${owner}.${c}`;
            let one = read.find((x) => x.key === key);
            if (one === undefined) {
              one = { key, at: v, as: nameOf(key, c) };
              read.push(one);
            }
            return variable(one.as);
          }),
        }],
      };
    };
    let body = said(n);
    for (const one of [...read].reverse()) body = fn('map', one.at, lambda([one.as], body));
    return body;
  }) as Lambda;
}

/** Zero, as a literal of the column's own type (coalesce takes one type); a Float where unknown. */
function zeroOf(type: string | undefined): ValueSpecification {
  return type !== undefined && isNumeric(type) ? lit.of(plainType(type), 0) : lit.float(0);
}
