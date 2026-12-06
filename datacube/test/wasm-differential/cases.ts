// The cube shapes DataCube's WASM differential plans, and the model they
// plan against. Shared by emit.ts (which writes them, for the JVM's
// answers) and compare.ts (which plans them in the module).
//
// No query is written by hand: each is built by the product's own query
// builder (src/query.ts), which is the only way to catch a construct
// DataCube sends that the hand-written corpus (wasm/corpus) never
// thought to.

import { accessor, col, fn, lambda, lit, times, variable, type Lambda } from '../../../pure-protocol/src/index.ts';
import {
  childAggregateLambda, detailSnapshot, levelLambda, pivotValuesLambda, type PivotFacts,
} from '../../src/query.ts';
import { planQueries, type AdHocCube } from '../../src/adhoc/query.ts';
import { initialGrid, setPov, zoomIn } from '../../src/adhoc/state.ts';
import type { LevelScope } from '../../src/query.ts';
import type { QuerySnapshot, WindowSpec, Measure, } from '../../src/snapshot.ts';

export const MODEL = `###Relational
Database trades::DB
(
    Table TRADES
    (
        region VARCHAR(32), desk VARCHAR(32), book VARCHAR(32),
        year INTEGER, qtr VARCHAR(8),
        notional DOUBLE, pnl DOUBLE, qty INTEGER
    )
)

###Connection
RelationalDatabaseConnection trades::Conn
{
    type: DuckDB;
    specification: DuckDB { };
    auth: Test;
}

###Runtime
Runtime trades::RT
{
    mappings: [];
    connections:
    [
        trades::DB: [ c1: trades::Conn ]
    ];
}
`;
export const RUNTIME = 'trades::RT';

const COLUMNS: QuerySnapshot['columns'] = [
  { name: 'region', type: 'String' },
  { name: 'desk', type: 'String' },
  { name: 'book', type: 'String' },
  { name: 'year', type: 'Integer', kind: 'dimension' },
  { name: 'qtr', type: 'String' },
  { name: 'notional', type: 'Float' },
  { name: 'pnl', type: 'Float' },
  { name: 'qty', type: 'Integer' },
];

function snap(over: Partial<QuerySnapshot>): QuerySnapshot {
  return {
    source: { query: accessor('trades::DB', 'TRADES') },
    columns: COLUMNS,
    derived: [],
    rows: [],
    pivotOn: [],
    measures: [],
    sorts: [],
    epoch: 1,
    ...over,
  };
}

const SUM_NOTIONAL: readonly Measure[] = [
  { name: 'notional', column: 'notional', fn: 'sum' },
];

/**
 * Cube shapes a user actually reaches.
 *
 * No `as` casts anywhere below: every case is checked against the
 * real snapshot types, which is the only reason this file catches a
 * shape DataCube would reject.
 */
/**
 * A pivot's values, as its values query would find them in the corpus's
 * data: every year the rows hold, and a NULL (its own column).
 */
const YEARS: PivotFacts = { tuples: [['2022'], ['2023'], ['2024'], [null]] };
const YEAR_QTRS: PivotFacts = {
  tuples: [['2022', 'Q1'], ['2023', 'Q3'], ['2024', 'Q2'], [null, null]],
};

export const CASES: {
  name: string; snapshot: QuerySnapshot; scope?: LevelScope; query?: Lambda; pivot?: PivotFacts;
}[] = [
  { name: 'flat', snapshot: snap({}) },
  { name: 'measures-only', snapshot: snap({ measures: SUM_NOTIONAL }) },
  {
    name: 'one-dimension',
    snapshot: snap({ rows: ['region'], measures: SUM_NOTIONAL }),
  },
  {
    name: 'three-dimensions',
    snapshot: snap({
      rows: ['region', 'desk', 'book'],
      measures: SUM_NOTIONAL,
    }),
  },
  {
    name: 'pivot',
    snapshot: snap({
      rows: ['region', 'desk'],
      pivotOn: ['year'],
      measures: SUM_NOTIONAL,
    }),
    pivot: YEARS,
  },
  {
    name: 'pivot-two-measures',
    snapshot: snap({
      rows: ['region'],
      pivotOn: ['year', 'qtr'],
      measures: [
        { name: 'notional', column: 'notional', fn: 'sum' },
        { name: 'qty', column: 'qty', fn: 'count' },
      ],
    }),
    pivot: YEAR_QTRS,
  },
  {
    name: 'filtered',
    snapshot: snap({
      rows: ['region'],
      measures: SUM_NOTIONAL,
      filter: { kind: 'condition', column: 'region', operator: 'equal',
                value: 'EMEA' },
    }),
  },
  {
    name: 'filter-injection',
    snapshot: snap({
      rows: ['desk'],
      measures: SUM_NOTIONAL,
      // A quote and a backslash: the pair that turns a literal into
      // grammar if escapePure gets the order wrong.
      filter: { kind: 'condition', column: 'book', operator: 'equal',
                value: "O'Brien\\Co" },
    }),
  },
  {
    name: 'filter-in',
    snapshot: snap({
      rows: ['region'],
      measures: SUM_NOTIONAL,
      filter: { kind: 'condition', column: 'region', operator: 'in',
                value: ['EMEA', 'APAC'] },
    }),
  },
  {
    name: 'filter-and-or',
    snapshot: snap({
      rows: ['region'],
      measures: SUM_NOTIONAL,
      filter: {
        kind: 'and',
        children: [
          { kind: 'condition', column: 'qty', operator: 'greaterThan',
            value: 10 },
          { kind: 'or', children: [
            { kind: 'condition', column: 'region', operator: 'equal',
              value: 'EMEA' },
            { kind: 'condition', column: 'desk', operator: 'notEqual',
              value: 'FX' },
          ] },
        ],
      },
    }),
  },
  {
    // two ORDER comparisons joined: the grammar applies < <= > >= left to right with && and ||,
    // so the text must parenthesize each condition or it does not compile
    name: 'filter-two-comparisons',
    snapshot: snap({
      rows: ['region'],
      measures: SUM_NOTIONAL,
      filter: {
        kind: 'and',
        children: [
          { kind: 'condition', column: 'qty', operator: 'greaterThan', value: 10 },
          { kind: 'condition', column: 'notional', operator: 'lessThan', value: 5000 },
          { kind: 'or', children: [
            { kind: 'condition', column: 'pnl', operator: 'greaterThanEqual', value: 0 },
            { kind: 'condition', column: 'year', operator: 'lessThanEqual', value: 2021 },
          ] },
        ],
      },
    }),
  },
  {
    name: 'filter-not-empty',
    snapshot: snap({
      rows: ['region'],
      measures: SUM_NOTIONAL,
      filter: { kind: 'not', child: {
        kind: 'condition', column: 'book', operator: 'isEmpty' } },
    }),
  },
  {
    name: 'sorted',
    snapshot: snap({
      rows: ['region'],
      measures: SUM_NOTIONAL,
      sorts: [{ column: 'region', direction: 'desc' }],
    }),
  },
  {
    name: 'derived',
    snapshot: snap({
      rows: ['region'],
      // Pure's map over the column: an empty qty doubles to empty (toOne raises on it)
      derived: [{ name: 'double_qty', lambda: lambda(['x'], fn('map', col('x', 'qty'), lambda(['q'], times(variable('q'), lit.integer(2))))) }],
      measures: SUM_NOTIONAL,
    }),
  },
  // Tree levels: what an expanded row actually asks for. A RowPath is
  // the parent's dimension VALUES, in row order.
  {
    name: 'tree-level-1',
    snapshot: snap({
      rows: ['region', 'desk', 'book'],
      measures: SUM_NOTIONAL,
    }),
    scope: { level: 1, parent: [] },
  },
  {
    name: 'tree-level-2',
    snapshot: snap({
      rows: ['region', 'desk', 'book'],
      measures: SUM_NOTIONAL,
    }),
    scope: { level: 2, parent: ['EMEA'] },
  },
  {
    name: 'tree-level-3-capped',
    snapshot: snap({
      rows: ['region', 'desk', 'book'],
      measures: SUM_NOTIONAL,
    }),
    scope: { level: 3, parent: ['EMEA', 'Rates'], limit: 501 },
  },
  // THE DETAIL ROWS under a deepest group, as fetchTree asks for them:
  // the group's keys as a filter, no groupBy, the cube's sort on a
  // source column kept and the one on an aggregate-only name dropped.
  detailCase('tree-detail', snap({
    rows: ['region', 'desk'],
    measures: SUM_NOTIONAL,
    sorts: [{ column: 'pnl', direction: 'desc' }],
  }), ['EMEA', 'Rates']),
  // ...and a PIVOTED cube's, which keep the pivot, grouped by every
  // dimension.
  { ...detailCase('tree-detail-pivot', snap({
    rows: ['region', 'desk'],
    pivotOn: ['year'],
    measures: SUM_NOTIONAL,
  }), ['EMEA', 'Rates']), pivot: YEARS },
];

// AD HOC ANALYSIS mode's queries, exactly as the mode plans them: a Time
// dimension zoomed to mixed generations (the top, years, one year's
// quarters) with Geography pinned on the POV -- one query per shape.
const AD_HOC: AdHocCube = {
  snapshot: snap({}),
  outline: {
    dimensions: [
      { name: 'Time', generations: ['year', 'qtr'] },
      { name: 'Geography', generations: ['region', 'desk'] },
    ],
    measures: ['notional', 'qty'],
  },
  measures: [
    { name: 'notional', column: 'notional', fn: 'sum' },
    { name: 'qty', column: 'qty', fn: 'count' },
  ],
};
{
  let g = initialGrid(AD_HOC.outline);
  g = zoomIn(g, 'Time', [], [['2021'], ['2022']]);
  g = zoomIn(g, 'Time', ['2021'], [['2021', 'Q1'], ['2021', 'Q2']]);
  g = setPov(g, 'Geography', ['EMEA', 'Rates']);
  for (const q of planQueries(AD_HOC, g)) {
    CASES.push({ name: `adhoc-shape-${q.key}`, snapshot: q.snapshot,
      ...(q.scope ? { scope: q.scope } : {}) });
  }
}

// WINDOW COLUMNS, at both stages, as the serialiser writes them: every
// function, every over() form (partition + order + frame, order only,
// partition only, neither), at each tree level including the grand
// total, and under a pivot.
{
  const row = (name: string, window: WindowSpec, kind: 'measure' | 'dimension' = 'measure') =>
    ({ name, kind, window });
  const grp = (name: string, window: WindowSpec) => ({ name, window });
  // Every order-sensitive window (a running or moving frame, lag, last, ntile) orders by
  // enough keys to be TOTAL: rows are unique on (book, year, qtr) in any data this corpus
  // runs over (the mode differential's included), so no answer depends on how an engine
  // happens to order tied rows. rank is safe with ties (equal keys, equal rank).
  const WIN_ROW = snap({
    rows: ['region', 'desk'],
    measures: SUM_NOTIONAL,
    derived: [
      row('cum_notional', { fn: 'sum', column: 'notional', partition: ['region'],
        order: [{ column: 'year', direction: 'asc' }, { column: 'qtr', direction: 'asc' }, { column: 'book', direction: 'asc' }], frame: 'running' }),
      row('moving_avg', { fn: 'average', column: 'pnl', partition: ['desk'],
        order: [{ column: 'year', direction: 'asc' }, { column: 'qtr', direction: 'asc' }, { column: 'book', direction: 'asc' }], frame: { lastRows: 3 } }),
      row('prev_pnl', { fn: 'lag', column: 'pnl', partition: ['book'],
        order: [{ column: 'year', direction: 'asc' }, { column: 'qtr', direction: 'asc' }], offset: 2 }),
      row('rank_in_desk', { fn: 'rank', partition: ['region', 'desk'],
        order: [{ column: 'notional', direction: 'desc' }] }, 'dimension'),
      row('global_running', { fn: 'sum', column: 'qty',
        partition: [], order: [{ column: 'year', direction: 'asc' }, { column: 'qtr', direction: 'asc' }, { column: 'book', direction: 'asc' }], frame: 'running' }),
      row('region_total', { fn: 'sum', column: 'notional', partition: ['region'], order: [] }),
      row('table_max', { fn: 'max', column: 'pnl', partition: [], order: [] }),
      row('bucket', { fn: 'ntile', partition: [],
        order: [{ column: 'pnl', direction: 'asc' }, { column: 'book', direction: 'asc' }, { column: 'year', direction: 'asc' }, { column: 'qtr', direction: 'asc' }], buckets: 4 }, 'dimension'),
      row('last_notional', { fn: 'last', column: 'notional', partition: ['region'],
        order: [{ column: 'year', direction: 'asc' }, { column: 'qtr', direction: 'asc' }, { column: 'book', direction: 'asc' }] }),
    ],
  });
  for (const level of [0, 1, 2]) {
    CASES.push({ name: `window-row-level-${level}`, snapshot: WIN_ROW,
      scope: { level, parent: level === 2 ? ['EMEA'] : [] } });
  }
  const WIN_GROUP = snap({
    rows: ['region', 'desk'],
    measures: SUM_NOTIONAL,
    groupDerived: [
      grp('running_notional', { fn: 'sum', column: 'notional', partition: [], order: [], frame: 'running' }),
      grp('share_rank', { fn: 'rank', partition: [], order: [{ column: 'notional', direction: 'desc' }] }),
      grp('prev_group', { fn: 'lag', column: 'notional', partition: [], order: [] }),
      grp('desk_running', { fn: 'sum', column: 'notional', partition: ['region'],
        order: [{ column: 'desk', direction: 'asc' }], frame: 'running' }),
      grp('cume', { fn: 'cumeDist', partition: [], order: [{ column: 'notional', direction: 'asc' }] }),
    ],
  });
  for (const level of [0, 1, 2]) {
    CASES.push({ name: `window-group-level-${level}`, snapshot: WIN_GROUP,
      scope: { level, parent: level === 2 ? ['EMEA'] : [] } });
  }
  CASES.push({ name: 'window-row-under-pivot', snapshot: { ...WIN_ROW, pivotOn: ['year'] },
    scope: { level: 1, parent: [] }, pivot: YEARS });
}

// CHILD-GROUP AGGREGATES: each level's own query for them, as
// `withChildAggregates` sends it -- grouped one level deeper, then
// aggregated per group; at the deepest level, over the source rows.
// With configured measures and without, two aggregates of one column.
for (const measures of [SUM_NOTIONAL, []]) {
  const cube = snap({
    rows: ['region', 'desk', 'book'],
    measures,
    groupDerived: [
      { name: 'weakest', childAggregate: { fn: 'min', of: 'notional' } },
      { name: 'children', childAggregate: { fn: 'count', of: 'notional' } },
      { name: 'typical', childAggregate: { fn: 'median', of: 'notional' } },
    ],
  });
  for (const level of [0, 1, 2, 3]) {
    const scope = { level, parent: ['EMEA', 'Rates'].slice(0, Math.max(0, level - 1)) };
    const q = childAggregateLambda(cube, scope);
    if (!q) throw new Error(`no child query at level ${level}`);
    CASES.push({ name: `children-${measures.length ? 'measure' : 'nomeasure'}-level-${level}`,
      snapshot: cube, scope, query: q.query });
    // And the level's own query, which must not carry the column.
    CASES.push({ name: `children-main-${measures.length ? 'measure' : 'nomeasure'}-level-${level}`,
      snapshot: cube, scope });
  }
}

/** A detail level, exactly as `fetchTree` builds its query. */
function detailCase(
  name: string,
  cube: QuerySnapshot,
  parent: readonly string[],
): { name: string; snapshot: QuerySnapshot; scope: LevelScope } {
  const snapshot = detailSnapshot(cube, parent);
  return { name, snapshot, scope: { level: snapshot.rows.length, parent: [], limit: 501 } };
}

// Every pivot's FIRST step, its values query, is a case of its own: both
// of a pivot's queries are planned on both sides.
for (const c of [...CASES]) {
  const values = c.pivot ? pivotValuesLambda(c.snapshot) : null;
  if (values !== null) CASES.push({ name: `${c.name}-values`, snapshot: c.snapshot, query: values });
}

/** Each case's query, as DataCube builds it. */
export function queries(): { name: string; query: Lambda }[] {
  return CASES.map((c) => ({ name: c.name, query: c.query ?? levelLambda(c.snapshot, c.scope, c.pivot) }));
}
