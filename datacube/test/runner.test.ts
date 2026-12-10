import assert from 'node:assert/strict';
import { describe, it } from 'node:test';

import { CubeController, type Planner } from '../src/cube.ts';
import type { Plan, PlanColumn } from '../../engine-client/src/relation-type.ts';
import { PlanThenRun, RemoteRun, lensed, rebased } from '../src/runner.ts';
import type { ResultWindow, WindowedResult } from '../../engine-client/src/engine.ts';
import type { ResultTable } from '../../engine-client/src/result.ts';
import type { CubeSnapshot } from '../src/snapshot.ts';
import { TreeState } from '../src/tree.ts';
import type { RemoteExecutor, RemoteResult } from '../../engine-client/src/remote-executor.ts';
import { isStale } from '../src/epoch.ts';
import { TOTAL_ROWS_COLUMN } from '../src/query.ts';
import { FakeEngine } from './fake-engine.ts';
import { fakeParse, fakePrint, limitsOf } from './fake-planner.ts';
import { fromElement, toJson, type Lambda } from '../../pure-protocol/src/index.ts';
import { variable } from '../../pure-protocol/src/index.ts';
import { unplanned } from '../../engine-client/test/unplanned.ts';
import { currentRun, frameKept } from '../../engine-client/src/run-frame.ts';
import { planning } from '../../engine-client/src/plan-guard.ts';

/** A cube query, as DataCube builds one. */
const Q = fromElement('demo::T').select(['region']).lambda();

const SNAPSHOT: CubeSnapshot = {
  source: { query: variable('trades') },
  columns: [
    { name: 'region', type: 'String' },
    { name: 'notional', type: 'Float' },
  ],
  derived: [],
  rows: [],
  pivotOn: [],
  sorts: [],
  epoch: 1,
};

function table(epoch: number): ResultTable {
  return {
    columns: [
      { name: 'region', type: 'String', values: ['EMEA'] },
      { name: 'notional', type: 'Float', values: [1] },
    ],
    rowCount: 1,
    epoch,
    elapsedMs: 0,
  };
}

class LocalEngine extends FakeEngine {
  readonly name = 'stub-duckdb';
  readonly sql: string[] = [];
  async answer(sql: string, epoch: number): Promise<ResultTable> {
    this.sql.push(sql);
    return table(epoch);
  }
}

class StubPlanner implements Planner {
  readonly queries: Lambda[] = [];
  async plan(query: Lambda): Promise<Plan> {
    this.queries.push(query);
    return { sql: unplanned('SELECT 1'), columns: [] };
  }
  async relationType(): Promise<PlanColumn[]> {
    return [];
  }
  parse = fakeParse;
  print = fakePrint;
}

class StubExecutor implements RemoteExecutor {
  readonly queries: Lambda[] = [];
  async execute(
    query: Lambda,
    epoch: number,
  ): Promise<RemoteResult> {
    this.queries.push(query);
    return {
      rows: table(epoch),
      sql: 'select region from TRADES -- as the engine reports it',
    };
  }

  async relationType(): Promise<PlanColumn[]> {
    return [];
  }
  parse = fakeParse;
  print = fakePrint;
}

// THE GRID ROAD'S RUN MARKER (the witness, run-frame.ts, 2026-11-13): the tab's engine runs a grid's plan inside a
// run, and a planner entry that run reaches is refused by name; the planning before it, and a second flow planning
// while the first one's plan runs, are not.
describe('the grid road: its plan runs inside a run, which plans nothing', () => {
  /** An engine whose run asks the planner (a crossing), or reports the run it is inside. */
  class AskingEngine extends FakeEngine {
    readonly name = 'asking';
    readonly runs: (string | undefined)[] = [];
    readonly asks: boolean;
    readonly gate: Promise<void> | undefined;
    constructor(asks: boolean, gate?: Promise<void>) {
      super();
      this.asks = asks;
      this.gate = gate;
    }
    async answer(_sql: string, epoch: number): Promise<ResultTable> {
      await this.gate;
      this.runs.push(currentRun());
      if (this.asks) planning('plan');
      return table(epoch);
    }
  }

  // kept where the host offers a flow's context (Node's), and nowhere else: the headless V8 this suite also runs in
  // keeps none, so there the witness is blind -- its named gap -- and the cases below have nothing to see
  it('keeps the frame exactly where the host offers a flow\'s context', () => {
    const host = (globalThis as { process?: { getBuiltinModule?: unknown } }).process;
    assert.equal(frameKept, typeof host?.getBuiltinModule === 'function');
  });

  it('runs the plan inside a run, and plans outside it', async () => {
    if (!frameKept) return;
    const engine = new AskingEngine(false);
    const planner = new (class extends StubPlanner {
      override async plan(query: Lambda): Promise<Plan> {
        planning('plan');
        return super.plan(query);
      }
    })();
    await new PlanThenRun(planner, engine).run(Q, SNAPSHOT);
    assert.deepEqual(engine.runs, ['a grid query'], 'the engine ran inside the grid road\'s run');
    assert.equal(currentRun(), undefined, 'and the run ended with it');
    const streamed = new AskingEngine(false);
    await new PlanThenRun(new StubPlanner(), streamed).stream(Q, SNAPSHOT, () => {});
    assert.deepEqual(streamed.runs, ['a grid query, streamed']);
  });

  it('refuses a planner entry inside the run, by name', async () => {
    if (!frameKept) return;
    await assert.rejects(new PlanThenRun(new StubPlanner(), new AskingEngine(true)).run(Q, SNAPSHOT), (e: Error) => {
      assert.match(String((e as { cause?: unknown }).cause ?? e), /the planner was asked 'plan' inside a run \(a grid query\)/);
      return true;
    });
  });

  it('lets a second flow plan while the first flow\'s plan runs: the frame is the flow\'s', async () => {
    if (!frameKept) return;
    let open!: () => void;
    const gate = new Promise<void>((done) => { open = done; });
    const engine = new AskingEngine(false, gate);
    const first = new PlanThenRun(new StubPlanner(), engine).run(Q, SNAPSHOT);
    await new Promise((done) => setTimeout(done, 0));
    // the first flow's run is open (its engine waits at the gate); this flow plans
    planning('plan');
    open();
    await first;
    assert.deepEqual(engine.runs, ['a grid query']);
  });
});

describe('the two arrangements', () => {
  it('plans then executes locally, and says which', async () => {
    const engine = new LocalEngine();
    const planner = new StubPlanner();
    const runner = new PlanThenRun(planner, engine);
    const out = await runner.run(Q, SNAPSHOT);
    assert.deepEqual(planner.queries, [Q]);
    assert.deepEqual(engine.sql, ['SELECT 1']);
    assert.equal(out.sql, 'SELECT 1');
    assert.equal(out.rows.rowCount, 1);
    assert.equal(runner.name, 'plan+stub-duckdb');
  });

  it('asks a remote engine ONCE, and reports the SQL it ran', async () => {
    const executor = new StubExecutor();
    const runner = new RemoteRun(executor);
    const out = await runner.run(Q, SNAPSHOT);
    assert.deepEqual(executor.queries, [Q]);
    // The SQL is the engine's report of what happened, not something
    // this side produced or will run.
    assert.match(out.sql, /as the engine reports it/);
    assert.equal(runner.name, 'engine');
  });
});

/** A state to run: the snapshot, no groups open. */
const at = (snapshot: CubeSnapshot) => ({ snapshot, tree: TreeState.empty() });

describe('a controller on a remote engine', () => {
  const remote = () => {
    const executor = new StubExecutor();
    return {
      executor,
      controller: new CubeController(new RemoteRun(executor)),
    };
  };

  it('runs its queries through the engine, with no local one', async () => {
    const { executor, controller } = remote();
    const views: number[] = [];
    const v = await controller.run(at(SNAPSHOT));
    views.push(isStale(v) ? -1 : v.rows.rowCount);
    assert.deepEqual(views, [1]);
    assert.equal(executor.queries.length, 1);
    assert.match(toJson(executor.queries[0]!), /"_type":"var","name":"trades"/);
    assert.equal(controller.runnerName, 'engine');
  });

  it('runs a HOST query through the same arrangement', async () => {
    // Drill-through asks for rows the cube did not plan. It used to
    // plan and execute by hand in the app, which on this plane would
    // have had no local engine to call at all.
    const { executor, controller } = remote();
    const out = await controller.runQuery(Q, SNAPSHOT);
    assert.equal(out.rows.rowCount, 1);
    assert.deepEqual(executor.queries, [Q]);
  });

  it('REFUSES to snap, and says why', async () => {
    // Freezing a cube means materialising its source into a local
    // store. A remote engine answers queries for us and cannot do
    // that on our behalf; a refusal naming the reason beats a
    // TypeError from a null engine, and beats half-working.
    const { controller } = remote();
    await controller.run(at(SNAPSHOT));
    await assert.rejects(
      () => controller.snap(SNAPSHOT, 'frozen'),
      (e: Error) => {
        assert.match(e.message, /remote engine/);
        assert.match(e.message, /local store/);
        return true;
      },
    );
    assert.equal(controller.snaps.isSnapped, false);
  });
});

describe('Row Limit on a FLAT cube', () => {
  // A flat cube fetched every row whatever General Properties > Row
  // Limit said: only tree levels were capped (2026-09-25 sweep).
  class ManyRows implements RemoteExecutor {
    readonly queries: Lambda[] = [];
    async execute(query: Lambda, epoch: number): Promise<RemoteResult> {
      this.queries.push(query);
      const n = 5;
      // the flat cube's count, asked when the cap cut it (query.ts countLambda)
      if (JSON.stringify(query).includes(TOTAL_ROWS_COLUMN)) {
        return {
          rows: { columns: [{ name: TOTAL_ROWS_COLUMN, type: 'Integer', values: [n] }], rowCount: 1, epoch, elapsedMs: 0 },
          sql: 'select count',
        };
      }
      return {
        rows: {
          columns: [
            { name: 'region', type: 'String', values: Array.from({ length: n }, (_, i) => `R${i}`) },
            { name: 'notional', type: 'Float', values: Array.from({ length: n }, (_, i) => i) },
          ],
          rowCount: n,
          epoch,
          elapsedMs: 0,
        },
        sql: 'select',
      };
    }

    async relationType(): Promise<PlanColumn[]> {
      return [];
    }
    parse = fakeParse;
    print = fakePrint;
  }

  it('asks for one more than the limit, shows the limit, and says so', async () => {
    const executor = new ManyRows();
    const controller = new CubeController(new RemoteRun(executor));
    const v = await controller.run(at({ ...SNAPSHOT, maxRows: 3 }));
    if (isStale(v)) throw new Error('stale');
    const level = executor.queries.find((q) => !JSON.stringify(q).includes(TOTAL_ROWS_COLUMN))!;
    assert.deepEqual(limitsOf(level), [4]);
    assert.equal(v.rows.rowCount, 3);
    assert.equal(v.truncated.length, 1);
    // cut: one count says how many there are in all ("the first 3 of 5")
    assert.equal(v.totalRows, 5);
    assert.equal(executor.queries.filter((q) => JSON.stringify(q).includes(TOTAL_ROWS_COLUMN)).length, 1);
  });

  it('UNSET means no limit, as upstream', async () => {
    const executor = new ManyRows();
    const controller = new CubeController(new RemoteRun(executor));
    const v = await controller.run(at({ ...SNAPSHOT }));
    if (isStale(v)) throw new Error('stale');
    assert.deepEqual(limitsOf(executor.queries.at(-1)!), []);
    assert.equal(v.rows.rowCount, 5);
    assert.equal(v.truncated.length, 0);
  });

  it('reports nothing when the rows fit', async () => {
    const controller = new CubeController(new RemoteRun(new ManyRows()));
    const v = await controller.run(at({ ...SNAPSHOT, maxRows: 10 }));
    if (isStale(v)) throw new Error('stale');
    assert.equal(v.rows.rowCount, 5);
    assert.equal(v.truncated.length, 0);
  });
});

/**
 * A FLAT CUBE READ BY A WINDOW (docs/DEEPHAVEN_PLAN_2026_10_22.md V1): an engine that keeps a result and follows part
 * of it is asked for the rows the grid shows, never for every row; the view says where they are and how many there are.
 */
describe('a flat cube read by a window', () => {
  /** An engine of 1,000 rows, each `region` its place: a window answered from its place, a count as one row. */
  class Windowed extends FakeEngine {
    readonly name = 'windowed';
    readonly windows: ResultWindow[] = [];
    readonly whole: string[] = [];
    async answer(sql: string, epoch: number): Promise<ResultTable> {
      this.whole.push(sql);
      if (sql === 'COUNT') {
        return { columns: [{ name: TOTAL_ROWS_COLUMN, type: 'Integer', values: [1000] }], rowCount: 1, epoch, elapsedMs: 0 };
      }
      throw new Error(`asked for every row: ${sql}`);
    }
    async executeWindow(_plan: Plan, epoch: number, window: ResultWindow): Promise<WindowedResult> {
      this.windows.push(window);
      const n = Math.max(0, Math.min(window.count, 1000 - window.offset));
      const region = Array.from({ length: n }, (_, i) => `R${window.offset + i}`);
      return {
        rows: {
          columns: [
            { name: 'region', type: 'String', values: region },
            { name: 'notional', type: 'Float', values: region.map(() => 1) },
          ],
          rowCount: n,
          epoch,
          elapsedMs: 0,
        },
        offset: window.offset,
        total: 1000,
      };
    }
  }
  /** Plans a count as COUNT and any other query as ROWS. */
  class CountingPlanner extends StubPlanner {
    override async plan(query: Lambda): Promise<Plan> {
      this.queries.push(query);
      return { sql: unplanned(JSON.stringify(query).includes(TOTAL_ROWS_COLUMN) ? 'COUNT' : 'ROWS'), columns: [] };
    }
  }

  it('asks the engine for the grid\'s window, not every row, and says where its rows are', async () => {
    const engine = new Windowed();
    const controller = new CubeController(new PlanThenRun(new CountingPlanner(), engine),
      { window: () => ({ offset: 100, count: 20 }) });
    const v = await controller.run(at(SNAPSHOT));
    if (isStale(v)) throw new Error('stale');
    assert.deepEqual(engine.windows, [{ offset: 100, count: 20 }]);
    assert.deepEqual(engine.whole, []);
    assert.deepEqual(v.window, { offset: 100, total: 1000 });
    assert.equal(v.rows.rowCount, 20);
    assert.equal(v.rows.columns[0]?.values[0], 'R100');
    assert.equal(v.truncated.length, 0);
  });

  it('cuts the result at the row limit: the window past it is shorter, and the count says how many in all', async () => {
    const engine = new Windowed();
    const controller = new CubeController(new PlanThenRun(new CountingPlanner(), engine),
      { window: () => ({ offset: 490, count: 20 }) });
    const v = await controller.run(at({ ...SNAPSHOT, maxRows: 500 }));
    if (isStale(v)) throw new Error('stale');
    assert.deepEqual(v.window, { offset: 490, total: 500 });
    assert.equal(v.rows.rowCount, 10);
    assert.equal(v.rows.columns[0]?.values[9], 'R499');
    assert.equal(v.truncated.length, 1);
    assert.equal(v.totalRows, 1000);
    assert.deepEqual(engine.whole, ['COUNT']);
  });

  it('reads every row where the grid asks for no window, or the runner has none', async () => {
    const remote = new CubeController(new RemoteRun(new StubExecutor()), { window: () => ({ offset: 0, count: 5 }) });
    const r = await remote.run(at(SNAPSHOT));
    if (isStale(r)) throw new Error('stale');
    assert.equal(r.window, undefined);
    const engine = new LocalEngine();
    const planned = new CubeController(new PlanThenRun(new StubPlanner(), engine));
    const p = await planned.run(at(SNAPSHOT));
    if (isStale(p)) throw new Error('stale');
    assert.equal(p.window, undefined);
    assert.equal(new PlanThenRun(new StubPlanner(), engine).window, undefined);
  });

  it('keeps the window through a lens and a rebase, each rewriting the query it asks', async () => {
    const engine = new Windowed();
    const planner = new CountingPlanner();
    const runner = new PlanThenRun(planner, engine);
    const lens = (_q: Lambda): Lambda => fromElement('demo::Lensed').select(['region']).lambda();
    const viaLens = lensed(runner, lens).window;
    assert.ok(viaLens);
    await viaLens(Q, SNAPSHOT, { offset: 0, count: 3 });
    assert.match(toJson(planner.queries.at(-1)!), /demo::Lensed/);
    const copy = variable('copy');
    const viaRebase = rebased(runner, variable('trades'), copy).window;
    assert.ok(viaRebase);
    await viaRebase(fromElement('demo::T').select(['region']).lambda(), SNAPSHOT, { offset: 0, count: 3 });
    assert.equal(engine.windows.length, 2);
    assert.equal(lensed(new RemoteRun(new StubExecutor()), lens).window, undefined);
  });
});
