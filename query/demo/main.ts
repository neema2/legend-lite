// The page: read the config (`?config=<file>`, default config.json), start legend-lite's planner
// in a worker, load each project's model, and connect where queries run:
//
//  - duckdb-wasm: DuckDB in this tab, each project's rows its Data elements' (C5) -- no server at all;
//  - warehouse:   the warehouse's DuckDB, signed in as a user (DataCube's Live plane);
//  - server:      legend-lite's server (or legend-engine), which executes and keeps saved queries.
//
// In the browser planes the tab's planner writes the SQL and one of DataCube's engines runs it,
// and saved queries stay in this browser (the same records and rules as a server's store).

import { openDuckDbInTab } from '../../engine-client/src/doors/tab-duckdb.ts';
import { dataLoaded, ProjectDoor, projectRunner } from '../../engine-client/src/doors/project-data.ts';
import { warehouseAt } from '../../engine-client/src/doors/warehouse.ts';
import type { ProjectDataSource } from '../../engine-client/src/planner-sources.ts';
import type { QueryEngine } from '../../engine-client/src/query-engine.ts';
import type { CatalogObject } from '../../engine-client/src/warehouse-session.ts';
import { connectModelHome } from '../../depot-client/src/model-home.ts';
import { loadByName, versionsOf } from '../src/app/by-name.ts';
import { AppContext, type AppConfig, type CubeRows, type LoadedProject } from '../src/app/context.ts';
import { App } from '../src/app/app.ts';
import { LiteServer, TabEngine, type Grammar, type LiteEngine, type QueryStore } from '../src/backend/engine.ts';
import { BrowserRecords, LOCAL_API, loadQueriesModule, QueryStoreClient, wasmQueryServer } from '../../query-store/src/index.ts';
import { WasmGrammar, WorkerPort } from '../../engine-client/src/legend/wasm-grammar.ts';
import { h, mount } from '../src/ui/dom.ts';

async function text(url: string): Promise<string> {
  const res = await fetch(url, { cache: 'no-cache' });
  if (!res.ok) throw new Error(`could not load ${url}: ${res.status}`);
  return res.text();
}

/**
 * The warehouse's demo data (config-warehouse.json `seed`, a whole model whose Data rows it holds): the project's own
 * Data load, as the planner makes it for the server's project plan and the tab's project database (Boundary.projectData,
 * the ONCE load, its statements a blob checked against its digest), run by the hosts' plan runner on the warehouse's
 * catalog -- the warehouse is the database here, so the tab's statements that make, point at and drop a database of the
 * project's own are not run. Each table is dropped and made again, so a reload against a running warehouse loads it
 * afresh. (Until 2026-11-12 a SQL file of its own, `trading-seed.sql`, a third copy of the rows, run line by line.)
 */
async function seed(engine: QueryEngine & { readonly databaseType: string }, planner: ProjectDataSource,
  files: readonly string[]): Promise<void> {
  const model = (await Promise.all(files.map(text))).join('\n');
  // the load asked and run through its door (doors/project-data.ts dataLoaded; 2026-11-15, the C5-T fold-in)
  await dataLoaded(engine, planner, model, `the warehouse's seed (${files.join(', ')})`);
}

/**
 * A warehouse catalog's database type, what a statement run on it is written for (Snap's count): as the warehouse
 * lists it -- or, for its own catalog (`main`) with nothing in it yet (the fixture loads after sign-in), its DuckDB.
 */
function catalogType(objects: readonly CatalogObject[], catalog: string): string {
  const listed = objects.find((o) => o.catalog === catalog)?.databaseType;
  if (listed) return listed;
  if (catalog === 'main') return 'DuckDB';
  throw new Error(`the warehouse lists nothing this user may read in its catalog ${catalog}: its database type is not known`);
}

/** Ask for the warehouse user and password (nothing is stored). */
function askSignIn(root: HTMLElement, url: string): Promise<{ user: string; password: string }> {
  return new Promise((resolve) => {
    const user = h('input', { class: 'q-input', placeholder: 'user', autocomplete: 'username' });
    const password = h('input', { class: 'q-input', type: 'password', placeholder: 'password', autocomplete: 'current-password' });
    const form = h('form', {
      style: 'display:flex; flex-direction:column; gap:8px; width:320px',
      onsubmit: (e: Event) => { e.preventDefault(); resolve({ user: user.value, password: password.value }); },
    }, user, password, h('button', { class: 'q-btn primary', type: 'submit' }, 'Sign in'));
    mount(root, h('div', { style: 'padding:40px' }, h('h2', null, 'Sign in to the warehouse'), h('p', { class: 'q-muted mono' }, url), form));
    user.focus();
  });
}

async function boot(): Promise<void> {
  const root = document.getElementById('app')!;
  const starting = (what: string): void => mount(root, h('div', { style: 'padding:40px; color:var(--text-2)' }, h('span', { class: 'q-spinner' }), ` ${what}…`));
  starting('Starting Legend Query');
  const configFile = new URLSearchParams(location.search).get('config') ?? 'config.json';
  const config = JSON.parse(await text(`./${configFile}`)) as AppConfig;
  // the page's WebAssembly: beside it, or the one copy a site serves for every app (config.json `vendor`)
  const vendor = config.vendor ?? './vendor/';
  const exec = config.execution;
  const planner = config.planner
    ? new WasmGrammar(new WorkerPort(new URL(config.planner.worker, location.href), vendor))
    : undefined;
  // a server's engine: legend-lite's own API, /api/lite/v1 (the edge program's H7, 2026-11-17)
  const server = exec.kind === 'server' ? new LiteServer(exec.engine) : undefined;
  if (!planner && !server) throw new Error('queries run in the browser, which needs the planner (config.planner)');
  const grammar: Grammar = planner ?? server!;

  // THE MODEL HOME (docs/ONE_CONNECTION_DESK_2026_10_28.md D5): every project is found there -- the site's released
  // versions (the demo's trading model) opened now, read through its Depot as any version is; the rest listed by name
  // (what Studio publishes), each loaded when opened
  if (!config.depot) throw new Error('Legend Query finds its projects in a model home: config.json names none (`depot`)');
  starting('Opening the model home');
  const home = await connectModelHome({ ...config.depot, vendor });
  const { depot } = home;
  starting('Loading the models');
  const projects: LoadedProject[] = await Promise.all(home.released.map(async (r) => {
    const loaded = await loadByName(depot, grammar, r.groupId, r.artifactId, r.versionId);
    return { ...loaded, config: { ...loaded.config, title: r.title } };
  }));
  const byName: { load: NonNullable<AppContext["byName"]>; versions: NonNullable<AppContext["versions"]> } = {
    load: (g: string, a: string, v: string) => loadByName(depot, grammar, g, a, v),
    versions: (g: string, a: string) => versionsOf(depot, g, a),
  };
  const depotProjects: AppContext["depotProjects"] = (await depot.projects()).map((p) => ({ groupId: p.groupId, artifactId: p.artifactId }));
  /** Where a project's own rows go: its database in this tab's DuckDB, once started (set below; none on the warehouse). */
  let tabProjects: AppContext['tabProjects'];

  let engine: LiteEngine;
  let cubeRows: CubeRows;
  let store: QueryStore;
  let user: string;
  if (exec.kind === 'server') {
    engine = server!;
    // the cube's rows: the server's own plan and run, through the engine
    cubeRows = { kind: 'server' };
    const client = new QueryStoreClient(exec.engine);
    store = client;
    // who saved queries belong to: the store's own user, asked of lite's store mount (the edge program's H7)
    user = await client.currentUser();
  } else {
    let runner: QueryEngine;
    /** The database the plan's statements run on, as the planner names its type: the plan's target must be of it. */
    let databaseType: string;
    if (exec.kind === 'duckdb-wasm') {
      starting('Starting DuckDB in this tab');
      const tab = await openDuckDbInTab(vendor, planner!);
      // a project opened by name brings its own rows, in a database of its own here (C5): the screens run on `runner`,
      // pointed there as it opens (AppContext.activate)
      const pointed = projectRunner(tab.engine);
      runner = pointed;
      databaseType = tab.engine.databaseType;
      tabProjects = {
        databases: new ProjectDoor({
          databaseType: tab.engine.databaseType, engine: tab.engine, connect: () => tab.connect(),
        }, planner!),
        runner: pointed,
        host: tab.engine,
      };
      user = exec.user;
    } else {
      // the warehouse's API as the one binding speaks it (vendor/warehouse/: docs/ONE_PLATFORM_PROGRAM_2026_10_12.md C3),
      // fetched while the person types
      // through its door (doors/warehouse.ts; 2026-11-15, the C5-T fold-in): signed in, what the user may read listed
      // in the same step, and the catalog opened live
      const loading = warehouseAt(new URL(`${vendor}warehouse/`, location.href).href);
      const creds = await askSignIn(root, exec.url);
      starting('Signing in');
      const door = await loading;
      const { session, objects } = await door.connect(exec.url, creds.user, creds.password);
      const catalog = exec.catalog ?? 'main';
      const warehouse = door.live(session, catalog, catalogType(objects, catalog));
      runner = warehouse;
      databaseType = warehouse.databaseType;
      user = session.principal;
      if (exec.seed?.length) {
        starting('Loading the demo data');
        await seed(warehouse, planner!, exec.seed);
      }
    }
    engine = new TabEngine(planner!, runner, databaseType);
    cubeRows = { kind: 'sql', engine: runner };
    // no server: the same API, answered in this page from this origin's IndexedDB by legend-lite's own rules (the
    // server's, compiled to WebAssembly: query-store's module at vendor/queries/, fetched at the store's first call)
    store = new QueryStoreClient(LOCAL_API, wasmQueryServer({
      load: () => loadQueriesModule(new URL(`${vendor}queries/`, location.href).href), records: new BrowserRecords(), user,
    }).fetch);
  }
  const ctx = new AppContext(config, engine, store, planner, projects, user, cubeRows);
  ctx.byName = byName.load;
  ctx.versions = byName.versions;
  ctx.depotProjects = depotProjects;
  ctx.tabProjects = tabProjects;
  // warm the planner on the first model while the person looks at the landing page
  if (planner && projects[0]) void planner.warm(projects[0].context).catch(() => undefined);
  new App(ctx, root).start();
}

boot().catch((e: unknown) => {
  const root = document.getElementById('app')!;
  mount(root, h('div', { style: 'padding:40px' },
    h('h2', null, 'Legend Query could not start'),
    h('div', { class: 'q-error-box' }, e instanceof Error ? e.message : String(e))));
});
