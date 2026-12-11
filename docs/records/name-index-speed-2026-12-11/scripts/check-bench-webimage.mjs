// RECORD (2026-12-11): check-bench.mjs for a GraalVM Web Image build (its adapter: WebImageExports.java).
//   node --experimental-wasm-exnref check-bench-webimage.mjs WEBIMAGE_DIR MODEL RUNS
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import path from 'node:path';
const [dir, modelPath, runsArg] = process.argv.slice(2);
const require = createRequire(import.meta.url);
const t0 = performance.now();
require(path.resolve(dir, 'planner.js'));
const config = new globalThis.GraalVM.Config();
config.wasm_path = path.resolve(dir, 'planner.js.wasm');
await globalThis.GraalVM.run([], config);
const call = globalThis.legendPlanner;
const loadMs = performance.now() - t0;
const model = readFileSync(modelPath, 'utf8');
const t = [];
for (let r = 1; r <= Number(runsArg); r++) {
  const req = JSON.stringify({ model: `${model}\n// run ${r}\n` });
  const a = performance.now();
  const out = call('modelCheckOrError', req, null);
  t.push(performance.now() - a);
  if (String(out) !== 'OK\n{"errors":[]}') { console.log('BAD', String(out).slice(0, 300)); process.exit(1); }
}
const warm = t.slice(1).sort((x, y) => x - y);
console.log(`load=${loadMs.toFixed(0)} cold=${t[0].toFixed(0)} warm_median=${warm[warm.length >> 1].toFixed(0)} warm_min=${warm[0].toFixed(0)} all=${t.map((x) => x.toFixed(0)).join(',')}`);
