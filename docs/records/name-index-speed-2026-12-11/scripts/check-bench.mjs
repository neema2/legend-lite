// RECORD (2026-12-11): a TeaVM build's model/check, timed: load, run 1 (cold), the median of the rest (warm).
//   node --experimental-wasm-exnref check-bench.mjs PLANNER_DIR MODEL RUNS
import { readFileSync } from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
const [dir, modelPath, runsArg] = process.argv.slice(2);
const t0 = performance.now();
const { load } = await import(pathToFileURL(path.join(dir, 'wasm-gc-module-runtime.js')).href);
const model = readFileSync(modelPath, 'utf8');
const teavm = await load(path.join(dir, 'classes.wasm'), { stackDeobfuscator: { enabled: false },
  installImports(o) { o.teavmConsole = o.teavmConsole || {}; o.teavmConsole.putcharStdout = () => {}; o.teavmConsole.putcharStderr = () => {}; } });
const loadMs = performance.now() - t0;
const t = [];
for (let r = 1; r <= Number(runsArg); r++) {
  const req = JSON.stringify({ model: `${model}\n// run ${r}\n` });
  const a = performance.now();
  const out = teavm.exports.modelCheckOrError(req);
  t.push(performance.now() - a);
  if (out !== 'OK\n{"errors":[]}') { console.log('BAD', out.slice(0, 200)); process.exit(1); }
}
const warm = t.slice(1).sort((x, y) => x - y);
console.log(`load=${loadMs.toFixed(0)} cold=${t[0].toFixed(0)} warm_median=${warm[warm.length >> 1].toFixed(0)} warm_min=${warm[0].toFixed(0)} all=${t.map((x) => x.toFixed(0)).join(',')}`);
