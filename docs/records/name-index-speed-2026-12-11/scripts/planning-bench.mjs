// RECORD (2026-12-11): node --experimental-wasm-exnref planning-bench.mjs teavm|webimage BUILD_DIR CORPUS_DIR PASSES
// Plans wasm/corpus's 69 queries (parse, then plan, as wasm/differential.mjs does) PASSES times; prints load, the first
// plan, each pass's total, and a hash of the answers so two builds can be checked to agree.
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { createHash } from 'node:crypto';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
const [kind, dir, corpus, passesArg] = process.argv.slice(2);
const RUNTIME = 'trades::RT';
const model = readFileSync(path.join(corpus, 'model.pure'), 'utf8');
const queries = readFileSync(path.join(corpus, 'queries.tsv'), 'utf8').split('\n').filter((l) => l !== '')
  .map((l) => [l.slice(0, l.indexOf('\t')), l.slice(l.indexOf('\t') + 1)]);
const t0 = performance.now();
let call;
if (kind === 'teavm') {
  const { load } = await import(pathToFileURL(path.join(dir, 'wasm-gc-module-runtime.js')).href);
  const m = await load(path.join(dir, 'classes.wasm'), { stackDeobfuscator: { enabled: false },
    installImports(o) { o.teavmConsole = o.teavmConsole || {}; o.teavmConsole.putcharStdout = () => {}; o.teavmConsole.putcharStderr = () => {}; } });
  call = (n, a) => m.exports[n](a);
} else {
  const require = createRequire(import.meta.url);
  require(path.resolve(dir, 'planner.js'));
  const config = new globalThis.GraalVM.Config();
  config.wasm_path = path.resolve(dir, 'planner.js.wasm');
  await globalThis.GraalVM.run([], config);
  const f = globalThis.legendPlanner;
  call = (n, a) => String(f(n, a, null));
}
const loadMs = performance.now() - t0;
function plan(text) {
  const parsed = call('queryParseOrError', JSON.stringify({ text }));
  if (!parsed.startsWith('OK\n')) return parsed;
  const query = parsed.slice('OK\n{"query":'.length, -1);
  return call('queryPlanOrError', `{"model":${JSON.stringify(model)},"query":${query},"runtime":${JSON.stringify(RUNTIME)}}`);
}
let first = 0;
const passes = [];
let hash = '';
for (let p = 0; p < Number(passesArg); p++) {
  const h = createHash('sha256');
  const a = performance.now();
  for (const [n, q] of queries) {
    const b = performance.now();
    const out = plan(q);
    if (p === 0 && first === 0) first = performance.now() - b;
    h.update(n + '\0' + out + '\0');
  }
  passes.push(performance.now() - a);
  const d = h.digest('hex').slice(0, 16);
  if (hash && d !== hash) { console.log('ANSWERS DIFFER BETWEEN PASSES'); process.exit(1); }
  hash = d;
}
const warm = passes.slice(1).sort((x, y) => x - y);
console.log(`${kind} load=${loadMs.toFixed(0)} first_plan=${first.toFixed(0)} pass1=${passes[0].toFixed(0)} warm_pass_median=${warm[warm.length >> 1].toFixed(0)} warm_min=${warm[0].toFixed(0)} plans=${queries.length} answers=${hash}`);
