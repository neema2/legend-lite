// The compile-all benchmark on lite's WebAssembly build (README.md): model/check (parse, then compile every element
// and type-check every body) and model/elements (parse) on //wasm:planner, the very planner.Boundary members the JVM
// and the native library run.
//
//   bazel run //tools/compile-bench:wasm -- [--flavor common|pure|nodeep] [--model FILE] [--runs N]
//
// Every run reads a distinct text (the model plus a comment naming the run). Run 1 is cold (the module's prelude and
// boot layer); the rest are warm. Prints one RESULT line a run (summarize.py reads them).
import { readFileSync } from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';

// the runfiles the BUILD file names with $(rlocationpath), as tools/js/runfiles.mts finds them
function runfile(variable) {
  const root = process.env.JS_BINARY__RUNFILES ?? process.env.RUNFILES_DIR;
  const rlocationpath = process.env[variable];
  if (!root || !rlocationpath) throw new Error(`not run by Bazel: run it as bazel run //tools/compile-bench:wasm`);
  return path.join(root, rlocationpath);
}

const FLAVORS = { common: 'model-2401.pure', pure: 'model-2401-pure.pure', nodeep: 'model-2401-nodeep.pure' };
let modelPath = runfile('COMPILE_BENCH_MODEL');
let runs = 10;
const args = process.argv.slice(2);
for (let i = 0; i < args.length; i++) {
  switch (args[i]) {
    case '--flavor':
      if (!(args[i + 1] in FLAVORS)) throw new Error(`--flavor is one of ${Object.keys(FLAVORS).join(', ')}`);
      modelPath = path.join(path.dirname(modelPath), FLAVORS[args[++i]]);
      break;
    case '--model':
      modelPath = path.resolve(process.env.BUILD_WORKING_DIRECTORY ?? '.', args[++i]);
      break;
    case '--runs':
      runs = Number(args[++i]);
      break;
    default:
      throw new Error(`unknown argument ${args[i]}: [--flavor common|pure|nodeep] [--model FILE] [--runs N]`);
  }
}

const dir = runfile('COMPILE_BENCH_PLANNER');
const { load } = await import(pathToFileURL(path.join(dir, 'wasm-gc-module-runtime.js')).href);
const model = readFileSync(modelPath, 'utf8');
const now = () => process.hrtime.bigint();
const ms = (a, b) => (Number(b - a) / 1e6).toFixed(1);

console.log(`PLATFORM node=${process.version} v8=${process.versions.v8} model=${path.basename(modelPath)}`);
const t0 = now();
const teavm = await load(path.join(dir, 'classes.wasm'), {
  stackDeobfuscator: { enabled: false },
  installImports(o) {
    o.teavmConsole = o.teavmConsole || {};
    o.teavmConsole.putcharStdout = () => {};
    o.teavmConsole.putcharStderr = () => {};
  },
});
const t1 = now();
console.log(`LOAD wasm load_instantiate_ms=${ms(t0, t1)}`);

for (let r = 1; r <= runs; r++) {
  const request = JSON.stringify({ model: `${model}\n// run ${r}\n` });
  const a = now();
  const check = teavm.exports.modelCheckOrError(request);
  const b = now();
  const elements = teavm.exports.modelElementsOrError(request);
  const c = now();
  if (check !== 'OK\n{"errors":[]}') console.log(`  model/check answered: ${check.slice(0, 400)}`);
  if (!elements.startsWith('OK\n')) console.log(`  model/elements answered: ${elements.slice(0, 400)}`);
  console.log(`RESULT wasm run=${r} boundary_check_ms=${ms(a, b)} boundary_elements_ms=${ms(b, c)} ` +
      `elements_chars=${elements.length - 3}`);
}
