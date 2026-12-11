"""The compile-all benchmark on lite's native library (README.md): model/check (parse, then compile every element and
type-check every body) and model/elements (parse) on //native:compiler (libcompiler.so built by GraalVM native-image),
the very planner.Boundary members the JVM and WebAssembly run, called through ctypes as legend_lite's bindings call it.

  bazel run //tools/compile-bench:native -- [--flavor common|pure|nodeep] [--model FILE] [--runs N]

Every run reads a distinct text (the model plus a comment naming the run). Run 1 is cold (the isolate's prelude and
boot layer); the rest are warm. Prints one RESULT line a run (summarize.py reads them). `bazel run -c opt` builds the
library at -O2; the default (fastbuild) builds it at -Ob, as CI and the wheel do.
"""
import argparse
import ctypes
import json
import os
import platform
import time

from python.runfiles import runfiles

FLAVORS = {'common': 'model-2401.pure', 'pure': 'model-2401-pure.pure', 'nodeep': 'model-2401-nodeep.pure'}


def runfile(variable):
    """The runfile the BUILD file names in `variable` with $(rlocationpath)."""
    found = runfiles.Create().Rlocation(os.environ[variable])
    if found is None or not os.path.exists(found):
        raise FileNotFoundError(f'not in the runfiles: {os.environ[variable]}')
    return found


parser = argparse.ArgumentParser()
parser.add_argument('--flavor', choices=sorted(FLAVORS))
parser.add_argument('--model', help='a model file, relative to the directory bazel run was started in')
parser.add_argument('--runs', type=int, default=10)
args = parser.parse_args()

model_path = runfile('COMPILE_BENCH_MODEL')
if args.flavor:
    model_path = os.path.join(os.path.dirname(model_path), FLAVORS[args.flavor])
if args.model:
    model_path = os.path.join(os.environ.get('BUILD_WORKING_DIRECTORY', '.'), args.model)
with open(model_path, encoding='utf-8') as f:
    model = f.read()

print(f'PLATFORM python={platform.python_version()} machine={platform.machine()} '
      f'model={os.path.basename(model_path)}', flush=True)
t0 = time.perf_counter()
lib = ctypes.CDLL(runfile('COMPILE_BENCH_LIBRARY'))
lib.graal_create_isolate.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_void_p),
                                     ctypes.POINTER(ctypes.c_void_p)]
lib.lite_free.argtypes = [ctypes.c_void_p, ctypes.c_void_p]
lib.lite_free.restype = None
for name in ('lite_model_check', 'lite_model_elements'):
    fn = getattr(lib, name)
    fn.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
    fn.restype = ctypes.c_void_p
isolate, thread = ctypes.c_void_p(), ctypes.c_void_p()
if lib.graal_create_isolate(None, ctypes.byref(isolate), ctypes.byref(thread)) != 0:
    raise OSError('could not create the isolate')
t1 = time.perf_counter()
print(f'LOAD native load_isolate_ms={(t1 - t0) * 1e3:.1f}', flush=True)


def call(name, request):
    p = getattr(lib, name)(thread, request)
    try:
        return ctypes.string_at(p).decode('utf-8')
    finally:
        lib.lite_free(thread, p)


for r in range(1, args.runs + 1):
    request = json.dumps({'model': f'{model}\n// run {r}\n'}).encode('utf-8')
    a = time.perf_counter()
    check = call('lite_model_check', request)
    b = time.perf_counter()
    elements = call('lite_model_elements', request)
    c = time.perf_counter()
    if check != 'OK\n{"errors":[]}':
        print('  model/check answered: ' + check[:400])
    if not elements.startswith('OK\n'):
        print('  model/elements answered: ' + elements[:400])
    print(f'RESULT native run={r} boundary_check_ms={(b - a) * 1e3:.1f} boundary_elements_ms={(c - b) * 1e3:.1f} '
          f'elements_chars={len(elements) - 3}', flush=True)
