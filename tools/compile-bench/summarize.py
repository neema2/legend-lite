"""Summarize the compile-all benchmark's output files (README.md): for each file and metric, run 1 (cold), then the
median and the minimum of the warm runs (2 to N). Reads the RESULT lines every runner prints, and legend-pure's
phases={...}; echoes the PLATFORM and LOAD lines.

  python3 tools/compile-bench/summarize.py results/*.txt
"""
import os
import re
import statistics
import sys


def summarize(path):
    runs, extra = {}, []
    with open(path, encoding='utf-8', errors='replace') as f:
        for line in f:
            if line.startswith(('PLATFORM', 'LOAD')):
                extra.append(line.strip())
            if not line.startswith('RESULT'):
                continue
            run = int(re.search(r'run=(\d+)', line).group(1))
            values = {k: float(v) for k, v in re.findall(r'(\w+_ms)=([0-9.]+)', line)}
            phases = re.search(r'phases=\{(.*)\}', line)
            if phases:
                for k, v in re.findall(r'([^,=]+)=([0-9.E-]+)', phases.group(1)):
                    values['phase:' + k.strip()] = values.get('phase:' + k.strip(), 0) + float(v)
            runs[run] = values
    print(f'\n### {os.path.basename(path)}')
    for e in extra:
        print('  ' + e)
    if not runs:
        print('  (no RESULT lines)')
        return

    def fmt(x):
        return '-' if x is None else f'{x:,.0f}' if x >= 100 else f'{x:,.1f}'

    print(f'  {"metric":44s} {"cold run 1":>12s} {"warm median":>12s} {"warm min":>10s}  n')
    for k in sorted({k for v in runs.values() for k in v}):
        warm = [runs[r][k] for r in sorted(runs) if r > 1 and k in runs[r]]
        median, least = (statistics.median(warm), min(warm)) if warm else (None, None)
        print(f'  {k:44s} {fmt(runs.get(1, {}).get(k)):>12s} {fmt(median):>12s} {fmt(least):>10s}  {len(warm)}')


if __name__ == '__main__':
    if len(sys.argv) < 2:
        sys.exit('usage: summarize.py FILE...')
    for p in sys.argv[1:]:
        summarize(p)
