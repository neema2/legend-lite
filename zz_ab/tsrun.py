# Runs a command, stamps each output line with seconds since start, and reports the gap between
# "Build completed successfully" and the process exit.
import subprocess, sys, time
t0 = time.monotonic()
p = subprocess.Popen(sys.argv[1:], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, bufsize=1, text=True, errors='replace')
done = None
for line in p.stdout:
    t = time.monotonic() - t0
    if 'Build completed successfully' in line or 'Build did NOT complete' in line:
        done = t
    sys.stdout.write(f"[{t:8.3f}] {line}")
rc = p.wait()
t = time.monotonic() - t0
sys.stdout.write(f"[{t:8.3f}] EXIT {rc}\n")
if done is not None:
    sys.stdout.write(f"GAP completed->exit: {t - done:.3f} s; total {t:.3f} s\n")
