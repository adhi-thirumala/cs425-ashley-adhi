#!/usr/bin/env python3
"""Bottleneck probe: runs one RainStorm app and samples per-process CPU on the VMs while it runs.

  python3 probe.py <app> <eo|plain> [cell flags...]

Prints the run's wall time / throughput (run_bench's measurement) and, per VM, the average CPU %
of the drainstorm processes over the run (top, 1 s samples; 200% = both vCPUs).
"""

import re
import subprocess
import sys
import threading
import time
from collections import defaultdict

sys.argv, argv = sys.argv[:1], sys.argv[1:]
import run_bench as b  # noqa: E402

app, mode = argv[0], argv[1]
VMS = range(1, 11)
samples = defaultdict(lambda: defaultdict(list))
stop = threading.Event()


def sample(vm):
    p = subprocess.Popen(
        ["ssh", "-o", "BatchMode=yes", "-o", "ControlPath=/tmp/mp4-bench-%C", "-o", "ControlMaster=auto",
         "-o", "ControlPersist=1800", f"425-VM{vm}", "top -b -d 1 -w 200"],
        stdout=subprocess.PIPE, text=True)
    for line in p.stdout:
        if stop.is_set():
            break
        f = line.split()
        if len(f) >= 12 and f[0].isdigit():
            cmd, cpu = f[11], float(f[8])
            if cpu > 0 and re.match(r"(drainstorm|grep|count_by|fields|identity|dkvs|java)", cmd):
                samples[vm][cmd].append(cpu)
    p.kill()


threads = [threading.Thread(target=sample, args=(vm,), daemon=True) for vm in VMS]
for t in threads:
    t.start()
time.sleep(2)
r = b.run_rainstorm(app, 0, exactly_once=(mode == "eo"))
stop.set()
print(f"{app} {mode}: wall {r['wall_s']:.1f}s, {r['input_rows'] / r['wall_s']:.0f} lines/s in, "
      f"{r['output_rows']} out")
for vm in VMS:
    procs = {c: sum(v) / max(r["wall_s"], 1) for c, v in samples[vm].items()}
    top = sorted(procs.items(), key=lambda kv: -kv[1])[:4]
    print(f"  VM{vm}: " + ", ".join(f"{c} {p:.0f}%" for c, p in top))
