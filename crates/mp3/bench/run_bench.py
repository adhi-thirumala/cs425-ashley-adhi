#!/usr/bin/env python3
"""Drives the MP3 report experiments across 425-VM1..10 (LLM-written experiment harness).

Each run launches `./bench run` on VMs 1..k simultaneously (aligned start time), every client
issuing one operation at a time for DURATION seconds, and appends one JSON line per run to
results.jsonl. Already-recorded runs are skipped, so the script can be restarted after a failure.
"""

import json
import os
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HERE = Path(__file__).resolve().parent
RESULTS = HERE / "results_rocks.jsonl"
DURATION = int(sys.argv[1]) if len(sys.argv) > 1 else 180
REPS = 3
CLIENTS = [1, 2, 4, 8, 10]
VMS = range(1, 11)
KEYS = 100_000


def ssh(vm, cmd, timeout=None):
    """ssh through the EWS jump host, multiplexed, retrying transport failures (exit 255)."""
    for attempt in range(6):
        p = subprocess.run(
            ["ssh", "-o", "BatchMode=yes", "-o", "ControlMaster=auto",
             "-o", "ControlPath=/tmp/mp3-bench-%C", "-o", "ControlPersist=900",
             "-o", "ServerAliveInterval=15", f"425-VM{vm}", cmd],
            capture_output=True, text=True, timeout=timeout,
        )
        if p.returncode != 255:
            return p
        log(f"ssh VM{vm} transport error (attempt {attempt + 1}): {p.stderr.strip()[-200:]}")
        time.sleep(5 * (attempt + 1))
    return p


def on_all(vms, cmd_for, timeout=None):
    with ThreadPoolExecutor(len(list(vms))) as ex:
        return list(ex.map(lambda vm: (vm, ssh(vm, cmd_for(vm), timeout)), vms))


def log(msg):
    print(time.strftime("%H:%M:%S"), msg, flush=True)


def check_cluster():
    dead = [vm for vm, r in on_all(VMS, lambda vm: "pgrep -x dkvs") if r.returncode != 0]
    if dead:
        raise SystemExit(f"dkvs not running on VMs {dead}; aborting")


def truncate_logs():
    # replicas log every request; keep disk usage bounded between runs
    on_all(VMS, lambda vm: f": > ~/machine.{vm}.log")


def slow_disk_vms():
    """VMs whose disk is currently degraded: 50 synchronous 4 KiB writes take ~0.1 s on a healthy
    VM but several seconds when the shared storage backend is struggling (seen on VM3/9/10)."""
    res = on_all(VMS, lambda vm: "s=$(date +%s.%N); dd if=/dev/zero of=/tmp/ddtest bs=4k count=50 "
                                 "oflag=dsync 2>/dev/null; e=$(date +%s.%N); rm -f /tmp/ddtest; "
                                 "echo \"$e - $s\" | bc")
    return {vm: float(p.stdout) for vm, p in res if p.stdout.strip() and float(p.stdout) > 1.0}


def restore_preload():
    """Replace every node's store with the pristine preloaded DB built by `bench makedb`
    (uploaded to ~/preload/), then restart the cluster. Equivalent to a mode switch (which
    clears all stores) followed by preloading 100k keys onto all of their replicas."""
    t0 = time.time()
    # io_uring_disabled resets to 2 on every VM reboot and dkvs's Store hardcodes io_uring
    on_all(VMS, lambda vm: "echo npre442 | sudo -S -p '' sysctl -q kernel.io_uring_disabled=0; "
                           "pkill -x dkvs; while pgrep -x dkvs >/dev/null; do sleep 0.2; done; "
                           f"rm -rf ~/dkvs.db ~/dkvs.db-*; cp -r ~/preload-rocks/dkvs.db ~/dkvs.db; : > ~/machine.{vm}.log")
    scripts = HERE.parent.parent.parent / "scripts"
    # run_mp.sh calls plain `ssh`; shim it onto the same multiplexed connections so a burst of
    # fresh sessions through the EWS jump host does not get dropped
    shim = Path("/tmp/mp3-bench-shim")
    shim.mkdir(exist_ok=True)
    (shim / "ssh").write_text("#!/bin/sh\nexec /usr/bin/ssh -o ControlMaster=auto "
                              "-o ControlPath=/tmp/mp3-bench-%C -o ControlPersist=900 \"$@\"\n")
    (shim / "ssh").chmod(0o755)
    env = {**os.environ, "PATH": f"{shim}:{os.environ['PATH']}"}

    def start(vm):
        # run_mp.sh exits 0 even when its ssh fails, so verify the process actually came up
        for attempt in range(5):
            subprocess.run(["./run_mp.sh", str(vm)], cwd=scripts, capture_output=True, env=env)
            time.sleep(2)
            if ssh(vm, "pgrep -x dkvs").returncode == 0:
                return
            time.sleep(5 * (attempt + 1))
        raise SystemExit(f"could not start dkvs on VM{vm}")

    start(1)
    time.sleep(3)
    with ThreadPoolExecutor(9) as ex:
        list(ex.map(start, range(2, 11)))
    time.sleep(10)  # let membership converge
    check_cluster()
    log(f"restored preloaded stores and restarted cluster in {time.time()-t0:.0f}s")


def done_set():
    if not RESULTS.exists():
        return set()
    return {json.loads(l)["id"] for l in RESULTS.read_text().splitlines() if l.strip()}


def run(exp, label, mode, r, w, workload, k, rep):
    # no gating: record which VMs had a degraded disk right before/after the run so slow numbers
    # can be explained in the report
    before = slow_disk_vms()
    rec = measure(exp, label, mode, r, w, workload, k, rep)
    after = slow_disk_vms()
    rec["slow_disks_before"] = {str(k): v for k, v in before.items()}
    rec["slow_disks_after"] = {str(k): v for k, v in after.items()}
    with RESULTS.open("a") as f:
        f.write(json.dumps(rec) + "\n")
    slow = sorted(set(before) | set(after))
    log(f"{rec['id']}: {rec['throughput']:.1f} ops/s, {rec['mean_latency_ms']:.2f} ms mean, "
        f"{rec['errors']} errors" + (f", degraded disks on VMs {slow}" if slow else ""))


def measure(exp, label, mode, r, w, workload, k, rep):
    run_id = f"{exp}|{label}|{k}|{rep}"
    check_cluster()
    truncate_logs()
    start_at = int(time.time() * 1000) + 10000
    clients = list(range(1, k + 1))
    # clients run detached on the VMs so a dropped ssh session cannot kill a measurement
    on_all(clients, lambda vm: (
        f"rm -f ~/bench_out.json ~/bench_err.txt; nohup ./bench run --mode {mode} --r {r} --w {w} "
        f"--workload {workload} --keys {KEYS} --client-id {vm} --seed {1000*rep + vm} "
        f"--duration {DURATION} --start-at {start_at} > ~/bench_out.json 2> ~/bench_err.txt < /dev/null &"
    ))
    time.sleep(DURATION + 8)
    while any(p.returncode == 0 for _, p in on_all(clients, lambda vm: "pgrep -x bench")):
        time.sleep(5)
    stats = []
    for vm, p in on_all(clients, lambda vm: "cat ~/bench_out.json; cat ~/bench_err.txt >&2"):
        if not p.stdout.strip():
            raise SystemExit(f"client on VM{vm} produced no result: {p.stderr[-1000:]}")
        stats.append(json.loads(p.stdout.strip().splitlines()[-1]))
    ok = sum(s["ok_get"] + s["ok_put"] for s in stats)
    err = sum(s["err_get"] + s["err_put"] for s in stats)
    tput = sum((s["ok_get"] + s["ok_put"]) / s["elapsed"] for s in stats)
    mean_ms = sum(s["lat_sum_us"] for s in stats) / max(ok, 1) / 1000
    rec = dict(id=run_id, exp=exp, label=label, mode=mode, r=r, w=w, workload=workload,
               clients=k, rep=rep, duration=DURATION, throughput=tput, mean_latency_ms=mean_ms,
               ok=ok, errors=err, per_client=stats, finished=time.time())
    return rec


PHASES = [
    # [(exp, label, client mode, r, w, workload, client counts)]; each phase starts from a fresh preload
    [("perf", "Strong", "strong", 1, 1, "uniform", CLIENTS)],
    [
        ("perf", "Eventual-noRR R=1,W=1", "eventual", 1, 1, "uniform", CLIENTS),
        ("perf", "Eventual-noRR R=2,W=2", "eventual", 2, 2, "uniform", CLIENTS),
    ],
    [("rr", "Eventual-noRR R=1,W=1", "eventual", 1, 1, "hot", [10])],
    [("rr", "Eventual-RR R=1,W=1", "eventual-rr", 1, 1, "hot", [10])],
]


def main():
    done = done_set()
    for configs in PHASES:
        todo = [(c, k, rep) for c in configs for rep in range(1, REPS + 1) for k in c[6]
                if f"{c[0]}|{c[1]}|{k}|{rep}" not in done]
        if not todo:
            continue
        for (exp, label, mode, r, w, workload, _), k, rep in todo:
            # fresh stores + restarted servers before every run: a replica whose put path wedges
            # (puts received, never answered) must not leak into the next measurement
            restore_preload()
            run(exp, label, mode, r, w, workload, k, rep)
    log("all runs complete")


if __name__ == "__main__":
    main()
