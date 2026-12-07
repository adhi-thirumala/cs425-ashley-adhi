#!/usr/bin/env python3
"""RainStorm vs Spark Structured Streaming on 425-VM1..10 (LLM-written experiment harness).

Four applications (two per dataset), each run REPS times on each system; one JSON line per run
is appended to results.jsonl. Runs already recorded are skipped, so the script can be restarted.

Systems:
  spark            Spark Structured Streaming (spark_app.py), input from HDFS, checkpointed
  rainstorm        RainStorm with exactly-once on
  rainstorm-plain  RainStorm with exactly-once off (no DKVS logging, ack on receipt)

Both run 2 stages with 3 tasks per stage: RainStorm 3 drops per stage; Spark 6 executor cores
(1 per executor), 3 input files per micro-batch (3 tasks) and 3 shuffle partitions. RainStorm's
source reads the whole dataset unthrottled (no INPUT_RATE); Spark reads the same dataset, split
into 30 files in HDFS, as fast as it can (trigger availableNow).

Metrics: wall = first input to last output. RainStorm: leader's "run started" to the last output
line in the final-stage tasks' audit trails. Spark: query start to query end.
Throughput = rows / wall, for input lines and for output tuples.
"""

import json
import os
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPS = int(sys.argv[1]) if len(sys.argv) > 1 else 3
SYSTEMS = sys.argv[2].split(",") if len(sys.argv) > 2 else ["spark", "rainstorm", "rainstorm-plain"]
MASTER = "fa26-cs425-c001.cs.illinois.edu"
ENV = ("export JAVA_HOME=/usr/lib/jvm/java-21-openjdk HADOOP_HOME=~/bigdata/hadoop-3.5.0 "
       "SPARK_HOME=~/bigdata/spark-4.3.0-bin-hadoop3; "
       "export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop PATH=$HADOOP_HOME/bin:$SPARK_HOME/bin:$PATH")
RUN_TIMEOUT = 3600

# SIZE=full (default): every row of both datasets, results.jsonl.
# SIZE=large: Chicago 2019-2024 and Seattle 2008-present, results_large.jsonl.
# SIZE=small: Chicago 2024 and Seattle 2020-2024, results_small.jsonl.
SIZE = os.environ.get("SIZE", "full")
RESULTS = HERE / {"full": "results.jsonl", "large": "results_large.jsonl", "small": "results_small.jsonl"}[SIZE]
# lines: None = counted on VM1 (`wc -l`) the first time it's needed
DATASETS = {
    "full": {
        "chicago": {"file": "chicago_full.csv", "hdfs": "/mp4/input/chicago_full", "ncols": 18, "lines": None},
        "seattle": {"file": "seattle_full.csv", "hdfs": "/mp4/input/seattle_full", "ncols": 20, "lines": None},
    },
    "large": {
        "chicago": {"file": "chicago_2019_2024.csv", "hdfs": "/mp4/input/chicago_2019_2024", "ncols": 18, "lines": 1449249},
        "seattle": {"file": "seattle_2008_2026.csv", "hdfs": "/mp4/input/seattle_2008_2026", "ncols": 20, "lines": 1576427},
    },
    "small": {
        "chicago": {"file": "chicago_2024.csv", "hdfs": "/mp4/input/chicago_2024", "ncols": 18, "lines": 259707},
        "seattle": {"file": "seattle_2020_2024.csv", "hdfs": "/mp4/input/seattle_2020_2024", "ncols": 20, "lines": 422458},
    },
}[SIZE]
APPS = {
    # name: (dataset, kind, pattern, arg)
    "C1": ("chicago", "count", "THEFT", "11"),      # count per district
    "C2": ("chicago", "fields", "STREET", "0,2,5"),  # id, date, primary type
    "S1": ("seattle", "count", "PROPERTY", "14"),   # count per neighborhood
    "S2": ("seattle", "fields", "ASSAULT", "0,3,14"),  # report number, offense date, neighborhood
}


def log(msg):
    print(time.strftime("%H:%M:%S"), msg, flush=True)


def ssh(vm, cmd, timeout=600, check=True):
    """ssh through the ews jump host, multiplexed, retrying transport failures (exit 255)."""
    for attempt in range(8):
        p = subprocess.run(
            ["ssh", "-o", "BatchMode=yes", "-o", "ControlMaster=auto",
             "-o", "ControlPath=/tmp/mp4-bench-%C", "-o", "ControlPersist=1800",
             "-o", "ServerAliveInterval=15", f"425-VM{vm}", cmd],
            capture_output=True, text=True, timeout=timeout, stdin=subprocess.DEVNULL,
        )
        if p.returncode != 255:
            if check and p.returncode != 0:
                raise RuntimeError(f"VM{vm}: {cmd[:120]!r} exited {p.returncode}: {p.stderr.strip()[-500:]}")
            return p
        log(f"ssh VM{vm} transport error (attempt {attempt + 1}): {p.stderr.strip()[-200:]}")
        time.sleep(5 * (attempt + 1))
    raise RuntimeError(f"VM{vm}: ssh kept failing")


def repl(*words, timeout=600):
    quoted = " ".join("'" + w.replace("'", "'\\''") + "'" for w in words)
    return ssh(1, "./drainstorm-repl --machine-num 1 --machines dkvs-machines.toml --eye eye.toml -- "
               + quoted, timeout=timeout).stdout.strip()


def ts(text):
    return datetime.fromisoformat(text).timestamp()


def done_keys():
    if not RESULTS.exists():
        return set()
    return {(r["system"], r["app"], r["rep"])
            for r in map(json.loads, RESULTS.read_text().splitlines()) if r.get("ok")}


def record(row):
    with RESULTS.open("a") as f:
        f.write(json.dumps(row) + "\n")


def dataset_lines(ds):
    if ds["lines"] is None:
        ds["lines"] = int(ssh(1, f"wc -l < ~/{ds['file']}").stdout)
    return ds["lines"]


def final_counts_from_lines(lines):
    """count apps emit `key,count` lines (CSV); the final count per key is the largest."""
    import csv
    final = {}
    for row in csv.reader(lines):
        if len(row) == 2:
            final[row[0]] = max(final.get(row[0], 0), int(row[1]))
    return final


def run_rainstorm(app, rep, exactly_once):
    ds_name, kind, pattern, arg = APPS[app]
    ds = DATASETS[ds_name]
    dest = f"bench_{app}_{'eo' if exactly_once else 'plain'}_{rep}_{int(time.time())}"
    stage2 = ["./count_by_column", f"{arg} --partition-column {arg} --stateful"] if kind == "count" \
        else ["./fields", arg]
    repl("terminate_run")
    leader_before = ssh(1, "ls -t ~/audit/leader_run_*.log 2>/dev/null | head -1", check=False).stdout.strip()
    words = ["RainStorm", "2", "3", "./grep", pattern, *stage2,
             "--input_src_file", ds["file"], "--dkvs_dest_file", dest]
    if exactly_once:
        words.append("--exactly_once")
    issued = time.time()
    out = repl(*words)
    if not out.startswith("started job"):
        raise RuntimeError(f"RainStorm didn't start: {out}")
    leader = ssh(1, "ls -t ~/audit/leader_run_*.log | head -1").stdout.strip()
    if leader == leader_before:
        raise RuntimeError("no new leader audit trail")
    tasks = [l.split() for l in repl("list_tasks").splitlines()[1:]]
    final_tasks = [(int(t[0]), t[3]) for t in tasks if t[2] == stage2[0]]

    deadline = time.time() + RUN_TIMEOUT
    while True:
        lines = ssh(1, f"awk '/ run started: | run ended /' {leader}").stdout.splitlines()
        if any(" run ended " in l for l in lines):
            break
        if time.time() > deadline:
            raise RuntimeError("run didn't end in time")
        time.sleep(5)
    ended_wall = time.time() - issued
    started = ts(next(l for l in lines if " run started: " in l).split()[0])
    ended = ts(next(l for l in lines if " run ended " in l).split()[0])

    last_outputs = []
    for vm, audit in final_tasks:
        t = ssh(vm, f"awk '$2==\"output\"{{t=$1}} END{{print t}}' {audit}").stdout.strip()
        if t:
            last_outputs.append(ts(t))
    last_output = max(last_outputs) if last_outputs else started

    repl("final_stage_output", dest, timeout=1200)
    output_rows = int(ssh(1, f"wc -l < ~/{dest}").stdout)
    final = None
    if kind == "count":
        final = final_counts_from_lines(ssh(1, f"cat ~/{dest}").stdout.splitlines())
    ssh(1, f"rm -f ~/{dest}")
    repl("terminate_run")
    # task audit trails of benchmark runs are large (every tuple); the leader's is kept
    for vm, audit in [(int(t[0]), t[3]) for t in tasks]:
        ssh(vm, f"rm -f {audit}", check=False)

    wall = last_output - started
    return {
        "wall_s": wall,
        "end_detected_s": ended - started,
        "command_to_end_s": ended_wall,
        "input_rows": dataset_lines(ds),
        "output_rows": output_rows,
        "final_counts": final,
    }


def run_spark(app, rep):
    ds_name, kind, pattern, arg = APPS[app]
    ds = DATASETS[ds_name]
    out = f"/mp4/out/{app}_{rep}_{int(time.time())}"
    cmd = (f"{ENV}; hdfs dfs -rm -r -f -skipTrash {out} >/dev/null 2>&1; cd ~/bigdata; "
           f"start=$(date +%s.%N); spark-submit --master spark://{MASTER}:7077 "
           "--conf spark.cores.max=6 --conf spark.executor.cores=1 --conf spark.executor.memory=1g "
           "--conf spark.driver.memory=1g --conf spark.sql.shuffle.partitions=3 "
           f"spark_app.py {kind} hdfs://{MASTER}:9000{ds['hdfs']} hdfs://{MASTER}:9000{out} "
           f"{ds['ncols']} {pattern} {arg} 3 2>spark_err.log; "
           "echo SUBMIT_WALL $(echo \"$(date +%s.%N) - $start\" | bc)")
    p = ssh(1, cmd, timeout=RUN_TIMEOUT)
    result = next((json.loads(l[len("RESULT "):]) for l in p.stdout.splitlines() if l.startswith("RESULT ")), None)
    if result is None:
        err = ssh(1, "tail -20 ~/bigdata/spark_err.log", check=False).stdout
        raise RuntimeError(f"spark run failed: {p.stdout[-500:]} {err[-1500:]}")
    submit = next(float(l.split()[1]) for l in p.stdout.splitlines() if l.startswith("SUBMIT_WALL "))
    ssh(1, f"{ENV}; hdfs dfs -rm -r -f -skipTrash {out} >/dev/null 2>&1", check=False)
    return {
        "wall_s": result["wall_s"],
        "submit_wall_s": submit,
        "input_rows": result["input_rows"],
        "output_rows": result["output_rows"],
        "batches": result["batches"],
        "final_counts": result.get("final_counts"),
    }


def main():
    done = done_keys()
    for rep in range(1, REPS + 1):
        for app in APPS:
            for system in SYSTEMS:
                if (system, app, rep) in done:
                    continue
                log(f"{system} {app} rep {rep}: starting")
                row = {"system": system, "app": app, "rep": rep, "dataset": APPS[app][0],
                       "kind": APPS[app][1], "time": time.strftime("%Y-%m-%dT%H:%M:%S")}
                try:
                    if system == "spark":
                        row.update(run_spark(app, rep))
                    else:
                        row.update(run_rainstorm(app, rep, exactly_once=(system == "rainstorm")))
                    row["ok"] = True
                    row["input_tput"] = row["input_rows"] / row["wall_s"]
                    row["output_tput"] = row["output_rows"] / row["wall_s"]
                    log(f"{system} {app} rep {rep}: {row['wall_s']:.1f}s, "
                        f"{row['input_tput']:.0f} lines/s in, {row['output_tput']:.0f} tuples/s out")
                except Exception as e:  # recorded and retried on the next invocation
                    row["ok"] = False
                    row["error"] = str(e)[-2000:]
                    log(f"{system} {app} rep {rep}: FAILED {row['error'][:300]}")
                record(row)
    log("all runs complete")


if __name__ == "__main__":
    main()
