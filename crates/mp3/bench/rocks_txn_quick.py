"""Quick RocksDB experiment: one 60 s run per point, fresh preload + restart before each."""
import sys

sys.path.insert(0, "/home/adhi/school/cs425/mp-rocksdb/crates/mp3/bench")
import run_bench as b  # noqa: E402

b.DURATION = 60
from pathlib import Path
b.RESULTS = Path(b.HERE) / "results_rocks_txn.jsonl"
POINTS = [
    ("perf", "Strong", "strong", 1, 1, "uniform", k) for k in (1, 4, 10)
] + [
    ("perf", "Eventual-noRR R=1,W=1", "eventual", 1, 1, "uniform", k) for k in (1, 4, 10)
] + [
    ("perf", "Eventual-noRR R=2,W=2", "eventual", 2, 2, "uniform", k) for k in (1, 4, 10)
] + [
    ("rr", "Eventual-noRR R=1,W=1", "eventual", 1, 1, "hot", 10),
    ("rr", "Eventual-RR R=1,W=1", "eventual-rr", 1, 1, "hot", 10),
]

done = b.done_set()
for exp, label, mode, r, w, workload, k in POINTS:
    if f"{exp}|{label}|{k}|1" in done:
        continue
    b.restore_preload()
    b.run(exp, label, mode, r, w, workload, k, 1)
b.log("rocks txn experiment complete")
