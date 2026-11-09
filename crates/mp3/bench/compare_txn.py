"""Three-way comparison: turso (3x3 min), RocksDB + own striped locks, RocksDB TransactionDB."""
import json
from collections import defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent


def load(path):
    g = defaultdict(list)
    for line in Path(path).read_text().splitlines():
        if line.strip():
            r = json.loads(line)
            g[(r["exp"], r["label"], r["clients"])].append(r)
    return g


turso = load("/home/adhi/school/cs425/mp/crates/mp3/bench/results.jsonl")
stripes = load(HERE / "results_rocks.jsonl")
txn = load(HERE / "results_rocks_txn.jsonl")


def mean(rs, field):
    return sum(r[field] for r in rs) / len(rs) if rs else float("nan")


print(f"{'exp':4} {'config':22} {'cl':>2} | {'turso':>13} | {'rocks+stripes':>15} | {'rocks TxnDB':>15} {'errs':>4} | txn/stripes")
for key in sorted(txn):
    cols = [(mean(g.get(key, []), "throughput"), mean(g.get(key, []), "mean_latency_ms")) for g in (turso, stripes, txn)]
    errs = sum(r["errors"] for r in txn[key])
    print(f"{key[0]:4} {key[1]:22} {key[2]:>2} | "
          + " | ".join(f"{t:7.0f} {l:5.2f}ms" for t, l in cols)
          + f" {errs:>4} | {cols[2][0] / cols[1][0]:5.2f}x")
