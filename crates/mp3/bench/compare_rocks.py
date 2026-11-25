import json
from collections import defaultdict

def load(path):
    g = defaultdict(list)
    for l in open(path):
        if l.strip():
            r = json.loads(l)
            g[(r["exp"], r["label"], r["clients"])].append(r)
    return g

turso = load("/home/adhi/school/cs425/mp/crates/mp3/bench/results.jsonl")
rocks = load("/home/adhi/school/cs425/mp-rocksdb/crates/mp3/bench/results_rocks.jsonl")
mean = lambda rs, f: sum(r[f] for r in rs) / len(rs)
print(f"{'exp':4} {'config':24} {'cl':>2} | {'turso ops/s':>11} {'ms':>6} | {'rocks ops/s':>11} {'ms':>6} {'errs':>4} | speedup")
for key in sorted(rocks):
    t, r = turso.get(key, []), rocks[key]
    tt = mean(t, "throughput") if t else float("nan")
    tl = mean(t, "mean_latency_ms") if t else float("nan")
    rt, rl = mean(r, "throughput"), mean(r, "mean_latency_ms")
    errs = sum(x["errors"] for x in r)
    print(f"{key[0]:4} {key[1]:24} {key[2]:>2} | {tt:11.1f} {tl:6.2f} | {rt:11.1f} {rl:6.2f} {errs:>4} | {rt / tt:5.1f}x")
