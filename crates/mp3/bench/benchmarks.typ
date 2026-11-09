// MP3 benchmark data (raw material for report section (c)). Compile: typst compile benchmarks.typ
// Reads results.jsonl (one line per run, written by run_bench.py) and placement.json.
#import "@preview/lilaq:0.6.0" as lq

#set page(margin: 1.6cm)
#set text(size: 9.5pt)
#show heading: set text(size: 12pt)

#let runs = read("results.jsonl").split("\n").filter(l => l.trim() != "").map(l => json(bytes(l)))
#let placement = json("placement.json")

// ---------- stats ----------
#let t975 = (none, none, 12.706, 4.303, 3.182, 2.776, 2.571)
#let summarize(vals) = {
  let n = vals.len()
  let mean = vals.sum() / n
  let sd = if n > 1 { calc.sqrt(vals.map(v => calc.pow(v - mean, 2)).sum() / (n - 1)) } else { 0.0 }
  let ci = if n > 1 { t975.at(n, default: 1.96) * sd / calc.sqrt(n) } else { 0.0 }
  (mean: mean, sd: sd, ci: ci, n: n)
}
#let op-mean(r, op) = {
  let ok = r.per_client.map(c => c.at("ok_" + op)).sum()
  let lat = r.per_client.map(c => c.at(op + "_lat_sum_us")).sum()
  if ok == 0 { 0.0 } else { lat / ok / 1000 }
}
#let group(exp, label, k) = runs.filter(r => r.exp == exp and r.label == label and r.clients == k)
#let stats(rs) = (
  tput: summarize(rs.map(r => r.throughput)),
  lat: summarize(rs.map(r => r.mean_latency_ms)),
  get: summarize(rs.map(r => op-mean(r, "get"))),
  put: summarize(rs.map(r => op-mean(r, "put"))),
  errors: rs.map(r => r.errors).sum(),
  ok: rs.map(r => r.ok).sum(),
  n: rs.len(),
)
#let fmt(s, d) = [#calc.round(s.mean, digits: d) ± #calc.round(s.sd, digits: d) (CI ±#calc.round(s.ci, digits: d))]
#let durations = runs.map(r => r.duration).dedup().map(str).join("/")

#let perf-labels = ("Strong", "Eventual-noRR R=1,W=1", "Eventual-noRR R=2,W=2")
#let rr-labels = ("Eventual-noRR R=1,W=1", "Eventual-RR R=1,W=1")
#let client-counts(exp, label) = runs.filter(r => r.exp == exp and r.label == label).map(r => r.clients).dedup().sorted()
#let colors = (blue, orange, green.darken(20%))

= MP3 benchmark data (raw material for report section (c))

== Setup
- Cluster: 10 VMs (fa26-cs425-c001…c010, 2 vCPU each), N = 5, one `dkvs` server per VM, healthy cluster (no failures).
- Clients: client _i_ runs on VM _i_ (k clients → VMs 1…k). Each client is a closed loop with one outstanding operation; all clients start at the same wall-clock instant and run for #durations s.
- Client code path: `crates/mp3/src/bin/bench.rs` calls the unmodified coordinator functions `query::get` / `query::put` (same ABD / quorum / read-repair code the REPL uses). Servers are the normal `dkvs` binary.
- Preload: 100,000 keys (`key0`…`key99999`), 1 KiB values, tag (timestamp 1, "preload"). Built offline with `bench makedb`, which writes each VM's `dkvs.db` through the real `db::Store` and places each key on exactly its 5 ring replicas (same `get_replicas` the coordinator uses). Restoring means stopping every node, copying the pristine preloaded DB onto every replica and restarting the cluster (equivalent to a mode switch, which clears all stores, plus a complete preload). The Strong runs and the first 13 Eventual R=1,W=1 runs restored once per phase; every run from 22:27 on (R=1,W=1 with 8 and 10 clients in rep 3, all R=2,W=2 and read-repair runs) restored before the run.
- Code version: replica commits with `PRAGMA synchronous = OFF` and `temp_store = MEMORY` (no fsync; acknowledged writes are in the OS page cache and survive a process crash), and coordinators reuse one gRPC channel per node. Replicas still open a turso connection per operation.
- Discarded runs: 8 runs (all R=2,W=2 of rep 1 and the first of rep 2, plus R=1,W=1 8 and 10 clients of rep 3) ran while replicas on VM2, VM3, VM8 and VM10 had stopped answering puts (turso commit wedged after cancelled in-flight puts); they were discarded and re-run on a freshly restarted cluster.
- Mode: the consistency mode is applied by the coordinator (the client process), which is where ABD, quorum sizes and read repair run; replica servers handle Get/Put identically in every mode.
- Workload: 50% get / 50% put, 1 KiB unique values (client id + sequence number prefix, seeded random tail).
  Uniform: key uniform over all 100,000 keys. Hot: 99% of ops pick one of `key0`…`key9`, 1% pick uniformly from the rest.
- Seeds: client _i_ in repetition _r_ uses seed 1000·_r_ + _i_ for every variant.
- Metrics per run: throughput = Σ over clients of successful ops / elapsed; mean latency = mean end-to-end latency of successful ops across all clients. Each point: mean over repetitions; ± = sample std dev; CI = 95% Student-t.
- Ring placement of the preloaded keys (replica copies per VM; 500,000 total, ideal 50,000 each):

#table(
  columns: 11, inset: 4pt, align: right, stroke: 0.4pt,
  [VM], ..range(1, 11).map(v => [#v]),
  [keys], ..range(1, 11).map(v => [#placement.at(str(v))]),
)

== (Performance) Strong vs Eventual-noRR
#figure(
  lq.diagram(
    width: 15cm, height: 9cm,
    title: [Throughput vs mean latency (1 KiB values, 50/50 get/put, uniform keys)],
    xlabel: [Mean latency (ms)], ylabel: [Throughput (successful ops/s)],
    legend: (position: top + left),
    ..perf-labels.enumerate().map(((i, label)) => {
      let ks = client-counts("perf", label)
      if ks.len() == 0 { return () }
      let ss = ks.map(k => stats(group("perf", label, k)))
      let xs = ss.map(s => s.lat.mean)
      let ys = ss.map(s => s.tput.mean)
      (
        lq.plot(xs, ys, xerr: ss.map(s => s.lat.sd), yerr: ss.map(s => s.tput.sd),
          color: colors.at(i), label: label, mark: "o"),
        ..ks.zip(xs, ys).map(((k, x, y)) => lq.place(x, y, align: left + top, pad(left: 4pt, top: 2pt, text(7pt, fill: colors.at(i))[#k c]))),
      )
    }).flatten(),
  ),
  caption: [One curve per configuration, one labeled point per client count (“k c” = k clients). Error bars: ±1 sample std dev in both axes.],
)

#table(
  columns: 8, inset: 4pt, align: right, stroke: 0.4pt,
  table.header([Config], [Clients], [Throughput ops/s], [Mean latency ms], [GET ms], [PUT ms], [Failed ops], [OK ops]),
  ..perf-labels.map(label => client-counts("perf", label).map(k => {
    let s = stats(group("perf", label, k))
    ([#label], [#k], fmt(s.tput, 1), fmt(s.lat, 2), fmt(s.get, 2), fmt(s.put, 2), [#s.errors], [#s.ok])
  })).flatten(),
)

#pagebreak()
== (Performance with read repair) Eventual-noRR vs Eventual-RR, R = 1, W = 1, 10 clients, hot keys
#let rr = rr-labels.filter(l => group("rr", l, 10).len() > 0).map(l => (label: l, s: stats(group("rr", l, 10))))
#let rr-bar(title, key, ylabel, d) = lq.diagram(
  width: 6.5cm, height: 6cm, title: title, ylabel: ylabel,
  xaxis: (ticks: rr.enumerate().map(((i, r)) => (i, r.label.replace(" R=1,W=1", ""))), subticks: none),
  xlim: (-0.6, rr.len() - 0.4),
  ylim: (0, auto),
  lq.bar(range(rr.len()), rr.map(r => r.s.at(key).mean), fill: (orange, red).slice(0, rr.len())),
  lq.plot(range(rr.len()), rr.map(r => r.s.at(key).mean), yerr: rr.map(r => r.s.at(key).sd),
    stroke: none, mark: none, color: black),
  ..rr.enumerate().map(((i, r)) => lq.place(i, r.s.at(key).mean + r.s.at(key).sd, align: bottom,
    pad(bottom: 10pt, text(7pt)[#calc.round(r.s.at(key).mean, digits: d) ± #calc.round(r.s.at(key).sd, digits: d)]))),
)
#if rr.len() > 0 [#figure(
  grid(columns: 2, gutter: 12pt,
    rr-bar([Throughput], "tput", [Throughput (successful ops/s)], 1),
    rr-bar([Mean latency], "lat", [Mean latency (ms)], 2),
  ),
  caption: [Mean over repetitions; error bars ±1 sample std dev.],
)]

#table(
  columns: 7, inset: 4pt, align: right, stroke: 0.4pt,
  table.header([Config], [Throughput ops/s], [Mean latency ms], [GET ms], [PUT ms], [Failed ops], [OK ops]),
  ..rr.map(r => ([#r.label], fmt(r.s.tput, 1), fmt(r.s.lat, 2), fmt(r.s.get, 2), fmt(r.s.put, 2), [#r.s.errors], [#r.s.ok])).flatten(),
)

== Raw runs
Degraded disks: VMs where 50 synchronous 4 KiB writes took > 1 s right before or after the run (healthy VMs take ≈ 0.1 s); the course VMs' shared storage degrades intermittently. Replica puts no longer fsync in this code version, so slow disks affect these runs far less than in the earlier fsync-per-put runs.
#table(
  columns: 10, inset: 4pt, align: right, stroke: 0.4pt,
  table.header([Exp], [Config], [Clients], [Rep], [Throughput ops/s], [Mean latency ms], [OK ops], [Failed ops], [GET not found], [Degraded disks (VMs)]),
  ..runs.sorted(key: r => (r.exp, r.label, r.clients, r.rep)).map(r => {
    let slow = (r.at("slow_disks_before", default: (:)).keys() + r.at("slow_disks_after", default: (:)).keys()).dedup().map(int).sorted()
    (
      [#r.exp], [#r.label], [#r.clients], [#r.rep],
      [#calc.round(r.throughput, digits: 1)], [#calc.round(r.mean_latency_ms, digits: 2)],
      [#r.ok], [#r.errors], [#r.per_client.map(c => c.not_found).sum()],
      [#if slow.len() == 0 [—] else { slow.map(str).join(", ") }],
    )
  }).flatten(),
)
