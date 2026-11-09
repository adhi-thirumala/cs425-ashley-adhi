// RocksDB experiment figures, same plots as report.typ's Measurements section.
// Data: results_rocks.jsonl (one 60 s run per point). Compile: typst compile rocks_graphs.typ
#import "@preview/lilaq:0.6.0" as lq

#let runs = read("results_rocks.jsonl").split("\n").filter(l => l.trim() != "").map(l => json(bytes(l)))
#let t975 = (none, none, 12.706, 4.303, 3.182, 2.776, 2.571)
#let summarize(vals) = {
  let n = vals.len()
  if n == 0 { return (mean: 0.0, sd: 0.0, ci: 0.0, n: 0) }
  let mean = vals.sum() / n
  let sd = if n > 1 { calc.sqrt(vals.map(v => calc.pow(v - mean, 2)).sum() / (n - 1)) } else { 0.0 }
  let ci = if n > 1 { t975.at(n, default: 1.96) * sd / calc.sqrt(n) } else { 0.0 }
  (mean: mean, sd: sd, ci: ci, n: n)
}
#let group(exp, label, k) = runs.filter(r => r.exp == exp and r.label == label and r.clients == k)
#let stats(rs) = (
  tput: summarize(rs.map(r => r.throughput)),
  lat: summarize(rs.map(r => r.mean_latency_ms)),
)
#let cell(s, d) = if s.n == 0 [—] else [#calc.round(s.mean, digits: d)]
#let perf-configs = (
  ("Strong", "Strong", blue),
  ("Eventual-noRR R=1,W=1", "Eventual-noRR (R=1, W=1)", orange),
  ("Eventual-noRR R=2,W=2", "Eventual-noRR (R=2, W=2)", green.darken(20%)),
)
#let client-counts = (1, 2, 4, 8, 10)
#let rr-configs = (
  ("Eventual-noRR R=1,W=1", "Eventual-noRR", orange),
  ("Eventual-RR R=1,W=1", "Eventual-RR", red),
)

#set text(size: 12pt)
#set page(margin: 2.5cm)

= RocksDB storage experiment

Same workloads as the report's Measurements section (10 VMs, N = 5, 1 KiB values, 100,000 preloaded keys, one outstanding operation per client, fresh preload before every run), with the replica store switched from turso to RocksDB (branch `rocksdb-experiment`). Each point is a single 60-second run at 1, 4 and 10 clients, so there are no error bars.

== Performance
#figure(
  lq.diagram(
    width: 12cm, height: 4.6cm,
    xlabel: [Mean latency (ms)], ylabel: [Throughput (ops/s)],
    yaxis: (exponent: 0),
    legend: (position: top + right),
    ..perf-configs.map(((key, name, color)) => {
      let ks = client-counts.filter(k => group("perf", key, k).len() > 0)
      if ks.len() == 0 { return () }
      let ss = ks.map(k => stats(group("perf", key, k)))
      let xs = ss.map(s => s.lat.mean)
      let ys = ss.map(s => s.tput.mean)
      (
        lq.plot(xs, ys, color: color, label: name, mark: "o"),
        ..ks.zip(xs, ys).map(((k, x, y)) => lq.place(x, y, align: left + top,
          pad(left: 3pt, top: 1pt, text(7pt, fill: color)[#k]))),
      )
    }).flatten(),
  ),
  caption: [(Performance, RocksDB) Throughput vs mean latency; point labels are the number of concurrent clients.],
)

#figure(
  text(size: 9pt, table(
    columns: 7, inset: 3pt, align: right, stroke: 0.4pt,
    table.header(
      table.cell(rowspan: 2, align: horizon)[Clients],
      ..perf-configs.map(((_, name, _)) => table.cell(colspan: 2, align: center)[#name]),
      ..perf-configs.map(_ => ([ops/s], [ms])).flatten(),
    ),
    ..client-counts.filter(k => runs.any(r => r.exp == "perf" and r.clients == k)).map(k => (
      [#k],
      ..perf-configs.map(((key, _, _)) => {
        let s = stats(group("perf", key, k))
        (cell(s.tput, 0), cell(s.lat, 2))
      }).flatten(),
    )).flatten(),
  )),
  caption: [(Performance, RocksDB) Throughput and mean latency, single 60 s run per point.],
)

== Performance with read repair
#let rr = (
  rr-configs
    .map(((key, name, color)) => (name: name, color: color, s: stats(group("rr", key, 10))))
    .filter(r => r.s.tput.n > 0)
)
#let rr-bar(key, ylabel, d) = lq.diagram(
  width: 4.2cm, height: 3.2cm, ylabel: ylabel,
  xaxis: (ticks: rr.enumerate().map(((i, r)) => (i, r.name.replace("Eventual-", ""))), subticks: none),
  yaxis: (exponent: 0),
  xlim: (-0.6, rr.len() - 0.4), ylim: (0, calc.max(..rr.map(r => r.s.at(key).mean)) * 1.3),
  lq.bar(range(rr.len()), rr.map(r => r.s.at(key).mean), fill: rr.map(r => r.color)),
  ..rr.enumerate().map(((i, r)) => lq.place(i, r.s.at(key).mean, align: bottom,
    pad(bottom: 3pt, text(7pt)[#calc.round(r.s.at(key).mean, digits: d)]))),
)
#if rr.len() == rr-configs.len() [#figure(
  grid(columns: 2, gutter: 1.5cm,
    rr-bar("tput", [Throughput (ops/s)], 0),
    rr-bar("lat", [Mean latency (ms)], 2),
  ),
  caption: [(Performance with read repair, RocksDB) R = 1, W = 1, 10 clients, 10 hot keys; single 60 s run each.],
)]
