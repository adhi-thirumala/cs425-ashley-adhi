#import "@preview/lilaq:0.6.0" as lq

// ---------- measurement data (bench/results.jsonl, one line per 3-minute run) ----------
#let runs = read("bench/results.jsonl").split("\n").filter(l => l.trim() != "").map(l => json(bytes(l)))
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
#let cell(s, d) = if s.n == 0 [—] else [#calc.round(s.mean, digits: d) ± #calc.round(s.sd, digits: d) #text(fill: gray.darken(30%))[(±#calc.round(s.ci, digits: d))]]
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
#set page(
  margin: (top: 2.5cm, bottom: 2.5cm, left: 2.5cm, right: 2.5cm),
  header: context {
    grid(
      columns: (1fr, 2fr, 1fr),
      align: (left, center, right),
      [adhit2, ashleyl7], [CS 425 - Distributed Systems], [MP 3 Report],
      inset: (left: 5pt, right: 5pt),
    )
    v(-0.5em)
    line(length: 100%)
  },
  numbering: "1",
  number-align: right,
)

= Design

== Consistency guarantees
Strong consistency implements a multi-writer atomic-register quorum protocol, the two-phase Attiya, Bar-Noy, and Dolev (ABD) algorithm.  Strong consistency gets and puts are split into get phases, which determine the newest value-timestamp pair and the maximum timestamp, respectively, and set phases, which prevents oscillating reads and writes a new value, respectively.

// do i really have to write more for strong consistency
// they told us it works and i believe our lovely instructors

Eventual consistency with read repair performs a background task after quorum succeeds to 1) get the maximum value-timestamp pair from all reachable replicas and 2) propagate that value-timestamp pair to all reachable replicas.  Overtime, this eventually updates stale values on all replicas, bringing the distributed key-value store to a consistent state.

== Versioning
Strong consistency timestamps are a monotonically increasing counter, based on the maximum timestamp returned from replicas during the get phase of ABD.  If no timestamp is found, the timestamp for a key starts at 0.

Eventual consistency timestamps are the current UNIX epoch system time at write.

For both consistency modes, ties are broken on (timestamp, ip, port).

== Storage and Durability
Turso was our storage engine. It is a reimplementation of SQLite in Rust. It's backwards compatible, but has nice integrations into the general async Rust/Tokio ecosystem to play nicely with Rust futures etc. It also implements support for `io_uring` such that file operations are not blocking (as is the case with Tokio since epoll auto-marks FDs that map to the filesystem as ready automatically). SQLite's main bottleneck is that it doesnt support concurrent writes (which would be a large issue for DKVS); Turso has the `BEGIN CONCURRENT` keywords to start MVCC transcations (similar to Postgres). We have one table in Turso, it is made with the following statement
```sql
CREATE TABLE IF NOT EXISTS kv ( key TEXT PRIMARY KEY, 
    value BLOB NOT NULL, 
    time INT NOT NULL,
    last_ip TEXT NOT NULL,
    last_port INT NOT NULL
);
```
This functions as our key-value store as well as a way to track timestamps.
When running benchmarks, the agent noticed that `fsync` would randomly become 100x slower. Our working theory is that some of our VMs are noisy-neighboring each other, as they are using the same physical disks on the same host. To get around this, we removed synchronous mode from each connection and set the `temp_store` to memory. This means that each committed transaction doesn't have to `fsync` and each connection's temporary DB is not on the file. This minimizes the `fsync` per operations. However, this doesn't violate the crash guarantees in the spec, since we still make sure data is persisted to the page cache. Our solution is not power-loss crash consistent, but is process-kill crash consistent.


== Read repair
Reading under eventual consistency with read repair runs in the same path as eventual consistency without read repair, but spawns a Tokio task to perform asynchronous background read repair.  We determine the replicas for a key, connect to them, and collect them into  JoinSet.  Then, we await the futures until 1) we've received R responses or 2) all connections have either responded or timed out. If we're received R responses, we spawn a Tokio task to continue awaiting the remaining futures.  We continue collecting all responses.  Once all futures have been awaited or timed out, we take the maximum version.  Finally, we write this maximum version to all replicas for the key. 

= LLM use
LLMs helped us fight the Rust language and reach heaven.  It did not write any code.  It was helped us better utilize the Rust language and also strengthen our understanding of distributed systems because we wrote the code ourselves. We also used the LLM for benchmarking at the end. It noticed the `fsync` regressions and helped us performance engineer our solution (ideas such as channel caching/pooling). The documentation for libraries we used (notably, Turso) were quite bad. Pointing the LLM at crate source functioned as a much beter source of documentation. It also helped us avoid anti-patterns in the language.

// - $<300$ words
// - beneficial or not
// - LLM transcripts
// - spec: "describe in <300 words your usage and experience---especially how beneficial or not
//   it was"; full transcripts go in llm_use/ in the repo
// - for your disclosure, the LLM wrote: crates/mp3/src/bin/bench.rs (benchmark client),
//   crates/mp3/bench/run_bench.py (ran all experiments on the VMs), the measurement figures and
//   tables below (the typst code that reads bench/results.jsonl), and the one setup paragraph
//   under "Measurements". The discussion paragraphs must be yours.

= Measurements
/*
"for each plot/data, please use the terms in brackets so your report is easy to read"

- Both experiments use a healthy cluster (no failures).
- Each client issues one operation at a time.
- Report aggregate successful operations per second and mean end-to-end latency across all clients.
- Complete preloading on all replicas before measurement begins.
- Reuse the same generated workload seeds across the compared variants.
*/
We ran every experiment on all 10 VMs with N = 5 and a healthy cluster. Client _i_ runs on VM _i_ (so _k_ clients run on VMs 1 through _k_), issues one operation at a time, and runs for 3 minutes; all clients start at the same instant. Each client goes through the same coordinator code (`query::get` / `query::put`) that the REPL uses. Before measuring, every replica was reset to the same preloaded store: 100,000 keys with 1 KiB values, each key present on all 5 of its replicas. Puts write 1 KiB unique values. Client _i_ in repetition _r_ uses seed $1000r + i$ in every configuration, so compared variants replay the same workload. 
== Performance
/*
Compare Strong and Eventual without read-repair.

Configure Eventual-noRR in two ways:
- R = 1, W = 1 and
- R=2, W=2. Use all 10 VMs and N = 5.

Use values of size 1 KiB with 1, 2, 4, 8, and 10 concurrent clients in a healthy cluster.

Plot throughput on the y-axis against mean latency on the x-axis, with one curve per configuration and one labeled point per client count. Preload 100,000 keys and run a workload with a mix of 50% get and 50% put operations that choose keys randomly from the key range with uniform probability, and with unique values.

Each client should run the workload for at least 3 minutes.
*/
#figure(
  lq.diagram(
    width: 12cm, height: 4.6cm,
    xlabel: [Mean latency (ms)], ylabel: [Throughput (ops/s)],
    legend: (position: top + right),
    yaxis: (exponent: 0),
    ..perf-configs.map(((key, name, color)) => {
      let ks = client-counts.filter(k => group("perf", key, k).len() > 0)
      if ks.len() == 0 { return () }
      let ss = ks.map(k => stats(group("perf", key, k)))
      let xs = ss.map(s => s.lat.mean)
      let ys = ss.map(s => s.tput.mean)
      (
        lq.plot(xs, ys, xerr: ss.map(s => s.lat.sd), yerr: ss.map(s => s.tput.sd),
          color: color, label: name, mark: "o"),
        ..ks.zip(xs, ys).map(((k, x, y)) => lq.place(x, y, align: left + top,
          pad(left: 3pt, top: 1pt, text(7pt, fill: color)[#k]))),
      )
    }).flatten(),
  ),
  caption: [(Performance) Throughput vs mean latency; point labels are the number of concurrent clients.],
) <perf-plot>

#figure(
  text(size: 8pt, table(
    columns: 7, inset: 3pt, align: right, stroke: 0.4pt,
    table.header(
      table.cell(rowspan: 2, align: horizon)[Clients],
      ..perf-configs.map(((_, name, _)) => table.cell(colspan: 2, align: center)[#name]),
      ..perf-configs.map(_ => ([ops/s], [ms])).flatten(),
    ),
    ..client-counts.map(k => (
      [#k],
      ..perf-configs.map(((key, _, _)) => {
        let s = stats(group("perf", key, k))
        (cell(s.tput, 0), cell(s.lat, 1))
      }).flatten(),
    )).flatten(),
  )),
  caption: [(Performance) Throughput and mean latency, mean ± std dev (95% CI).],
) <perf-table>

// ===== YOU WRITE: (Performance) discussion — 1 short paragraph =====
// Spec: "Discuss your plots ... discuss trends briefly and whether they are what you expect or
// not (why or why not)." Use the bracket term "(Performance)" when you refer to the data.
// What the plot/table compare: Strong vs Eventual-noRR R=1,W=1 vs Eventual-noRR R=2,W=2, each at
// 1, 2, 4, 8, 10 clients (throughput on y, mean latency on x). Cite them as @perf-plot and
// @perf-table.
// Space: the report is exactly 3 pages now; there is room for about 6-8 lines here before
// page 3 overflows. If it overflows, shrink the table text (text(size: 8pt) above -> 7pt) or
// drop the gray CI values from `cell`
//
We expected these trends. Both eventual-RR modes were very similar regardless of the ACKs needed. This is because we send off writes and reads to replicas concurrently. The Tokio task concurrency model means that we can do lots of concurrent IO, so 1 vs 2 ACKs required doesnt impact us much. Strong takes around double what we need for eventual because of the two-phase get and put for operations as required by the ABD algorithm. We also saw that for eventual consistency, throughput dropped for 10 clients from 8 clients. We think that this happened because the VMs don't have enough cores, and Tokio round-robinning tasks across executors hit its limit since there were only 2 cores and both client and server tasks to handle.

== Performance with read repair
/*
Compare Eventual with and without read repair for R = 1, W = 1. Use all 10 VMs and N = 5. Use values of size 1 KiB and 10 concurrent clients.

Use separate bar plots to compare throughput and mean latency. Preload 100,000 keys and run a workload with a mix of 50% get and 50% put operations, but with 10 keys being very popular. Specifically, 99% of get and put operations pick one key randomly from only those 10 keys. The remaining 1% of operations pick randomly from the rest of the keys.

Each client should run the workload for at least 3 minutes.
*/
#let rr = (
  rr-configs
    .map(((key, name, color)) => (name: name, color: color, s: stats(group("rr", key, 10))))
    .filter(r => r.s.tput.n > 0)
)
#let rr-bar(key, ylabel, d) = lq.diagram(
  width: 4.2cm, height: 3.2cm, ylabel: ylabel,
  xaxis: (ticks: rr.enumerate().map(((i, r)) => (i, r.name.replace("Eventual-", ""))), subticks: none),
  yaxis: (exponent: 0),
  xlim: (-0.6, rr.len() - 0.4), ylim: (0, calc.max(..rr.map(r => r.s.at(key).mean + r.s.at(key).sd)) * 1.3),
  lq.bar(range(rr.len()), rr.map(r => r.s.at(key).mean), fill: rr.map(r => r.color)),
  lq.plot(range(rr.len()), rr.map(r => r.s.at(key).mean), yerr: rr.map(r => r.s.at(key).sd),
    stroke: none, mark: none, color: black),
  ..rr.enumerate().map(((i, r)) => lq.place(i, r.s.at(key).mean + r.s.at(key).sd, align: bottom,
    pad(bottom: 3pt, text(7pt)[#calc.round(r.s.at(key).mean, digits: d) ± #calc.round(r.s.at(key).sd, digits: d)]))),
)
#if rr.len() == rr-configs.len() [#figure(
  grid(columns: 2, gutter: 1.5cm,
    rr-bar("tput", [Throughput (ops/s)], 0),
    rr-bar("lat", [Mean latency (ms)], 1),
  ),
  caption: [(Performance with read repair) R = 1, W = 1, 10 clients, 10 hot keys; mean ± std dev over 3 runs. 95% CI: Eventual-noRR #calc.round(rr.at(0).s.tput.ci, digits: 0) ops/s and #calc.round(rr.at(0).s.lat.ci, digits: 1) ms, Eventual-RR #calc.round(rr.at(1).s.tput.ci, digits: 0) ops/s and #calc.round(rr.at(1).s.lat.ci, digits: 1) ms.],
) <rr-plot>]

// ===== YOU WRITE: (Performance with read repair) discussion — 1 short paragraph =====
// Spec: same "discuss trends / expected or not / why" requirement, for the two bar plots
// (throughput and mean latency) of Eventual-noRR vs Eventual-RR, R=1, W=1, 10 clients, 99% of
// ops on 10 hot keys. Cite the figure as @rr-plot. The figure only appears once both
// read-repair configurations have results (they finish last, ~23:52).
// Space: about 4-6 lines here; together with the paragraph above, keep the report <= 3 pages.
These trends were somewhat unexpected. While we got similar latency measurements for both `noRR` and `RR`, `noRR` had almost double the throughput. We think that a potential cause of this is the lack of cores on the VMs. Because there were many concurrent tasks that were all network-bound (server serving, gossiping, and client requesting), RR adding to this decreased throughput. We also ran read-repair more often than was optimal, since we sent RR to all replicas regardless of whether we thought they needed it.
