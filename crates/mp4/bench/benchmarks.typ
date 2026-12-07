// MP4 benchmark data (raw material for report section (d)). Compile: typst compile benchmarks.typ
// Reads results.jsonl (one line per run, written by run_bench.py).
#import "plots.typ": *

#set page(margin: 1.6cm)
#set text(size: 9.5pt)
#show heading: set text(size: 12pt)

#let runs = parse-runs(read("results.jsonl"))
#let failed = read("results.jsonl").split("\n").filter(l => l.trim() != "").map(l => json(bytes(l))).filter(r => not r.ok)
#let small = parse-runs(read("results_small.jsonl"))
#let large = parse-runs(read("results_large.jsonl"))

= MP4 benchmark data: RainStorm vs Spark Structured Streaming

== Setup
- Cluster: 10 VMs (fa26-cs425-c001…c010; 2 vCPU, 5.5 GiB RAM each).
- Datasets: every row of both, the same file for both systems (downloaded through each portal's SODA API as CSV):
  - Chicago: City of Chicago "Crimes - 2001 to Present" (#link("https://data.cityofchicago.org/Public-Safety/Crimes-2001-to-Present/ijzp-q8t2")), all incidents 2001 to Dec 2026, 8,693,257 rows + header, 18 columns (the `location` column dropped: it holds line breaks, and RainStorm's source reads one tuple per line; latitude/longitude keep the same information), 1.7 GB.
  - Seattle: Seattle Police Department "SPD Crime Data: 2008-Present" (#link("https://data.seattle.gov/Public-Safety/SPD-Crime-Data-2008-Present/tazs-3rd5")), all 1,579,407 offenses + header, 20 columns, 392 MB.
- Applications (2 stages each, 3 tasks per stage):
#table(
  columns: 3, inset: 4pt, stroke: 0.4pt,
  table.header([App], [Dataset], [Stages]),
  ..apps.map(a => ([#a.id], [#a.dataset], a.desc)).flatten(),
)
- RainStorm: source on VM1 reads the CSV from local disk unthrottled (no INPUT_RATE); 3 `grep` + 3 `count_by_column`/`fields` drops placed round-robin on VMs 2–7; final output stored in DKVS (N = 3, R = 2, W = 2, strong consistency). Tuples move in batches (source: 512 lines per message, at most 16,384 unacked; DKVS log/output writes: up to 1,024 tuples or 50 ms per write; each forwarder stops taking outputs at 16,384 unacked). Aggregate stages routed by `--partition-column`. Exactly-once runs log processed inputs, sent outputs and acks to DKVS before acking; "no exactly-once" runs ack on receipt and log nothing.
- Spark 4.3.0 standalone (master on VM1, a worker on every VM), Hadoop 3.5.0 HDFS (namenode VM1, datanode on every VM, replication 3), Java 21. Structured Streaming reads the dataset from HDFS split into 30 files, 3 files per micro-batch (3 input tasks), `trigger(availableNow)`; 6 executor cores total (1 per executor, 1 GiB), 3 shuffle partitions. Count apps: update mode, `foreachBatch` writes each batch's changed counts to HDFS (overwrite per batch id, idempotent). Fields apps: append mode, file sink on HDFS. Both checkpointed to HDFS (exactly-once).
- Output tuples are not the same thing in both systems for the count apps: RainStorm emits a key's running count for every input tuple, Spark emits each changed key once per micro-batch. Input lines/s compares the two directly.
- Metric: wall = first input to last output. RainStorm: leader audit "run started" to the last `output` line in the final-stage tasks' audit trails. Spark: `query.start()` to query termination (JVM and SparkSession startup excluded). Throughput = rows / wall. Each point: mean over runs, ± = sample std dev.

== Throughput
#figure(tput-chart(runs, "input_tput", [Input lines processed / s]), caption: [Input throughput, mean ± 1 sample std dev; bar labels: speedup over Spark.])
#figure(tput-chart(runs, "output_tput", [Output tuples / s]), caption: [Output throughput, mean ± 1 sample std dev; bar labels: speedup over Spark.])

#summary-table(runs)

== Optimizing RainStorm (bottlenecks found, in order)
Each found by running C2 with exactly-once and sampling per-process CPU on all VMs (`probe.py`, top at 1 s), then `perf record -g` on the source's cell. C2 exactly-once throughput after each step:
#table(
  columns: 4, inset: 4pt, stroke: 0.4pt, align: (left, left, left, right),
  table.header([Step], [Evidence], [Change], [C2 EO lines/s]),
  [Start], [VM1 cell at 82% CPU (of 200%), nothing saturated: latency bound], [—], [18,392],
  [1. Source window], [at most 128 unacked lines, each acked only after its batch's DKVS write: 128 lines per ~6 ms], [window 16,384 lines], [],
  [2. One tuple per message], [every tuple was its own gRPC message on every hop (cell↔drop, cell→cell, every ack)], [batched messages: source 512 lines, a batch's outputs in one message per destination drop, one ack message per batch], [],
  [3. Small DKVS batches + read-before-write], [64 tuples per put; Strong put = read version, then write (2 quorum round trips)], [1,024 tuples per put; log keys are written once by one writer, so `put_new` writes version 1 in one round trip; log and final-output writes run concurrently], [],
  [4. Unbounded queues], [no exactly-once S1 run never finished: tuples queued > 5 s were resent and reprocessed], [forwarder stops taking outputs at 16,384 unacked (backpressure up to the source)], [88,710 (steps 1–4)],
  [5. Allocator], [perf: malloc/free ≈ 30% of the source cell], [mimalloc], [],
  [6. Per-tuple formatting/copies], [perf: Debug-escaping every value for the audit trail ≈ 10%, memmove ≈ 10%, SipHash ≈ 3%], [audit lines written straight into one buffer per batch without escaping; tuple values are refcounted `Bytes` (no copy to keep for resend); outputs moved, not cloned; FxHash for per-tuple maps; the source keeps no done set and logs no `O` lines (it can re-read its file)], [181,565 (steps 1–6)],
  [7. Per-tuple allocations], [≈15 allocations per line in the source cell (a `String` per line read, `Vec<u64>` ids decoded and used as map keys, `String` keys, `to_string()` per id segment, a grouping key per tuple)], [ids, keys and values are `bytes` on the wire, decoded as zero-copy slices of the received message; maps keyed by a `Copy` id (`Tid`, up to 4 u64s); the source slices lines out of 1 MiB file chunks and writes a batch's ids and keys into one buffer each; drops return a batch as parallel arrays (no message per input) and new output ids share one buffer; digits written straight into log lines. perf afterwards: allocator ≈ 1%], [244,022 (steps 1–7)],
)

== Correctness check
Final per-key counts of the aggregate apps (largest count written per key), compared across every run of every system:
#for a in ("C1", "S1") [
  - #a: #{ let ok = counts-agree(runs, a); if ok == none [no runs] else if ok [identical in all #runs.filter(r => r.app == a).len() runs] else [*differ between runs*] }
]

== Raw runs
#table(
  columns: 9, inset: 4pt, align: right, stroke: 0.4pt,
  table.header([System], [App], [Rep], [Wall s], [Input lines/s], [Output tuples/s], [Output tuples], [End detected s], [Spark submit s]),
  ..runs.sorted(key: r => (r.app, r.system, r.rep)).map(r => (
    [#r.system], [#r.app], [#r.rep], [#calc.round(r.wall_s, digits: 2)],
    [#calc.round(r.input_tput, digits: 0)], [#calc.round(r.output_tput, digits: 0)], [#r.output_rows],
    [#if "end_detected_s" in r [#calc.round(r.end_detected_s, digits: 1)] else [—]],
    [#if "submit_wall_s" in r [#calc.round(r.submit_wall_s, digits: 1)] else [—]],
  )).flatten(),
)

#if failed.len() > 0 [
  == Failed attempts (re-run)
  #table(
    columns: 4, inset: 4pt, stroke: 0.4pt,
    table.header([System], [App], [Rep], [Error]),
    ..failed.map(r => ([#r.system], [#r.app], [#r.rep], text(7pt, r.error.slice(0, calc.min(300, r.error.len()))))).flatten(),
  )
]

== Before optimizing: RainStorm without exactly-once on the large datasets
#let plain = parse-runs(read("results_plain_large_partial.jsonl"))
On the code before optimizing, RainStorm with exactly-once off finished C1 and C2 (rep 1): #plain.map(r => [#r.app #calc.round(r.wall_s, digits: 1) s (#calc.round(r.input_tput, digits: 0) lines/s)]).join(", "). S1 did not: after 23 minutes the count stage was still taking in only ~20 tuples/s per task, and the run was stopped. Cause, from the cells' logs: queues were unbounded, so the final count stage (which writes to DKVS) fell behind, tuples waited upstream longer than the 5 s resend timeout, and the resent copies were processed again (stage-0 cells logged "no pending ack for input", which only a reprocessed duplicate causes), adding load faster than it drained. Step 4 above (backpressure) fixed it: every no-exactly-once run now finishes.

== Subsets (earlier rounds, not used in the report)
Same applications and setup on subsets of the same data, on the current code:
- Chicago 2019–2024 (1,449,248 rows) and Seattle offenses dated 2008 or later (1,576,426 rows); results_large.jsonl.
#figure(tput-chart(large, "input_tput", [Input lines processed / s]), caption: [Chicago 2019–2024 / Seattle 2008+: input throughput, mean ± 1 sample std dev.])
#summary-table(large)

On the code before optimizing (first round, all three systems): Chicago 2024 only (259,706 rows) and Seattle 2020–2024 (422,457 rows); results_small.jsonl. RainStorm finished these in 4–20 s, short of the spec's "several tens of seconds", which is why the datasets grew.
#figure(tput-chart(small, "input_tput", [Input lines processed / s]), caption: [Smaller datasets: input throughput, mean ± 1 sample std dev; bar labels: speedup over Spark.])
#summary-table(small)
Correctness: #for a in ("C1", "S1") [#a final counts #{ if counts-agree(small, a) == true [identical] else [*differ*] } across all #small.filter(r => r.app == a).len() runs. ]

