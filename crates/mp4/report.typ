#import "@preview/lilaq:0.6.0" as lq
#import "bench/plots.typ": *

// measurement data: bench/results.jsonl, written by bench/run_bench.py (see bench/benchmarks.typ
// for the full setup, every raw run, and the correctness check)
#let runs = parse-runs(read("bench/results.jsonl"))

#set text(size: 12pt)
#set page(
  margin: (top: 2.5cm, bottom: 2.5cm, left: 2.5cm, right: 2.5cm),
  header: context {
    grid(
      columns: (1fr, 2fr, 1fr),
      align: (left, center, right),
      [adhit2, ashleyl7], [CS 425 - Distributed Systems], [MP 4 Report],
      inset: (left: 5pt, right: 5pt),
    )
    v(-0.5em)
    line(length: 100%)
  },
  numbering: "1",
  number-align: right,
)


= Design
In theme with 
Our design is composed of an Eye (resource manager), Cells at each VM (node managers), and Drops (tasks).

adhi discusses the Eye

ashley discusses the Cells

adhi discusses the drop


= MP3/DKVS Use
ashley does this i think

// TODO: write about durable logging (the per-drop DKVS log design at the top of
// drainstorm-cell/src/durable_log.rs: P/O/A lines, one key per batch, replay on restart)

= LLM use
We used the LLM to do benchmarking and to write some boilerplate for MP4. We found that the MP benchmarking was quite enjoyable since we had LLMs, and it allowed us to explore more ideas to determine our performance. We think that the usage of LLMs for this purpose was very helpful, and the course could perhaps even increase our requirements since we have LLMs in this case. It wrote lots of nonsense during the weeds of MP4. We found lots of instances of it writing non idiomatic code, and writing small functions that it used once. We found that we got good results by asking it to write in the style of our previous code.


= Measurements
claude does this

// ===== YOU WRITE: the two datasets (source + link, size, what a row is) and the four
// applications (C1, C2, S1, S2), plus the setup (10 VMs, 3 tasks per stage, Spark config, how
// throughput is measured). The facts are in bench/benchmarks.typ "Setup". =====

#figure(
  stack(spacing: 10pt,
    tput-chart(runs, "input_tput", [Input lines / s], legend: false, width: 14cm, height: 7cm),
    tput-chart(runs, "output_tput", [Output tuples / s], legend: false, width: 14cm, height: 7cm),
    text(9pt, legend-row(runs)),
  ),
  caption: [Input and output throughput per application: mean of 3 runs, error bars ±1 sample std dev; labels above RainStorm bars give the speedup over Spark. C1/C2: Chicago crimes 2019–2024 (1.45 M lines); S1/S2: Seattle crimes 2008–present (1.58 M lines).],
)

// ===== YOU WRITE: discussion: trends, whether they match what you expected, and why
// (e.g. where RainStorm spends its time: one source process, a gRPC hop per tuple, DKVS writes per
// batch for exactly-once; Spark: micro-batches, fused filter+project stage, JVM codegen). =====
