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

For each VM, there exists one Cell process that manages the Drops and communication with the Eye.  Tuples are communicated from Cell-to-Cell, rather than directly from Drop-to-Drop.  Thus, the Cell manages a Tokio task that receives tuples from other cells and directs them to the corresponding Drop, and another task that receives processed tuples from all of its Drops and forwards them to the next Cell.  

The first task handles part of exactly-once and autoscaling.  For exactly-once, the Cell maintains records of done (processed and ACK'd upstream) tuples and in-progress (currently processing) tuples per drop.  If an incoming tuple is done, it is dropped and ACK'd.  If an incoming tuple is in-progress, it is dropped and will be ACK'd.  Otherwise, a tuple is added to in-progress.  For autoscaling, on every tuple received, the Cell increments a per-Drop counter by 1.  Another task reports the per-second rate to the Eye every second and atomically swaps the counter with 0.

The second task handles the rest of exactly-once and forwards processed tuples, if present, to the next Cell.  For exactly-once, the Cell maintains the in-progress and done lists by removing processed tuples and moving them to done once they are durably logged in the DKVS.  After correctly keeping track of state if exactly-once is enabled, the tuple is sent to the Cell containing the Drop of the next stage or written to a final DKVS log if the Drop is from the final stage.  All modes guarantee at-least-once delivery between Cells by repeatedly sending every 5 seconds until the downstream Cell ACKs the tuple.

Communication between Cells and Drops is gRPC over Unix domain sockets.  We determine Drop death via a task that monitors the child Drop process.  When the child exits on its own, the Cell reports Drop death to the Eye. 

adhi discusses the drop


= MP3/DKVS Use
The DKVS is used for durably logging processed tuples and which processed tuples have been ACK'd across Drop failure to provide exactly-once semantics.  To accommodate 1MiB DKVS value limit and the possibility of needing to store more than 1MiB of values, keys are a compound key of their drop, purpose, and count.  When a Drop is spawned, the Cell performs log replay on the done tuples and resends unACK'd tuples to ensure exactly-once processing. 

The DKVS is also used to log the result of the job for reconstitution at the end.  Records are stored with `{dest_file}#{task index in final stage}#n` and reconstitution terminates at the first not found key.

Information like Eye, Cell, and Drop topology is communicated over gRPC, not the DKVS.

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
