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
Our design is composed of an Eye (resource manager), Cells at each VM (node managers), and Drops (tasks).

The eye functions as the leader of our cluster. We can send commands via the repl from any node, and then it talks over gRPC to the leader to execute the relevant commands. The eye lays out the job, determines where to place nodes, and handles node death.


For each VM, there exists one Cell process that manages the Drops and communication with the Eye.  Tuples are communicated from Cell-to-Cell, rather than directly from Drop-to-Drop.  Thus, the Cell manages a Tokio task that receives tuples from other cells and directs them to the corresponding Drop, and another task that receives processed tuples from all of its Drops and forwards them to the next Cell.  

The first task handles part of exactly-once and autoscaling.  For exactly-once, the Cell maintains records of done (processed and ACK'd upstream) tuples and in-progress (currently processing) tuples per drop.  If an incoming tuple is done, it is dropped and ACK'd.  If an incoming tuple is in-progress, it is dropped and will be ACK'd.  Otherwise, a tuple is added to in-progress.  For autoscaling, on every tuple received, the Cell increments a per-Drop counter by 1.  Another task reports the per-second rate to the Eye every second and atomically swaps the counter with 0.

The second task handles the rest of exactly-once and forwards processed tuples, if present, to the next Cell.  For exactly-once, the Cell maintains the in-progress and done lists by removing processed tuples and moving them to done once they are durably logged in the DKVS.  After correctly keeping track of state if exactly-once is enabled, the tuple is sent to the Cell containing the Drop of the next stage or written to a final DKVS log if the Drop is from the final stage.  All modes guarantee at-least-once delivery between Cells by repeatedly sending every 5 seconds until the downstream Cell ACKs the tuple.

Communication between Cells and Drops is gRPC over Unix domain sockets.  We determine Drop death via a task that monitors the child Drop process.  When the child exits on its own, the Cell reports Drop death to the Eye. 

We implemented the drop via a framework that we made. Since the drop contacts the cell via gRPC, we can just make it a client, and pass in the socket via the arguments. Since every drop will do this, we can extract out that shared code, and then make the variable part of the drop into a trait. This trait has us implement a `new` function as well as a `process` function that takes in a tuple and returns a tuple. As long as we have a program that implements this trait with a struct that stores the relevant state, we can just call the run method on this and have everything just work. This is similar to how one writes Hadoop operators in Java. Simply put, to make an operator, import the drop library, implement the trait, and everything just works.


= MP3/DKVS Use
The DKVS is used for durably logging processed tuples and which processed tuples have been ACK'd across Drop failure to provide exactly-once semantics.  To accommodate 1MiB DKVS value limit and the possibility of needing to store more than 1MiB of values, keys are a compound key of their drop, purpose, and count.  When a Drop is spawned, the Cell performs log replay on the done tuples and resends unACK'd tuples to ensure exactly-once processing. 

The DKVS is also used to log the result of the job for reconstitution at the end.  Records are stored with `{dest_file}#{task index in final stage}#n` and reconstitution terminates at the first not found key.

Information like Eye, Cell, and Drop topology is communicated over gRPC, not the DKVS.

= LLM use
We used the LLM to do benchmarking and to write some boilerplate for MP4. We found that the MP benchmarking was quite enjoyable since we had LLMs, and it allowed us to explore more ideas to determine our performance. We think that the usage of LLMs for this purpose was very helpful, and the course could perhaps even increase our requirements since we have LLMs in this case. It wrote lots of nonsense during the weeds of MP4. We found lots of instances of it writing non-idiomatic code, and writing small functions that it used once. We found that we got good results by asking it to write in the style of our previous code.


= Measurements
We used two datasets in our application; both were statistics on crime. The first was from the City of Chicago and titled "Crimes - 2001 to present"; the second was from the Seattle Police Department titled "SPD Crime Data: 2008-Present". The first was 1.7GB with around 8.6 million rows; the second was 392 MB with around 1.5 million rows. For the Chicago dataset, each row represents one reported crime incident; for the Seattle dataset, one row is one offense. For each dataset, we wrote two applications. For the Chicago dataset, we wrote 2 applications with two stages each. The first application filtered by a row containing THEFT, and then aggregated the count per district. The second application filtered rows tha contain STREET, and then output the id, the date, and the primary type. For the Seattle dataset, our first application filtered by rows containing PROPERTY, and then output the count per neighbborhood. The second one filtered rows containing ASSAULT, and then output the report_number, the date, and the neighborhood. We deployed both Rainstorm and Apache Spark to 10 VMs, and for apache spark, we deployed HDFS to store the source files. Rainstorm placed the eye on VM1, and also ran the source task there. The final stage for Rainsform writes to DKVS.
We measured wall time from the first input to the last output, and did division to do calculate other metrics.


#figure(
  stack(spacing: 10pt,
    tput-chart(runs, "input_tput", [Input lines / s], legend: false, width: 14cm, height: 7cm),
    tput-chart(runs, "output_tput", [Output tuples / s], legend: false, width: 14cm, height: 7cm),
    text(9pt, legend-row(runs)),
  ),
  caption: [Input and output throughput per application: mean of 3 runs, error bars ±1 sample std dev; labels above RainStorm bars give the speedup over Spark. C1/C2: Chicago crimes 2019–2024 (1.45 M lines); S1/S2: Seattle crimes 2008–present (1.58 M lines).],
)
We found that for some datasets, we beat spark, and for other we didn't. This largely has to do with dataset size and row size. Spark runs 10 micro-batches per job. Each batch pays a fixed cost (planning, checkpoint commits, scheduling, state saves), while
    per-row work is cheap. RainStorm has almost no fixed cost, but every line goes through a single source cell. That cell is the bottleneck (~100% CPU;
    everything else 10–35%). Exactly-once costs RainStorm ~25–35% in DKVS log writes. The count apps' output tuples differ by design (running counts vs per-batch updates), so compare them by wall time; their final
    counts are identical.
