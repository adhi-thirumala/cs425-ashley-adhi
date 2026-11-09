#import "@preview/lilaq:0.6.0" as lq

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

== Recovery
adhi - turso

== Read repair
Reading under eventual consistency with read repair runs in the same path as eventual consistency without read repair, but spawns a Tokio task to perform asynchronous background read repair.  We determine the replicas for a key, connect to them, and collect them into  JoinSet.  Then, we await the futures until 1) we've received R responses or 2) all connections have either responded or timed out.

If we're received R responses, we spawn a Tokio task to continue awaiting the remaining futures.  We continue collecting all responses.  Once all futures have been awaited or timed out, we take the maximum version.  Finally, we write this maximum version to all replicas for the key.

Otherwise, we have not reached R responses and thus we have not reached quorum.  We do not have a value we can reliably repair other nodes with.  Thus, we do not perform read repair.

= LLM use
LLMs helped us fight the Rust language and reach heaven.  It did not write any code.  It was helped us better utilize the Rust language and also strengthen our understanding of distributed systems because we wrote the code ourselves.

// - $<300$ words
// - beneficial or not
// - LLM transcripts

= Measurements
"for each plot/data, please use the terms in brackets so your report is easy to read"

- Both experiments use a healthy cluster (no failures).
- Each client issues one operation at a time.
- Report aggregate successful operations per second and mean end-to-end latency across all clients.
- Complete preloading on all replicas before measurement begins.
- Reuse the same generated workload seeds across the compared variants.

== Performance
Compare Strong and Eventual without read-repair.

Configure Eventual-noRR in two ways:
- R = 1, W = 1 and
- R=2, W=2. Use all 10 VMs and N = 5.

Use values of size 1 KiB with 1, 2, 4, 8, and 10 concurrent clients in a healthy cluster.

Plot throughput on the y-axis against mean latency on the x-axis, with one curve per configuration and one labeled point per client count. Preload 100,000 keys and run a workload with a mix of 50% get and 50% put operations that choose keys randomly from the key range with uniform probability, and with unique values.

Each client should run the workload for at least 3 minutes.

== Performance with read repair
Compare Eventual with and without read repair for R = 1, W = 1. Use all 10 VMs and N = 5. Use values of size 1 KiB and 10 concurrent clients.

Use separate bar plots to compare throughput and mean latency. Preload 100,000 keys and run a workload with a mix of 50% get and 50% put operations, but with 10 keys being very popular. Specifically, 99% of get and put operations pick one key randomly from only those 10 keys. The remaining 1% of operations pick randomly from the rest of the keys.

Each client should run the workload for at least 3 minutes.
