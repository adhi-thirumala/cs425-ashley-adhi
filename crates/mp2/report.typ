#import "@preview/lilaq:0.6.0" as lq

#set text(size: 12pt)
#set page(
  margin: (top: 2.5cm, bottom: 2.5cm, left: 2.5cm, right: 2.5cm),
  header: context {
    // 1. Check if we are on the first page to skip the header if desired
    grid(
      columns: (1fr, 2fr, 1fr),
      align: (left, center, right),
      [adhit2, ashleyl7], [CS 425 - Distributed Systems], [MP 2 Report],
      inset: (left: 5pt, right: 5pt),
    )
    v(-0.5em) // Adjust spacing above the line
    line(length: 100%)
  },
  numbering: "1",
  number-align: right,
)

= Design
Under Gossip+S, nodes gossip a membership list with entries formed of `{ ip, port, incarnation number, status }`.  The status may be one of `ALIVE`, `SUS`, and `FAILED`.  When a node gossips its own entry, it gossips its ip, port, incarnation number, and status.  When a node receives a gossip, it compares the incarnation number between entries.  Failed status entries override regardless of incarnation number.  Within the same incarnation number, `SUS` overrdes `ALIVE`.  Otherwise, status is updated if the incoming entry's incarnation number is higher.  A node updates its own incarnation number in its membership list when it receives a message saying it's been suspected.

Under regular Gossip and Gossip+S, the time for a node to fail, $t_("fail") +t_("cleanup") = 1.5$ and $t_("fail") + t_("suspicion") = 1.5$, respectively, are all less than 3 seconds.  In the worst-case scenario where an alive node, A, gossips itself at $t=0$ seconds, dies $t=epsilon$ for some time $epsilon$ close to zero, the gossip is delayed in network transmission, and every other node hears its gossip at $t<=1.5$.  Then, no node receives gossip about A with a newer timestamp, and their entries for begin to timeout.  Finally, $t_("fail")+t_("cleanup")$ and $t_("fail") + t_("suspicion")$ elapse at $t <= 3$, and all nodes detect node A's failure. 


= Measurements
// Given the worst-case detection time bound for 10 VMs (average detection times within 5% of each other is ok), compare Gossip vs. Gossip+S across the following metrics:
// 1. Background bandwidth in the no-failure scenario as a function of the number of VMs in the group.
// 2. False positive rate (number of false positives per second) when there are no failures as a function of message drop rate. Vary the drop probability within a range of small values: 0%, 1%, 5%, 10%, etc., by introducing artificial message drops on the receiving end. Make sure you run the experiment long enough (e.g., not just until the first false positive, which can give you misleading results).
// 3. Detection times as a function of the number of (simultaneous) failures.

// Draw plots - this is more visual than a table or numbers inside text. For each plot:
// - Choose at least 5 values on the x-axis.
// - For each data point, take at least as many readings as is necessary to get a non-zero false positive rate (at least 5 readings each), and plot averages and standard deviations.
// - Standard deviations should always be plotted as “error bars” alongside average. Do not plot SD as a separate plot from average – it is hard to reconcile the two.
// - Discuss trends, and whether and why they (do not) match your expectations. Measurement numbers don't lie, but we need to make sense of them!

// #let mean(values) = values.sum() / values.len()

// #let sample-standard-deviation(values) = {
//   let average = mean(values)
//   calc.sqrt(
//     values.map(value => (value - average) * (value - average)).sum()
//       / (values.len() - 1)
//   )
// }

// #let bandwidth-data = (
//   (
//     label: "Background bandwidth, G",
//     values: (282.892397, 335.477128, 251.739045, 282.484726, 285.55883),
//     color: rgb("#4C78A8"),
//   ),
//   (
//     label: "Background bandwidth, G+S",
//     values: (152.650005, 146.269051, 125.826183, 132.887878, 123.894968),
//     color: rgb("#F58518"),
//   ),
// ).map(series => (
//   ..series,
//   mean: mean(series.values),
//   standard-deviation: sample-standard-deviation(series.values),
// ))

// #let false-positive-data = (
//   (
//     label: "False positive, G",
//     values: (282.892397, 335.477128, 251.739045, 282.484726, 285.55883),
//     color: rgb("#4C78A8"),
//   ),
//   (
//     label: "False positive, G+S",
//     values: (152.650005, 146.269051, 125.826183, 132.887878, 123.894968),
//     color: rgb("#F58518"),
//   ),
// ).map(series => (
//   ..series,
//   mean: mean(series.values),
//   standard-deviation: sample-standard-deviation(series.values),
// ))

// #let detection-data = (
//   (
//     label: "Detection times, G",
//     values: (282.892397, 335.477128, 251.739045, 282.484726, 285.55883),
//     color: rgb("#4C78A8"),
//   ),
//   (
//     label: "Detection times, G+S",
//     values: (152.650005, 146.269051, 125.826183, 132.887878, 123.894968),
//     color: rgb("#F58518"),
//   ),
// ).map(series => (
//   ..series,
//   mean: mean(series.values),
//   standard-deviation: sample-standard-deviation(series.values),
// ))
#let high-drop-rates = (65, 70, 75, 80, 85, 90, 95, 100)

#figure(
  lq.diagram(
    width: 10cm,
    height: 6cm,
    xlabel: [Message drop rate (%)],
    ylabel: [Failure rate (%)],
    xlim: (60, 105),
    ylim: (0, 110),
    xaxis: (ticks: high-drop-rates),
    lq.plot(
      high-drop-rates,
      high-drop-rates.map(_ => 100),
      mark: "o",
      color: rgb("#4C78A8"),
    ),
  ),
  caption: [Failure rate at message drop rates of 65% and above.],
)
