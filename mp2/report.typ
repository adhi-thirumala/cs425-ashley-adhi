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
how you integrated gossip and suspicion

why does your mp satisfy the 6-second completeness requirement

= Measurements
Given the worst-case detection time bound for 10 VMs (average detection times within 5% of each other is ok), compare Gossip vs. Gossip+S across the following metrics:
1. Background bandwidth in the no-failure scenario as a function of the number of VMs in the group.
2. False positive rate (number of false positives per second) when there are no failures as a function of message drop rate. Vary the drop probability within a range of small values: 0%, 1%, 5%, 10%, etc., by introducing artificial message drops on the receiving end. Make sure you run the experiment long enough (e.g., not just until the first false positive, which can give you misleading results).
3. Detection times as a function of the number of (simultaneous) failures.

Draw plots - this is more visual than a table or numbers inside text. For each plot:
- Choose at least 5 values on the x-axis.
- For each data point, take at least as many readings as is necessary to get a non-zero false positive rate (at least 5 readings each), and plot averages and standard deviations.
- Standard deviations should always be plotted as “error bars” alongside average. Do not plot SD as a separate plot from average – it is hard to reconcile the two.
- Discuss trends, and whether and why they (do not) match your expectations. Measurement numbers don't lie, but we need to make sense of them!