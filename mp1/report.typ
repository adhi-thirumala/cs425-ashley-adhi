#set text(size: 12pt)
#set page(
  margin: (top: 2.5cm, bottom: 2.5cm, left: 2.5cm, right: 2.5cm),
  header: context {
    // 1. Check if we are on the first page to skip the header if desired
    grid(
      columns: (1fr, 2fr, 1fr),
      align: (left, center, right),
      [adhit2, ashleyl7],
      [CS 425 -- Distributed Systems],
      [MP 1 Report],
      inset: (left: 5pt, right: 5pt)
    )
    v(-0.5em) // Adjust spacing above the line
    line(length: 100%)
  },
  numbering: "1",
  number-align: right
)

= Design (algorithm)

= Unit tests

= Average query latency
defined as time for the last machine to respond with the last byte to the query, when 4 machines each store 60 MB log files

plot the latency for
1. frequent
2. infrequent
3. rare queries - "a pattern matching \<1% of the lines could be said to be a rare one."
  1. https://piazza.com/class/mswcsieiaip5ju/post/76


- five trials per data point
- plot average
- plot standard deviation - as error bars alongside the average


- discuss trends
- whether they are what you expect or not