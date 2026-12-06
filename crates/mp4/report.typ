#import "@preview/lilaq:0.6.0" as lq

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

= MP3/DKVS Use

// TODO: write about durable logging (the argument above replay_log in drainstorm-cell/src/cell_server.rs)

= LLM use

= Measurements
