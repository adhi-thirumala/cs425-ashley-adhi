#set text(size: 12pt)
#set page(
  margin: (top: 2.5cm, bottom: 2.5cm, left: 2.5cm, right: 2.5cm),
  header: context {
    // 1. Check if we are on the first page to skip the header if desired
    grid(
      columns: (1fr, 2fr, 1fr),
      align: (left, center, right),
      [adhit2, ashleyl7], [CS 425 - Distributed Systems], [MP 1 Report],
      inset: (left: 5pt, right: 5pt),
    )
    v(-0.5em) // Adjust spacing above the line
    line(length: 100%)
  },
  numbering: "1",
  number-align: right,
)

#import "@preview/lilaq:0.6.0" as lq

#let mean(values) = values.sum() / values.len()

#let sample-standard-deviation(values) = {
  let average = mean(values)
  calc.sqrt(
    values.map(value => (value - average) * (value - average)).sum()
      / (values.len() - 1)
  )
}

// Raw latency measurements in milliseconds; each series contains five trials.
#let latency-data = (
  (
    label: "Frequent",
    values: (282.892397, 335.477128, 251.739045, 282.484726, 285.55883),
    color: rgb("#4C78A8"),
  ),
  (
    label: "Infrequent",
    values: (152.650005, 146.269051, 125.826183, 132.887878, 123.894968),
    color: rgb("#F58518"),
  ),
  (
    label: "Rare",
    values: (87.8952, 90.103173, 87.955879, 95.9789, 89.26528),
    color: rgb("#54A24B"),
  ),
).map(series => (
  ..series,
  mean: mean(series.values),
  standard-deviation: sample-standard-deviation(series.values),
))

= Design (algorithm)
Our design was fairly simple. We utilized Tokio and Tonic (the Tokio-provided gRPC implementation) to implement a client-server architecture. Each server runs a gRPC server that accepts client connections, and the client makes connections to each of the servers, sends the request, and prints out the relevant outputs. The client parses a TOML file with all of the hostname/port pairs, makes connections in seperate Tokio tasks, and then gets the output. A strong optimization that we made was making the protobuf field for the response a bytes array instead of a string. This allowed us to eliminate many expensive `String` copies on the server side as well as the client side since we parsed it as the `bytes::Bytes` type. This type is naturally reference counted which allows us to cheaply clone it and serialize it. 
= Unit tests
asdhley explain
= Average query latency
In figure 1, latency numbers for frequent, infrequent, and rare queries are shown. The queries were as such. Frequent was a search for the string "GET", infrequent was a search for the string "cart", and rare was a search for "403". Our frequent query was much more present in our data, and this shows in how our frequent query took around triple the time of our less frequent queries.
#figure(
  lq.diagram(
    width: 10cm,
    height: 7cm,
    ylim: (0, 350),
    ylabel: [Latency (ms)],
    grid: (stroke: luma(220) + 0.3pt),
    xaxis: (
      ticks: latency-data.map(series => series.label).enumerate(),
      subticks: none,
    ),
    yaxis: (
      exponent: 0,
      tick-distance: 50,
      subticks: none,
    ),
    lq.bar(
      range(latency-data.len()),
      latency-data.map(series => series.mean),
      fill: latency-data.map(series => series.color),
      width: 60%,
    ),
    lq.plot(
      range(latency-data.len()),
      latency-data.map(series => series.mean),
      yerr: latency-data.map(series => series.standard-deviation),
      color: black,
      mark: none,
      stroke: none,
    ),
  ),
  caption: [Mean query latency across five trials. Error bars show the sample standard deviation.],
)
