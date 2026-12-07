// RainStorm vs Spark measurement figures and tables, shared by report.typ and benchmarks.typ.
// Data: results.jsonl, one line per run, written by run_bench.py.
#import "@preview/lilaq:0.6.0" as lq

// `text`: the contents of results.jsonl (read() resolves paths relative to the calling file)
#let parse-runs(text) = text.split("\n").filter(l => l.trim() != "").map(l => json(bytes(l))).filter(r => r.ok)

#let t975 = (none, none, 12.706, 4.303, 3.182, 2.776, 2.571)
#let summarize(vals) = {
  let n = vals.len()
  if n == 0 { return (mean: 0.0, sd: 0.0, ci: 0.0, n: 0) }
  let mean = vals.sum() / n
  let sd = if n > 1 { calc.sqrt(vals.map(v => calc.pow(v - mean, 2)).sum() / (n - 1)) } else { 0.0 }
  let ci = if n > 1 { t975.at(n, default: 1.96) * sd / calc.sqrt(n) } else { 0.0 }
  (mean: mean, sd: sd, ci: ci, n: n)
}

#let apps = (
  (id: "C1", dataset: "Chicago", desc: [`grep THEFT` → count per district]),
  (id: "C2", dataset: "Chicago", desc: [`grep STREET` → fields 0, 2, 5]),
  (id: "S1", dataset: "Seattle", desc: [`grep PROPERTY` → count per neighborhood]),
  (id: "S2", dataset: "Seattle", desc: [`grep ASSAULT` → fields 0, 3, 14]),
)
#let systems = (
  (id: "spark", name: "Spark Structured Streaming", color: orange),
  (id: "rainstorm", name: "RainStorm (exactly-once)", color: blue),
  (id: "rainstorm-plain", name: "RainStorm (no exactly-once)", color: green.darken(20%)),
)

#let group(runs, system, app) = runs.filter(r => r.system == system and r.app == app)
#let present-systems(runs) = systems.filter(s => runs.any(r => r.system == s.id))

// "3.0×": one decimal even when it rounds to a whole number
#let speedup(r) = {
  let s = str(calc.round(r, digits: 1))
  [#if s.contains(".") { s } else { s + ".0" }×]
}

// "244,022": integer with thousands separators
#let thousands(n) = {
  let s = str(calc.abs(int(calc.round(n))))
  let groups = ()
  while s.len() > 3 {
    groups.insert(0, s.slice(s.len() - 3))
    s = s.slice(0, s.len() - 3)
  }
  groups.insert(0, s)
  (if n < 0 { "−" } else { "" }) + groups.join(",")
}

#let legend-row(runs) = present-systems(runs).map(s =>
  box[#box(width: 8pt, height: 8pt, fill: s.color) #s.name]
).join(h(1em))

// grouped bars, one group per app, one bar per system; mean with ±1 sample std dev error bars.
// Each non-Spark bar is labeled with its speedup over Spark on that app (mean / Spark mean).
// legend: false leaves it out (see legend-row for a shared one under several charts)
#let tput-chart(runs, key, ylabel, legend: true, width: 15cm, height: 8cm) = {
  let syss = present-systems(runs)
  let w = 0.8 / calc.max(syss.len(), 1)
  let stats = syss.map(s => apps.map(a => summarize(group(runs, s.id, a.id).map(r => r.at(key)))))
  let spark = apps.map(a => summarize(group(runs, "spark", a.id).map(r => r.at(key))))
  let top = calc.max(0, ..stats.flatten().map(x => x.mean + x.sd))
  let chart = lq.diagram(
    width: width, height: height,
    ylabel: ylabel,
    xaxis: (ticks: apps.enumerate().map(((i, a)) => (i, a.id)), subticks: none),
    // full numbers on the ticks instead of a shared ×10^n
    yaxis: (format-ticks: (ticks, ..args) => ticks.map(t => thousands(t))),
    xlim: (-0.6, apps.len() - 0.4),
    // headroom for the speedup labels
    ylim: (0, top * 1.15),
    legend: none,
    ..syss.enumerate().map(((j, s)) => {
      let xs = range(apps.len()).map(i => i + (j - (syss.len() - 1) / 2) * w)
      let st = stats.at(j)
      (
        lq.bar(xs, st.map(x => x.mean), width: w * 0.95, fill: s.color),
        lq.plot(xs, st.map(x => x.mean), yerr: st.map(x => x.sd), stroke: none, mark: none, color: black),
        ..if s.id != "spark" {
          range(apps.len()).filter(i => st.at(i).n > 0 and spark.at(i).n > 0).map(i =>
            lq.place(xs.at(i), st.at(i).mean + st.at(i).sd, align: bottom,
              pad(bottom: 2pt, text(size: 8pt, speedup(st.at(i).mean / spark.at(i).mean)))))
        } else { () },
      )
    }).flatten(),
  )
  if legend { stack(spacing: 6pt, chart, align(center, text(9pt, legend-row(runs)))) } else { chart }
}

#let fmt(s, d) = if s.n == 0 [—] else [#calc.round(s.mean, digits: d) ± #calc.round(s.sd, digits: d)]

#let summary-table(runs) = table(
  columns: 8, inset: 4pt, align: (left, left, right, right, right, right, right, right), stroke: 0.4pt,
  table.header([App], [System], [Runs], [Wall (s)], [Input lines/s], [Output tuples/s], [Input lines], [Output tuples]),
  ..apps.map(a => present-systems(runs).map(s => {
    let rs = group(runs, s.id, a.id)
    (
      [#a.id], [#s.name], [#rs.len()],
      fmt(summarize(rs.map(r => r.wall_s)), 1),
      fmt(summarize(rs.map(r => r.input_tput)), 0),
      fmt(summarize(rs.map(r => r.output_tput)), 0),
      [#rs.map(r => r.input_rows).dedup().map(str).join(", ")],
      [#rs.map(r => r.output_rows).dedup().map(str).join(", ")],
    )
  })).flatten().flatten(),
)

// final per-key counts of the aggregate apps, compared across every run of every system
#let counts-agree(runs, app) = {
  let finals = runs.filter(r => r.app == app and r.at("final_counts", default: none) != none).map(r => r.final_counts)
  if finals.len() == 0 { return none }
  finals.all(f => f == finals.first())
}
