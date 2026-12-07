"""Spark Structured Streaming versions of the RainStorm benchmark applications.

  spark-submit spark_app.py <app> <input_dir> <output_dir> <ncols> <pattern> <arg>

app = count:  lines containing <pattern> (case-sensitive), grouped by CSV column <arg>, running
              count per key (update mode; each micro-batch writes the keys whose count changed)
app = fields: lines containing <pattern>, projected to the CSV columns listed in <arg> (e.g. 0,2,5)

The input directory holds the dataset split into files; the stream reads them as text lines,
`maxFilesPerTrigger` at a time (one task per file), until all are processed (availableNow), then
stops. Only built-in column expressions are used (no Python UDFs), so all work runs in the JVM.
Prints one JSON line with the measurements.
"""

import json
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

app, input_dir, output_dir, ncols, pattern, arg = sys.argv[1:7]
ncols = int(ncols)
files_per_trigger = int(sys.argv[7]) if len(sys.argv) > 7 else 3

spark = SparkSession.builder.appName(f"rainstorm-bench-{app}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = ", ".join(f"c{i} STRING" for i in range(ncols))
lines = (
    spark.readStream.format("text")
    .option("maxFilesPerTrigger", files_per_trigger)
    .load(input_dir)
)
matched = lines.filter(F.col("value").contains(pattern))
fields = F.from_csv(F.col("value"), schema)

checkpoint = output_dir + "/_checkpoint"
data_dir = output_dir + "/data"

if app == "count":
    key = f"c{int(arg)}"
    # a missing column is the empty-string key, as in RainStorm's count_by_column
    counts = (
        matched.select(F.coalesce(fields[key], F.lit("")).alias("key"))
        .groupBy("key")
        .count()
    )

    def write_batch(batch, batch_id):
        # overwriting the batch's own directory makes a replayed batch idempotent
        (batch.select(F.to_csv(F.struct("key", F.col("count").cast("string"))).alias("value"))
         .write.mode("overwrite").text(f"{data_dir}/batch={batch_id}"))

    query = (
        counts.writeStream.outputMode("update")
        .foreachBatch(write_batch)
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
    )
elif app == "fields":
    cols = [f"c{int(c)}" for c in arg.split(",")]
    projected = matched.select(fields.alias("f")).select(
        F.to_csv(F.struct(*[F.coalesce(F.col("f." + c), F.lit("")).alias(c) for c in cols])).alias("value")
    )
    query = (
        projected.writeStream.outputMode("append")
        .format("text")
        .option("path", data_dir)
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
    )
else:
    sys.exit(f"unknown app {app}")

start = time.time()
running = query.start()
running.awaitTermination()
wall = time.time() - start

progress = running.recentProgress
input_rows = sum(p["numInputRows"] for p in progress)
written = spark.read.text(data_dir)
output_rows = written.count()
final_counts = None
if app == "count":
    # counts only grow, so a key's final count is the largest one written for it
    pairs = written.select(F.from_csv("value", "key STRING, count LONG").alias("r")).select("r.*")
    final_counts = {(k if k is not None else ""): c
                    for k, c in pairs.groupBy("key").agg(F.max("count")).collect()}
print("RESULT " + json.dumps({
    "wall_s": wall,
    "input_rows": input_rows,
    "output_rows": output_rows,
    "batches": len([p for p in progress if p["numInputRows"] > 0]),
    "final_counts": final_counts,
}), flush=True)
spark.stop()
