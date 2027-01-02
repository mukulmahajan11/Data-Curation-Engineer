# Watermarking | Late events and windowed counts

Count events in ten-minute windows with five minutes of allowed lateness. An event timestamp is when the event occurred. Arrival time is when the file became visible. The example publishes files one at a time to control their arrival order.

Use an active PySpark 3.5 session with Delta Lake 3.3. Run the entire block locally. A fresh directory isolates each demonstration.

~~~python
from pathlib import Path
from tempfile import mkdtemp
import json
from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")
base = Path(mkdtemp())
incoming = base / "incoming"
incoming.mkdir()
sink = str(base / "window_counts")
events = spark.readStream.schema("event_time timestamp").json(str(incoming))
counts = (events.withWatermark("event_time", "5 minutes")
          .groupBy(F.window("event_time", "10 minutes")).count()
          .select("window.start", "window.end", "count"))

def send(index, clock):
    event = {"event_time": "2026-12-01T" + clock + ":00Z"}
    (incoming / f"{index}.json").write_text(json.dumps(event) + "\n")
    q = (counts.writeStream.format("delta").outputMode("append")
         .option("checkpointLocation", str(base / "state"))
         .trigger(availableNow=True).start(sink))
    q.awaitTermination()
    for p in q.recentProgress:
        print(p["batchId"], p.get("eventTime", {}).get("watermark"),
              [s.get("numRowsDroppedByWatermark") for s in p.get("stateOperators", [])])

for i, clock in enumerate(["10:08", "10:06", "10:16", "10:04", "10:30"]):
    send(i, clock)

result = spark.read.format("delta").load(sink)
result.orderBy("start").show()
assert result.filter("start = TIMESTAMP '2026-12-01 10:00:00'").first()["count"] == 2
~~~

## Follow the first window

| Arrival | Effect |
| --- | --- |
| 10:08 | Opens the 10:00–10:10 window. |
| 10:06 | Arrives out of order but still contributes. |
| 10:16 | Advances the event-time watermark toward 10:11. A subsequent batch can finalize the first window. |
| 10:04 | Arrives after the first window has closed in this demonstration. |
| 10:30 | Advances progress again. Its own window remains open. |

For this single input, Spark derives progress from the largest observed event timestamp minus the delay. Watermark advancement takes effect across batches. Events within the delay are protected. Older events may still be processed if the relevant state remains available.

**Append mode** emits finalized windows. **Update mode** emits changes to active windows and requires a compatible sink, such as a foreachBatch merge by window key. A checkpoint preserves progress across restarts. A watermark lets Spark retire old state. Keep raw events if very late corrections need a separate backfill.
