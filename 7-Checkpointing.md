# Checkpointing | Restart a Structured Streaming query

A scheduled query stops after consuming two events. When it starts again, Spark needs to recover source progress and know which batches were committed. This local experiment runs the same query three times against a Delta sink.

Use PySpark 3.5 and Delta Lake 3.3 with an active spark session. The temporary directory simulates durable storage during one notebook run.

~~~python
from pathlib import Path
from tempfile import mkdtemp
from pyspark.sql import functions as F

base = Path(mkdtemp())
source = base / "incoming"
source.mkdir()
sink = str(base / "events")
state = str(base / "checkpoint")

def restart():
    events = spark.readStream.schema("event_id long").json(str(source))
    query = (events.writeStream.format("delta").outputMode("append")
             .option("checkpointLocation", state)
             .trigger(availableNow=True).start(sink))
    query.awaitTermination()
    print("Query ID", query.id, "Run ID", query.runId)
    return query.id, query.runId, spark.read.format("delta").load(sink).count()

(source / "1.json").write_text('{"event_id":1}\n{"event_id":2}\n')
a = restart()
b = restart()
(source / "2.json").write_text('{"event_id":3}\n')
c = restart()
assert a[0] == b[0] == c[0]
assert len({a[1], b[1], c[1]}) == 3
assert [a[2], b[2], c[2]] == [2, 2, 3]
print(sorted(p.name for p in Path(state).iterdir()))
~~~

## Read the result

| Run | New input | Total sink rows |
| --- | --- | ---: |
| First | Events 1 and 2 | 2 |
| Restart | None | 2 |
| Restart | Event 3 | 3 |

The query ID is stable across restarts. The run ID changes. The offsets log tracks planned progress and the commits log tracks completed batches. Stateful operators also store state. A checkpoint cannot detect identical business data published under another filename.

## Recovery checklist

- Give every independent query its own durable checkpoint directory. Keep the input, checkpoint and output paths stable.
- After a failure, restart compatible code with its original checkpoint. Inspect the failing batch before changing anything.
- For incompatible state or source changes, plan a new checkpoint and a controlled replay into a separate destination. Reconcile counts before switching readers.
- A custom foreachBatch writer may run more than once for a batch. Use idempotent merge keys or a durable batch ledger.
