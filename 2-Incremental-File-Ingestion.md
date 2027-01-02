# Bronze | Incremental file ingestion with Spark Structured Streaming

A landing folder receives independent CSV files. This example adds a second file between runs. Each run drains currently available files and exits, which makes it suitable for a scheduled job.

Use PySpark 3.5 and Delta Lake 3.3 with an active spark session. The local example writes sample files using pathlib. For distributed execution use shared storage for all three paths and a producer that publishes complete files atomically.

~~~python
from pathlib import Path
from tempfile import mkdtemp
from pyspark.sql import functions as F

root = Path(mkdtemp())
landing = root / "incoming"
landing.mkdir()
target = str(root / "bronze")
checkpoint = str(root / "checkpoints" / "orders")
schema = "order_id STRING, customer_id STRING, amount STRING"

def publish(name, data):
    staged = root / name
    staged.write_text("order_id,customer_id,amount\n" + data)
    staged.rename(landing / name)

def ingest():
    source = (spark.readStream.schema(schema).option("header", True)
              .option("maxFilesPerTrigger", 2).csv(str(landing)))
    bronze = source.select("*", F.input_file_name().alias("source_file"),
                           F.current_timestamp().alias("ingested_at"))
    query = (bronze.writeStream.format("delta").outputMode("append")
             .option("checkpointLocation", checkpoint)
             .trigger(availableNow=True).start(target))
    query.awaitTermination()
    return spark.read.format("delta").load(target).count()

publish("batch01.csv", "1,101,52.00\n2,102,18.00\n")
assert ingest() == 2
publish("batch02.csv", "3,103,9.50\n")
assert ingest() == 3
assert ingest() == 3
spark.read.format("delta").load(target).orderBy("order_id").show(truncate=False)
~~~

## Why the third run stays at three rows

The checkpoint records progress for the file source. A new filename containing the same business records can still create duplicates. Deduplicate by business key in Silver. Keep files immutable and put the sink and checkpoint outside the landing directory.

The temporary root is created once per demonstration. In production set a fixed root across job restarts. Keep Bronze values as strings so invalid amounts remain available for validation.
