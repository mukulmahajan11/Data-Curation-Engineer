# Schema evolution | Add a column without losing historical rows

A feed adds channel after the first delivery. The first example evolves a Delta table while keeping the existing amount type. The second shows how file discovery and target schema updates fit together on Databricks.

## Local Delta example

Run with PySpark 3.5, Delta Lake 3.3 and an active spark session.

~~~python
from tempfile import mkdtemp
from pyspark.sql import functions as F

path = mkdtemp() + "/orders"
first = spark.createDataFrame([(1, 50)], "order_id long, amount long")
first.write.format("delta").save(path)

def append_checked(batch):
    target = spark.read.format("delta").load(path)
    existing = {f.name:f.dataType for f in target.schema}
    incoming = {f.name:f.dataType for f in batch.schema}
    missing = {"order_id","amount"} - incoming.keys()
    mismatch = {k for k in existing.keys() & incoming.keys() if existing[k] != incoming[k]}
    unexpected = incoming.keys() - existing.keys() - {"channel"}
    if "channel" in incoming and incoming["channel"].simpleString() != "string":
        mismatch.add("channel")
    if missing or mismatch or unexpected:
        raise ValueError(f"Missing {missing}, changed types {mismatch}, unexpected {unexpected}")
    batch.write.format("delta").mode("append").option("mergeSchema", "true").save(path)

append_checked(spark.createDataFrame([(2, 75, "web")],
                                    "order_id long, amount long, channel string"))
try:
    append_checked(spark.createDataFrame([(3,"oops")], "order_id long, amount string"))
except ValueError as error:
    print(error)
else:
    raise AssertionError("Type drift was accepted")

result = spark.read.format("delta").load(path)
result.printSchema()
result.orderBy("order_id").show()
assert [(r.order_id, r.channel) for r in result.orderBy("order_id").take(3)] == [(1,None),(2,"web")]
~~~

## Databricks Auto Loader option

Use a separate, fresh JSON landing folder with at least one input file. The following Bronze example permits additive fields. Enforce the allowlist from the first example when promoting fields into curated data.

~~~python
# Live Databricks example
def ingest_json(source, schema_dir, checkpoint, bronze_path):
    stream = (spark.readStream.format("cloudFiles")
              .option("cloudFiles.format", "json")
              .option("cloudFiles.schemaLocation", schema_dir)
              .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
              .option("rescuedDataColumn", "_rescued_data").load(source))
    query = (stream.writeStream.format("delta")
             .option("mergeSchema", "true")
             .option("checkpointLocation", checkpoint)
             .trigger(availableNow=True).start(bronze_path))
    query.awaitTermination()
~~~

Auto Loader maintains the input schema in schema_dir. When new columns update that schema, the stream can stop and require a restart. Resume with the same checkpoint. Delta mergeSchema controls the destination columns. Check rescued data before publishing new fields. Handle renames, incompatible type changes and drops through explicit migrations.
