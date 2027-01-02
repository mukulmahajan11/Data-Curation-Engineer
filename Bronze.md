# Bronze | Ingest order snapshots

**Step 1 of 3** · Next → [Silver](Silver.md)

Bronze keeps each incoming order snapshot with its source identifier and ingestion time. Two deliveries of the same order can be useful evidence during troubleshooting, so Bronze keeps both. Silver decides which version represents the current order.

## Choose an input

Set `MODE` at the top of the code. Start with `demo` to run the complete pipeline without external data.

| Mode | Setup | Behavior |
| --- | --- | --- |
| `demo` | Use a writable Spark catalog with Delta Lake. | Inserts eight sample records, including a duplicate, a late update and three invalid records. Reruns skip previously loaded fixture IDs. |
| `files` | Set `ROOT` to an existing writable Databricks volume. Put immutable newline-delimited JSON files in its `incoming` folder. | Auto Loader infers the JSON schema, retains rescued fields and serializes each parsed record back to JSON. Restart the stream if a new column triggers a schema update. |
| `kafka` | Set `ROOT` for checkpoints and populate `KAFKA` with broker, subscription and authentication options. Use secret references for credentials. | Reads one JSON snapshot per message and records the topic, partition and offset. |

Both streaming modes process available data and stop. Schedule another run to pick up new data. Keep the checkpoint folders between runs. Use separate catalogs or schemas for demo and live data to avoid mixing sources.

## Input contract

Each event represents the complete order at `updated_at`. Use UTC timestamps and USD prices. A new snapshot replaces the earlier item list for that order. The example is formatted for readability. Store it on one line for file ingestion.

```json
{
  "order_id": "A100",
  "order_date": "2026-12-01",
  "updated_at": "2026-12-03T09:00:00Z",
  "status": "DELIVERED",
  "customer": {
    "customer_id": "101",
    "email": "demo@example.org",
    "location": {"city": "San Jose", "country": "US"}
  },
  "items": [
    {"sku": "Book", "quantity": 1, "unit_price": "20.00"},
    {"sku": "Pen", "quantity": 1, "unit_price": "2.00"},
    {"sku": "Bag", "quantity": 1, "unit_price": "30.00"}
  ],
  "delivery_updates": ["Shipped", "Delivered"],
  "channel": "web"
}
```

## Output

The Delta table `curation.bronze_orders` contains `source_id`, `payload` and `ingested_at`. The file source uses a file path, so multiple records can share the same source identifier.

## Complete PySpark code

Copy this entire block into a Python notebook with an active Spark session and Delta Lake support.

```python
# Databricks notebook source
"""01 • Order ingestion. Run Bronze, Silver, Gold in the same writable catalog.
Use a dedicated schema per source. Demo needs only Spark and Delta Lake.
Sources send complete order snapshots, UTC timestamps and USD amounts.
For files use immutable newline-delimited JSON. For Kafka use one JSON per value.
"""
import json
from pyspark.sql import functions as F

MODE = "demo"  # demo | files | kafka
ROOT = "/Volumes/main/curation/landing"  # existing volume for files or Kafka
KAFKA = {}  # supply kafka.bootstrap.servers, subscribe and auth via secret references

spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.sql("CREATE SCHEMA IF NOT EXISTS curation")
spark.sql("USE curation")
spark.sql("""
CREATE TABLE IF NOT EXISTS bronze_orders (
  source_id STRING, payload STRING, ingested_at TIMESTAMP
) USING DELTA
""")

# COMMAND ----------

def examples():
    order = dict(order_id="A100", order_date="2026-12-01",
                 updated_at="2026-12-01T09:00:00Z", status="SHIPPED",
                 customer=dict(customer_id="101", email="demo@example.org",
                               location=dict(city="San Jose", country="US")),
                 items=[dict(sku=s, quantity=1, unit_price=p)
                        for s, p in [("Book", "20.00"), ("Pen", "2.00"), ("Bag", "30.00")]],
                 delivery_updates=["Shipped"])
    latest = dict(order, status="DELIVERED", updated_at="2026-12-03T09:00:00Z",
                  delivery_updates=["Shipped", "Delivered"], channel="web")
    late = dict(order, updated_at="2026-12-02T12:00:00Z", status="IN_TRANSIT")
    other = dict(order, order_id="A101", status="CANCELLED", items=order["items"][:1])
    rows = [order, latest, latest, late, other, dict(order, order_id=None),
            dict(order, items=[dict(sku="Pen", quantity="bad", unit_price="2.00")])]
    return [(f"demo-v1/{i}", json.dumps(row)) for i, row in enumerate(rows)] + [
        ("demo-v1/7", "{broken")]


def load_demo():
    # Preserve duplicate deliveries while keeping reruns of the fixture idempotent.
    demo = spark.createDataFrame(examples(), "source_id string, payload string")
    demo.withColumn("ingested_at", F.current_timestamp()).createOrReplaceTempView("fixture")
    spark.sql("""
        MERGE INTO bronze_orders t USING fixture s ON t.source_id = s.source_id
        WHEN NOT MATCHED THEN INSERT *
    """)


def ingest():
    if MODE == "files":
        # Auto Loader infers additive JSON fields. Restart after an unknown
        # column updates the stored schema. Keep the schema directory intact.
        incoming = (spark.readStream.format("cloudFiles")
                    .option("cloudFiles.format", "json")
                    .option("cloudFiles.schemaLocation", ROOT + "/schemas/orders")
                    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
                    .option("rescuedDataColumn", "_rescued_data")
                    .load(ROOT + "/incoming"))
        # Serialize the evolving struct to preserve new fields in a stable envelope.
        stream = incoming.select(F.col("_metadata.file_path").alias("source_id"),
                                 F.to_json(F.struct("*")).alias("payload"))
    elif MODE == "kafka":
        if not {"kafka.bootstrap.servers", "subscribe"} <= KAFKA.keys():
            raise ValueError("Configure the Kafka broker, topic and authentication.")
        incoming = (spark.readStream.format("kafka").option("startingOffsets", "earliest")
                    .options(**KAFKA).load())
        stream = incoming.selectExpr(
            "concat_ws('/', topic, cast(partition as string), cast(offset as string)) source_id",
            "cast(value as string) payload")
    else:
        raise ValueError("Unknown ingestion mode")
    query = (stream.withColumn("ingested_at", F.current_timestamp()).writeStream
             .format("delta").outputMode("append")
             .option("checkpointLocation", ROOT + "/checkpoints/bronze_" + MODE)
             .trigger(availableNow=True).toTable("curation.bronze_orders"))
    query.awaitTermination()


if MODE == "demo":
    load_demo()
else:
    ingest()
```
