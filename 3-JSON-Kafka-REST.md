# Silver | Flatten nested JSON from Kafka and REST APIs

Use one parser for both sources. Kafka sends one order per message. The REST endpoint returns a small page with an orders array and an optional next_cursor. Both adapters produce source_id and payload strings.

## Run the parser locally

Requires an active PySpark 3.5 session named spark. The fixture includes three items, two delivery updates and one malformed message.

~~~python
import json
from pyspark.sql import functions as F, types as T

schema = T.StructType([
    T.StructField("order_id", T.StringType()),
    T.StructField("customer", T.StructType([
        T.StructField("customer_id", T.StringType()),
        T.StructField("location", T.StructType([T.StructField("city", T.StringType())]))
    ])),
    T.StructField("items", T.ArrayType(T.StructType([
        T.StructField("sku", T.StringType()), T.StructField("qty", T.IntegerType())
    ]))),
    T.StructField("delivery_updates", T.ArrayType(T.StringType())),
    T.StructField("_corrupt_record", T.StringType())
])

def flatten(raw):
    parsed = raw.withColumn("j", F.from_json("payload", schema))
    bad = F.col("j._corrupt_record").isNotNull() | F.col("j.order_id").isNull()
    orders = parsed.filter(~bad).select(
        "source_id", "j.order_id", "j.customer.customer_id",
        "j.customer.location.city", "j.items", "j.delivery_updates")
    lines = orders.select("source_id", "order_id", F.posexplode("items").alias(
        "line_no", "item")).select("source_id", "order_id", "line_no", "item.*")
    updates = orders.select("source_id", "order_id",
                            F.posexplode("delivery_updates").alias("step", "status"))
    return orders, lines, updates, parsed.filter(bad).select("source_id", "payload")

sample = {"order_id":"A100", "customer":{"customer_id":"101","location":{"city":"San Jose"}},
          "items":[{"sku":s,"qty":1} for s in ["Book","Pen","Bag"]],
          "delivery_updates":["Shipped","Delivered"]}
raw = spark.createDataFrame([("k/0/1", json.dumps(sample)), ("k/0/2", "{bad")],
                            "source_id string, payload string")
orders, lines, updates, rejects = flatten(raw)
assert [d.count() for d in (orders, lines, updates, rejects)] == [1, 3, 2, 1]
lines.show()
~~~

## Connect the sources

Run the next block after the parser. Kafka requires the matching Spark Kafka connector, a reachable broker and a dedicated checkpoint. The REST adapter uses requests. Supply authenticated options through your environment. The functions remain idle until called.

~~~python
# Live adapters
import requests

def kafka_raw(options):
    return (spark.readStream.format("kafka").option("startingOffsets", "earliest")
            .options(**options).load().selectExpr(
                "concat_ws('/',topic,cast(partition as string),cast(offset as string)) source_id",
                "cast(value as string) payload"))

def stream_lines(options, destination, checkpoint):
    _, lines, _, _ = flatten(kafka_raw(options))
    return (lines.writeStream.format("delta").option("checkpointLocation", checkpoint)
            .trigger(availableNow=True).start(destination))

def rest_pages(url, headers):
    cursor, seen = None, set()
    while True:
        response = requests.get(url, headers=headers, timeout=10,
                                params={} if cursor is None else {"cursor":cursor})
        response.raise_for_status()
        page = response.json()
        if not isinstance(page["orders"], list):
            raise ValueError("Expected orders array")
        rows = [(f"rest/{len(seen)}/{i}", json.dumps(row))
                for i, row in enumerate(page["orders"])]
        yield spark.createDataFrame(rows, "source_id string, payload string")
        cursor = page.get("next_cursor")
        if not cursor:
            break
        if cursor in seen:
            raise ValueError("Repeated cursor")
        seen.add(cursor)

# query = stream_lines(kafka_options, delta_path, checkpoint_path)
# query.awaitTermination()
# for page in rest_pages(api_url, headers):
#     orders, lines, updates, rejects = flatten(page)
#     lines.show(5)
~~~

Keep item and delivery arrays separate. Exploding both together yields six combinations for this order. Empty arrays produce zero children while the parent remains in orders. Use posexplode_outer when a null placeholder is required. Validate quantities separately. In production retain raw messages before parsing and use a stable event identifier for replay across API calls.
