# Silver | Validate orders and apply corrections

**Step 2 of 3** · [Bronze](Bronze.md) → Silver → [Gold](Gold.md)

Silver reads `curation.bronze_orders` and produces a current order table plus a history of valid snapshots. Run it after Bronze finishes in the same catalog.

## How records are processed

1. Parse the nested JSON and extract customer, location, order and item fields. Normalize email, country and status. Default a missing sales channel to `unknown`.
2. Collect all applicable rejection reasons. Malformed JSON, rescued data, missing identifiers, invalid dates, unsupported statuses and missing or invalid items go to quarantine.
3. Keep one snapshot per order and update timestamp. When two snapshots share a timestamp, prefer the latest ingestion and use the payload hash and source identifier to break remaining ties.
4. Select the latest valid snapshot per order. Delta `MERGE` inserts new orders and applies newer snapshots or changed payloads at the same timestamp. An older snapshot contributes to history without rolling back the current order.
5. Expand items and delivery updates into separate views. Three items and two delivery updates produce three item rows and two delivery rows. Joining both arrays directly would produce six combinations and inflate sales.

## Outputs

All objects are in the `curation` schema.

| Object | One row represents |
| --- | --- |
| `silver_quarantine` | One rejected delivery with its payload and validation errors |
| `silver_order_versions` | One valid snapshot per order and update timestamp |
| `silver_orders` | The latest valid snapshot for one order, maintained as SCD Type 1 |
| `silver_items` | One item position in a current order |
| `silver_delivery_updates` | One delivery step in a current order |

## Refresh behavior

Each run scans all Bronze records and rebuilds quarantine and version history. Only the current order table uses an incremental merge. This design accepts backdated updates without an event-time cutoff. It assumes append-only input and does not delete current orders when source records disappear. Restrict access to quarantine because it contains original customer data.

The demo produces three rejected deliveries, four valid versions and two current orders. Order `A100` stays delivered even though its earlier in-transit update arrives later.

## Complete PySpark code

Copy this entire block into a Python notebook with an active Spark session and Delta Lake support.

```python
# Databricks notebook source
"""02 • Validate snapshots and maintain the latest order with Delta MERGE.
The batch refresh rechecks Bronze so changes to quality rules can be reviewed.
Input is append-only. Never use a time cutoff for backdated corrections.
"""
from pyspark.sql import functions as F, Window

spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.sql("USE curation")

# Read numeric fields as strings first so malformed values can be quarantined.
schema = """
order_id STRING, order_date STRING, updated_at STRING, status STRING,
customer STRUCT<customer_id:STRING,email:STRING,location:STRUCT<city:STRING,country:STRING>>,
items ARRAY<STRUCT<sku:STRING,quantity:STRING,unit_price:STRING>>,
delivery_updates ARRAY<STRING>, channel STRING, _corrupt_record STRING,
_rescued_data STRING
"""
parsed = (spark.table("bronze_orders")
          .withColumn("j", F.from_json("payload", schema, {"mode": "PERMISSIVE"}))
          .selectExpr("source_id", "payload", "ingested_at",
                      "sha2(coalesce(payload, ''), 256) AS event_hash",
                      "trim(j.order_id) AS order_id",
                      "try_cast(j.order_date AS DATE) AS order_date",
                      "try_cast(j.updated_at AS TIMESTAMP) AS updated_at",
                      "upper(trim(j.status)) AS status",
                      "trim(j.customer.customer_id) AS customer_id",
                      "lower(trim(j.customer.email)) AS email",
                      "trim(j.customer.location.city) AS city",
                      "upper(trim(j.customer.location.country)) AS country",
                      "coalesce(nullif(trim(j.channel), ''), 'unknown') AS channel",
                      "j.delivery_updates AS delivery_updates",
                      "j._corrupt_record AS corrupt", "j._rescued_data AS rescued",
                      """transform(j.items, x -> named_struct(
                        'sku', trim(x.sku),
                        'quantity', try_cast(x.quantity AS INT),
                        'unit_price', CASE WHEN trim(x.unit_price) RLIKE '^[0-9]+([.][0-9]{1,2})?$'
                         THEN try_cast(x.unit_price AS DECIMAL(14,2)) END)) AS items"""))

rules = {
    "malformed_json": "payload IS NULL OR corrupt IS NOT NULL",
    "schema_mismatch": "rescued IS NOT NULL",
    "missing_order": "coalesce(order_id,'') = ''",
    "missing_customer": "coalesce(customer_id,'') = ''",
    "invalid_dates": "order_date IS NULL OR updated_at IS NULL OR date(updated_at) < order_date",
    "invalid_status": "coalesce(status,'') NOT IN ('PLACED','SHIPPED','IN_TRANSIT','DELIVERED','CANCELLED')",
    "missing_items": "items IS NULL OR size(items) = 0",
    "invalid_item": """exists(items, x -> coalesce(x.sku,'') = '' OR
                     x.quantity IS NULL OR x.quantity <= 0 OR
                     x.unit_price IS NULL OR x.unit_price < 0)"""
}
checked = parsed.withColumn("errors", F.concat_ws(", ", *[
    F.when(F.expr(condition), F.lit(reason)) for reason, condition in rules.items()
]))
(checked.where("errors <> ''").select("source_id", "ingested_at", "payload", "errors")
 .write.format("delta").mode("overwrite").saveAsTable("silver_quarantine"))

# COMMAND ----------

# Source contract permits one snapshot per order and timestamp. In a tie
# prefer the last ingested version, then use the hash for deterministic replay.
version = Window.partitionBy("order_id", "updated_at").orderBy(
    F.desc("ingested_at"), F.desc("event_hash"), F.desc("source_id"))
versions = (checked.where("errors = ''").drop("payload", "corrupt", "rescued", "errors")
            .withColumn("rn", F.row_number().over(version)).where("rn = 1").drop("rn"))
(versions.write.format("delta").mode("overwrite").saveAsTable("silver_order_versions"))

latest = Window.partitionBy("order_id").orderBy(F.desc("updated_at"))
(spark.table("silver_order_versions").withColumn("rn", F.row_number().over(latest))
 .where("rn = 1").drop("rn").createOrReplaceTempView("latest_orders"))
spark.sql("""
CREATE TABLE IF NOT EXISTS silver_orders USING DELTA AS
SELECT * FROM latest_orders WHERE false
""")
spark.sql("""
MERGE INTO silver_orders t USING latest_orders s ON t.order_id = s.order_id
WHEN MATCHED AND (s.updated_at > t.updated_at OR
    (s.updated_at = t.updated_at AND s.event_hash <> t.event_hash))
THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

# Flatten arrays independently to avoid multiplying order lines by status events.
spark.sql("""
CREATE OR REPLACE VIEW silver_items AS
SELECT order_id, order_date, customer_id, status, channel, line_no,
       item.sku AS sku, item.quantity AS quantity, item.unit_price AS unit_price
FROM silver_orders LATERAL VIEW posexplode(items) unpack AS line_no, item
""")
spark.sql("""
CREATE OR REPLACE VIEW silver_delivery_updates AS
SELECT order_id, step, delivery_status
FROM silver_orders LATERAL VIEW posexplode(delivery_updates) unpack AS step, delivery_status
""")
```
