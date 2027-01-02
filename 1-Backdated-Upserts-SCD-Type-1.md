# Silver | Handling upserts with a backdated refresh

An order placed on December 1 can be corrected on December 10. Filtering on order date alone would miss the correction. Read new arrivals by ingestion checkpoint or source change sequence, then compare the source version within each order.

Run with an active PySpark 3.5 session named spark and Delta Lake 3.3. This example uses a fresh local directory. On a cluster, replace it with a dedicated writable storage URI.

## Initial load, replay and correction

The business key is order_id. The source guarantees that (updated_at, revision) orders changes for a key and that identical versions carry identical values. The December 10 batch contains an old snapshot, a correction and a new order.

~~~python
from tempfile import mkdtemp
from delta.tables import DeltaTable
from pyspark.sql import functions as F, Window

path = mkdtemp() + "/orders"
def orders(rows):
    return spark.createDataFrame(rows, "order_id int, order_date string, updated_at string, revision int, amount int").selectExpr(
        "order_id", "to_date(order_date) order_date",
        "to_timestamp(updated_at) updated_at", "revision", "amount")

def upsert(batch):
    if batch.filter("order_id IS NULL OR updated_at IS NULL OR revision IS NULL").take(1):
        raise ValueError("A key or version is missing")
    rank = Window.partitionBy("order_id").orderBy(F.desc("updated_at"), F.desc("revision"))
    latest = batch.withColumn("rn", F.row_number().over(rank)).filter("rn=1").drop("rn")
    if not DeltaTable.isDeltaTable(spark, path):
        latest.write.format("delta").mode("errorifexists").save(path)
        return
    target = DeltaTable.forPath(spark, path)
    (target.alias("t").merge(latest.alias("s"), "t.order_id = s.order_id")
     .whenMatchedUpdateAll(condition="""s.updated_at > t.updated_at OR
         (s.updated_at = t.updated_at AND s.revision > t.revision)""")
     .whenNotMatchedInsertAll().execute())

upsert(orders([(1, "2026-12-01", "2026-12-05", 1, 80)]))
changes = orders([(1, "2026-12-01", "2026-12-03", 1, 60),
                  (1, "2026-12-01", "2026-12-10", 2, 95),
                  (2, "2026-12-09", "2026-12-10", 1, 30)])
upsert(changes)
upsert(changes)
upsert(orders([(1, "2026-12-01", "2026-12-03", 1, 60)]))
result = spark.read.format("delta").load(path)
result.orderBy("order_id").show()
assert [(r.order_id, r.amount) for r in result.orderBy("order_id").take(3)] == [(1, 95), (2, 30)]
~~~

## What to verify

Replaying the batch leaves two rows. The stale December 3 snapshot cannot replace the December 10 correction. Recompute December 1 totals downstream. If the correction changes the order date, refresh both the previous and new dates.

This is SCD Type 1. Use a single writer for initialization and retain raw events for history. If the source can revise earlier effective dates, order changes by its authoritative commit sequence.
