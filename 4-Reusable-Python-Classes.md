# Reusable PySpark classes | An object-oriented approach

Two feeds use different keys and timestamp columns. A reusable transformation should accept those differences as configuration. Keep storage operations separate so tests can pass small DataFrames directly.

Run with PySpark 3.5 and an active spark session. The class expects typed timestamps and a unique numeric source sequence for tie-breaking.

~~~python
from dataclasses import dataclass
from pyspark.sql import functions as F, Window

@dataclass(frozen=True)
class Feed:
    key: str
    updated: str
    sequence: str

class LatestRecord:
    def __init__(self, feed):
        self.feed = feed

    def transform(self, df):
        f = self.feed
        required = {f.key, f.updated, f.sequence}
        missing = required.difference(df.columns)
        if missing:
            raise ValueError(f"Missing columns: {sorted(missing)}")
        if "_position" in df.columns:
            raise ValueError("Reserved column _position")
        rank = Window.partitionBy(f.key).orderBy(F.desc(f.updated), F.desc(f.sequence))
        return (df.dropna(subset=list(required))
                .withColumn("_position", F.row_number().over(rank))
                .filter("_position = 1").drop("_position"))

class SnapshotJob:
    def __init__(self, transform, output_path):
        self.transform = transform
        self.output_path = output_path

    def run(self, full_history):
        latest = self.transform.transform(full_history)
        latest.write.format("parquet").mode("overwrite").save(self.output_path)

orders = spark.createDataFrame([(1,"2026-01-01",1,45),(1,"2026-01-01",2,52)],
    "order_id int, ts string, seq int, amount int").withColumn("ts", F.to_timestamp("ts"))
customers = orders.selectExpr("order_id as customer_id", "ts as modified", "seq as version")
order_rule = LatestRecord(Feed("order_id", "ts", "seq"))
customer_rule = LatestRecord(Feed("customer_id", "modified", "version"))
assert order_rule.transform(orders).first().amount == 52
assert customer_rule.transform(customers).first().version == 2

from tempfile import mkdtemp
path = mkdtemp() + "/snapshot"
SnapshotJob(order_rule, path).run(orders)
assert spark.read.parquet(path).count() == 1
~~~

## Design decisions

Feed stores immutable configuration. LatestRecord encapsulates validation and ranking. SnapshotJob receives a transformation object, so a different rule can be supplied without changing the writer.

The example drops incomplete keys and overwrites a dedicated local snapshot. Route rejected records to quarantine if they need investigation. Pass full history to this writer. For change-only batches, use a key-based Delta merge to retain unaffected records.
