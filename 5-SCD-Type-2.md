# Implementing Slowly Changing Dimension Type 2 in PySpark

A customer moved from San Jose to Oakland in February and to Fremont in March. The February update arrived last. A current-row update would lose the February interval. Rebuilding versions from the event history puts each move in its effective-time position.

Use PySpark 3.5 with an active spark session. Each source sequence breaks ties for the same customer and effective date. This example tracks city changes at daily precision.

~~~python
from pyspark.sql import functions as F, Window
from tempfile import mkdtemp

events = spark.createDataFrame([
    (101,"2026-01-01","San Jose",1),
    (101,"2026-03-01","Fremont",2),
    (101,"2026-02-01","Oakland",3),
    (101,"2026-02-15","Oakland",4),
    (102,"2026-02-10","Sunnyvale",5)
], "customer_id int, effective string, city string, seq long").withColumn(
    "effective", F.to_date("effective"))

def build_history(events):
    same_day = Window.partitionBy("customer_id", "effective").orderBy(F.desc("seq"))
    timeline = Window.partitionBy("customer_id").orderBy("effective")
    unique = (events.withColumn("rn", F.row_number().over(same_day))
              .filter("rn=1").drop("rn"))
    changes = (unique.withColumn("prev", F.lag("city").over(timeline))
               .withColumn("pos", F.row_number().over(timeline))
               .filter((F.col("pos")==1) | ~F.col("city").eqNullSafe(F.col("prev"))))
    return (changes.withColumn("valid_to", F.lead("effective").over(timeline))
            .withColumn("is_current", F.col("valid_to").isNull())
            .withColumn("customer_key", F.sha2(F.concat_ws("|",
                 F.col("customer_id").cast("string"), F.col("effective").cast("string")), 256))
            .select("customer_key", "customer_id", "city",
                    F.col("effective").alias("valid_from"), "valid_to", "is_current"))

path = mkdtemp() + "/dim_customer"
build_history(events).write.parquet(path)
dim = spark.read.parquet(path)
dim.drop("customer_key").orderBy("customer_id","valid_from").show()
assert dim.count() == 4
assert not dim.groupBy("customer_id").agg(
    F.sum(F.col("is_current").cast("int")).alias("n")).filter("n <> 1").take(1)

orders = spark.sql("SELECT 101 customer_id, DATE '2026-02-20' order_date")
matched = orders.alias("o").join(dim.alias("d"), F.expr("""
    o.customer_id=d.customer_id AND o.order_date >= d.valid_from
    AND (d.valid_to IS NULL OR o.order_date < d.valid_to)"""), "left")
assert [r.city for r in matched.select("city").take(2)] == ["Oakland"]
~~~

## Expected history for customer 101

| City | Valid from, inclusive | Valid to, exclusive | Current |
| --- | --- | --- | --- |
| San Jose | 2026-01-01 | 2026-02-01 | No |
| Oakland | 2026-02-01 | 2026-03-01 | No |
| Fremont | 2026-03-01 | Open | Yes |

The February 15 observation repeats Oakland and creates no version. Compute lead only after filtering unchanged observations. For incremental processing, read all historical events for affected customers, rebuild those customers and replace their entire histories atomically. Use timestamps when multiple moves per day matter.
